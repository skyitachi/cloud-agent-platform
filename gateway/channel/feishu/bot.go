// Package feishu implements the Feishu channel over the official long
// connection (WebSocket) transport. No public webhook URL is required.
//
// Formal binding flow:
//  1. A logged-in user generates a one-time code in the web UI.
//  2. The user sends `bind-xxxx` to the bot.
//  3. The bot links the sender's open_id to that tenant/user.
//  4. Later messages route to the user's tenant and a per-chat session.
package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"regexp"
	"strings"
	"sync"
	"time"

	lark "github.com/larksuite/oapi-sdk-go/v3"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	larkdispatch "github.com/larksuite/oapi-sdk-go/v3/event/dispatcher"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	larkws "github.com/larksuite/oapi-sdk-go/v3/ws"

	"gateway/broker"
	"gateway/contracts"
	"gateway/directory"
	"gateway/store"
)

type Config struct {
	AppID             string
	AppSecret         string
	VerificationToken string // optional; webhook mode and some app configs
	EncryptKey        string // optional; required if events are encrypted
	AgentID           string // optional; otherwise the tenant's first agent
	TurnTimeout       time.Duration
}

// TurnDispatcher is implemented by sandboxmanager.Manager.
type TurnDispatcher interface {
	Dispatch(tenantID, sessionID, turnID string)
}

type Bot struct {
	cfg       Config
	client    *lark.Client
	dir       directory.Store
	store     store.Store
	broker    broker.Broker
	turns     TurnDispatcher
	bindingMu sync.Mutex
}

func New(cfg Config, dir directory.Store, st store.Store, br broker.Broker, turns TurnDispatcher) *Bot {
	if cfg.TurnTimeout <= 0 {
		cfg.TurnTimeout = 5 * time.Minute
	}
	b := &Bot{cfg: cfg, dir: dir, store: st, broker: br, turns: turns}
	if cfg.AppID != "" && cfg.AppSecret != "" {
		b.client = lark.NewClient(cfg.AppID, cfg.AppSecret)
	}
	return b
}

func (b *Bot) Enabled() bool { return b.cfg.AppID != "" && b.cfg.AppSecret != "" }

// Start blocks while the long connection is active.
func (b *Bot) Start(ctx context.Context) error {
	if !b.Enabled() {
		log.Print("feishu: disabled (FEISHU_APP_ID / FEISHU_APP_SECRET not set)")
		return nil
	}
	dispatcher := larkdispatch.NewEventDispatcher(b.cfg.VerificationToken, b.cfg.EncryptKey)
	dispatcher.OnP2MessageReceiveV1(func(ctx context.Context, ev *larkim.P2MessageReceiveV1) error {
		// ACK immediately; the agent turn runs asynchronously.
		go b.handleMessage(ev)
		return nil
	})
	client := larkws.NewClient(b.cfg.AppID, b.cfg.AppSecret,
		larkws.WithEventHandler(dispatcher),
		larkws.WithLogLevel(larkcore.LogLevelInfo),
		larkws.WithAutoReconnect(true),
	)
	log.Print("feishu: long connection starting")
	return client.Start(ctx)
}

func (b *Bot) handleMessage(ev *larkim.P2MessageReceiveV1) {
	if b.client == nil || ev == nil || ev.Event == nil || ev.Event.Message == nil || ev.Event.Sender == nil {
		return
	}
	msg := ev.Event.Message
	sender := ev.Event.Sender
	if sender.SenderType != nil && *sender.SenderType != "user" {
		return
	}
	openID := ""
	if sender.SenderId != nil && sender.SenderId.OpenId != nil {
		openID = *sender.SenderId.OpenId
	}
	if openID == "" {
		return
	}
	if msg.MessageType == nil || *msg.MessageType != "text" {
		b.reply(msg, "暂时只支持文本消息。")
		return
	}
	text := extractText(msg)
	if text == "" {
		return
	}
	chatID := ptr(msg.ChatId)
	if chatID == "" {
		return
	}
	threadID := ptr(msg.ThreadId)
	messageID := ptr(msg.MessageId)

	ctx, cancel := context.WithTimeout(context.Background(), b.cfg.TurnTimeout+30*time.Second)
	defer cancel()

	// 1. One-time binding code.
	if code, ok := parseBindingCode(text); ok {
		link, err := b.dir.ConsumeBindingCode(ctx, code, "feishu")
		if err != nil {
			b.reply(msg, "绑定码无效或已过期，请在 Web 端重新生成。")
			return
		}
		if err := b.dir.CreateIdentityLink(ctx, contracts.IdentityLink{
			TenantID: link.TenantID, UserID: link.UserID,
			Provider: "feishu", ExternalUID: openID,
		}); err != nil {
			log.Printf("feishu: bind %s: %v", openID, err)
			b.reply(msg, "绑定失败，请稍后重试。")
			return
		}
		b.reply(msg, "绑定成功。现在可以直接给我发消息。")
		return
	}

	// 2. Resolve the bound platform user/tenant.
	link, err := b.dir.GetIdentityLink(ctx, "feishu", openID)
	if err != nil {
		b.reply(msg, "还没有绑定账号。请先在 Web 端「成员 → 飞书绑定」生成绑定码，然后把 bind-xxxx 发给我。")
		return
	}

	// 3. Choose an agent for the tenant.
	agentID := b.cfg.AgentID
	if agentID == "" {
		agents, err := b.dir.ListAgents(ctx, link.TenantID)
		if err == nil && len(agents) > 0 {
			agentID = agents[0].ID
		}
	}
	if agentID == "" {
		b.reply(msg, "当前工作区没有可用 Agent。")
		return
	}

	// 4. One session per chat+tenant (and thread, when present).
	channelID := chatID + "|" + link.TenantID
	sessionID, err := b.ensureSession(ctx, link.TenantID, link.UserID, agentID, channelID, threadID, text)
	if err != nil {
		log.Printf("feishu: session: %v", err)
		b.reply(msg, "创建会话失败，请稍后重试。")
		return
	}

	// 5. Run the turn and reply with the assistant text.
	reply, err := b.runTurn(ctx, link.TenantID, link.UserID, sessionID, messageID, text)
	if err != nil {
		log.Printf("feishu: turn: %v", err)
		b.reply(msg, "处理失败："+err.Error())
		return
	}
	if strings.TrimSpace(reply) == "" {
		reply = "（Agent 没有返回文本）"
	}
	b.reply(msg, reply)
}

func (b *Bot) ensureSession(ctx context.Context, tenantID, userID, agentID, channelID, threadID, text string) (string, error) {
	b.bindingMu.Lock()
	defer b.bindingMu.Unlock()

	if existing, err := b.dir.GetChannelBinding(ctx, "feishu", channelID, threadID); err == nil {
		return existing.SessionID, nil
	}
	now := time.Now().UTC()
	sess := contracts.Session{
		ID:        "sess_" + store.NewID()[:16],
		TenantID:  tenantID,
		AgentID:   agentID,
		OwnerID:   userID,
		Status:    contracts.SessionCreated,
		Title:     "Feishu · " + truncateRunes(text, 36),
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := b.store.CreateSession(ctx, sess); err != nil {
		return "", err
	}
	if err := b.dir.CreateChannelBinding(ctx, contracts.ChannelBinding{
		TenantID: tenantID, Provider: "feishu",
		ChannelID: channelID, ThreadID: threadID, SessionID: sess.ID,
	}); err != nil {
		return "", err
	}
	// Another replica may have won the insert; prefer its session.
	if existing, err := b.dir.GetChannelBinding(ctx, "feishu", channelID, threadID); err == nil {
		return existing.SessionID, nil
	}
	return sess.ID, nil
}

type eventData struct {
	Text    string `json:"text"`
	Result  string `json:"result"`
	Message string `json:"message"`
}

func (b *Bot) runTurn(ctx context.Context, tenantID, userID, sessionID, messageID, text string) (string, error) {
	ch, cancel, err := b.broker.Subscribe(ctx, sessionID, 0)
	if err != nil {
		return "", err
	}
	defer cancel()

	turnID := "turn_" + store.NewID()[:16]
	msgID := "msg_" + store.NewID()[:16]
	clientMsgID := "feishu:" + messageID
	if messageID == "" {
		clientMsgID = "feishu:" + turnID
	}
	turn := contracts.Turn{
		ID: turnID, TenantID: tenantID, SessionID: sessionID, ActorID: userID,
		Status: contracts.TurnQueued, ClientMsgID: clientMsgID,
	}
	userMsg := contracts.Message{
		ID: msgID, TenantID: tenantID, SessionID: sessionID, TurnID: turnID,
		Role: contracts.RoleUser, Parts: []contracts.Part{{Type: contracts.PartText, Text: text}},
	}
	data, _ := json.Marshal(map[string]string{
		"turn_id": turnID, "actor_id": userID, "channel": "feishu",
	})
	ev := contracts.Event{
		TenantID: tenantID, SessionID: sessionID, TurnID: turnID,
		Kind: contracts.EventTurnQueued, Data: data,
	}
	stored, err := b.store.SubmitTurn(ctx, turn, userMsg, ev)
	if err != nil {
		if errors.Is(err, store.ErrConflict) {
			return "这条消息正在处理中，请稍候。", nil
		}
		return "", err
	}
	_ = b.broker.Publish(ctx, sessionID, stored)
	b.turns.Dispatch(tenantID, sessionID, turnID)

	var out strings.Builder
	for {
		select {
		case e, ok := <-ch:
			if !ok {
				return out.String(), errors.New("event stream closed")
			}
			if e.TurnID != turnID {
				continue
			}
			var d eventData
			if len(e.Data) > 0 {
				_ = json.Unmarshal(e.Data, &d)
			}
			switch e.Kind {
			case contracts.EventAssistantText:
				out.WriteString(d.Text)
			case contracts.EventTurnCompleted:
				if out.Len() == 0 && d.Result != "" {
					out.WriteString(d.Result)
				}
				return out.String(), nil
			case contracts.EventTurnFailed:
				return "", errors.New(nonEmpty(d.Message, "处理失败"))
			case contracts.EventTurnCanceled:
				return "", errors.New("已取消")
			}
		case <-ctx.Done():
			return "", errors.New("处理超时")
		}
	}
}

func (b *Bot) reply(msg *larkim.EventMessage, text string) {
	if b.client == nil || msg == nil || msg.MessageId == nil {
		return
	}
	for _, chunk := range splitText(text, 4000) {
		content, err := json.Marshal(map[string]string{"text": chunk})
		if err != nil {
			return
		}
		req := larkim.NewReplyMessageReqBuilder().
			MessageId(*msg.MessageId).
			Body(larkim.NewReplyMessageReqBodyBuilder().
				MsgType("text").
				Content(string(content)).
				ReplyInThread(msg.ThreadId != nil && *msg.ThreadId != "").
				Build()).
			Build()
		resp, err := b.client.Im.V1.Message.Reply(context.Background(), req)
		if err != nil {
			log.Printf("feishu: reply: %v", err)
			return
		}
		if !resp.Success() {
			log.Printf("feishu: reply code=%d msg=%s", resp.Code, resp.Msg)
			return
		}
	}
}

/* ---------------- helpers ---------------- */

var bindingRe = regexp.MustCompile(`(?i)^bind-[a-f0-9]{8,64}$`)

func parseBindingCode(text string) (string, bool) {
	t := strings.TrimSpace(text)
	if !bindingRe.MatchString(t) {
		return "", false
	}
	return strings.ToLower(t), true
}

func extractText(msg *larkim.EventMessage) string {
	if msg == nil || msg.Content == nil {
		return ""
	}
	var payload struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal([]byte(*msg.Content), &payload); err != nil {
		return ""
	}
	text := payload.Text
	for _, mention := range msg.Mentions {
		if mention != nil && mention.Key != nil {
			text = strings.ReplaceAll(text, *mention.Key, " ")
		}
	}
	return strings.TrimSpace(text)
}

func splitText(s string, max int) []string {
	if s == "" {
		return []string{""}
	}
	r := []rune(s)
	var out []string
	for len(r) > 0 {
		n := max
		if len(r) < n {
			n = len(r)
		}
		out = append(out, string(r[:n]))
		r = r[n:]
	}
	return out
}

func truncateRunes(s string, n int) string {
	r := []rune(strings.TrimSpace(s))
	if len(r) <= n {
		return string(r)
	}
	return string(r[:n-1]) + "…"
}

func nonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) == "" {
		return fallback
	}
	return s
}

func ptr(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
