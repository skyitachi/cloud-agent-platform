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
	"fmt"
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

	// 3. Workspace binding and /ws commands (identity already resolved).
	if code, ok := parseWorkspaceBindingCode(text); ok {
		b.handleWorkspaceBind(ctx, msg, link, chatID, code)
		return
	}
	if cmd, arg, ok := parseWSCommand(text); ok {
		if cmd == "bind" {
			if code, ok := parseWorkspaceBindingCode(arg); ok {
				b.handleWorkspaceBind(ctx, msg, link, chatID, code)
			} else {
				b.reply(msg, "用法：/ws bind wsbind-xxxxxxxx")
			}
			return
		}
		b.handleWSCommand(ctx, msg, link, chatID, cmd, arg)
		return
	}

	// 4. Resolve the workspace for this chat (bound or tenant default) and
	// enforce tenant membership/write permission.
	channelID := chatID + "|" + link.TenantID
	workspaceID, workspaceName, err := b.resolveWorkspace(ctx, link, channelID)
	if err != nil {
		log.Printf("feishu: resolve workspace: %v", err)
		b.reply(msg, "工作区不可用："+err.Error())
		return
	}
	role, err := b.dir.GetMembership(ctx, link.TenantID, link.UserID)
	if err != nil {
		b.reply(msg, "你还不是当前组织的成员，无法使用这个工作区。")
		return
	}
	if role == "viewer" {
		b.reply(msg, "当前账号是只读成员，不能执行任务。")
		return
	}
	_ = workspaceName

	// 5. Choose an agent for the tenant.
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

	// 6. One session per chat+tenant+workspace (and thread, when present).
	sessionID, err := b.ensureSession(ctx, link.TenantID, link.UserID, agentID, workspaceID, channelID, threadID, text)
	if err != nil {
		log.Printf("feishu: session: %v", err)
		b.reply(msg, "创建会话失败，请稍后重试。")
		return
	}
	// Shared chat: every participating tenant member gets editor access on
	// first message; explicit session viewers stay read-only.
	if sessRole, err := b.dir.GetSessionMemberRole(ctx, link.TenantID, sessionID, link.UserID); err != nil {
		if err := b.dir.UpsertSessionMember(ctx, contracts.SessionMember{
			TenantID: link.TenantID, SessionID: sessionID, UserID: link.UserID, Role: "editor",
		}); err != nil {
			log.Printf("feishu: add session member: %v", err)
		}
	} else if sessRole == "viewer" {
		b.reply(msg, "你在当前会话中是只读成员，不能发言。")
		return
	}

	// 7. Run the turn and reply with the assistant text.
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

func (b *Bot) handleWorkspaceBind(ctx context.Context, msg *larkim.EventMessage, link contracts.IdentityLink, chatID, code string) {
	bc, err := b.dir.ConsumeWorkspaceBindingCode(ctx, code, "feishu")
	if err != nil {
		b.reply(msg, "工作区绑定码无效或已过期，请在 Web 端重新生成。")
		return
	}
	if bc.TenantID != link.TenantID || bc.UserID != link.UserID {
		b.reply(msg, "这个工作区绑定码不属于当前账号或组织。")
		return
	}
	role, err := b.dir.GetMembership(ctx, bc.TenantID, bc.UserID)
	if err != nil || role == "viewer" {
		b.reply(msg, "当前账号没有该工作区的写权限。")
		return
	}
	ws, err := b.store.GetWorkspace(ctx, bc.TenantID, bc.WorkspaceID)
	if err != nil || ws.Status != "active" {
		b.reply(msg, "工作区不存在或已删除。")
		return
	}
	channelID := chatID + "|" + link.TenantID
	if err := b.dir.SetChannelWorkspaceBinding(ctx, contracts.ChannelWorkspaceBinding{
		TenantID: bc.TenantID, Provider: "feishu", ChannelID: channelID, ThreadID: "",
		WorkspaceID: ws.ID, BoundBy: link.UserID,
	}); err != nil {
		log.Printf("feishu: bind workspace: %v", err)
		b.reply(msg, "绑定工作区失败，请稍后重试。")
		return
	}
	b.reply(msg, "绑定工作区成功："+ws.Name+" ("+ws.Slug+")。后续消息将在这个工作区执行。")
}

func (b *Bot) resolveWorkspace(ctx context.Context, link contracts.IdentityLink, channelID string) (string, string, error) {
	if binding, err := b.dir.GetChannelWorkspaceBinding(ctx, "feishu", channelID, ""); err == nil {
		if binding.TenantID != link.TenantID {
			return "", "", errors.New("此会话已绑定到其他组织的工作区")
		}
		if ws, err := b.store.GetWorkspace(ctx, binding.TenantID, binding.WorkspaceID); err == nil && ws.Status == "active" {
			return ws.ID, ws.Name, nil
		}
		return "", "", errors.New("绑定的工作区不存在")
	}
	ws, err := b.store.EnsureDefaultWorkspace(ctx, link.TenantID, link.UserID)
	if err != nil {
		return "", "", err
	}
	return ws.ID, ws.Name, nil
}

func (b *Bot) handleWSCommand(ctx context.Context, msg *larkim.EventMessage, link contracts.IdentityLink, chatID, cmd, arg string) {
	channelID := chatID + "|" + link.TenantID
	_, bindingErr := b.dir.GetChannelWorkspaceBinding(ctx, "feishu", channelID, "")
	switch cmd {
	case "status", "current", "":
		ws, name, err := b.resolveWorkspace(ctx, link, channelID)
		if err != nil {
			b.reply(msg, "当前工作区不可用："+err.Error())
			return
		}
		via := "默认工作区"
		if bindingErr == nil {
			via = "已绑定"
		}
		w, err := b.store.GetWorkspace(ctx, link.TenantID, ws)
		if err != nil {
			b.reply(msg, "当前工作区不可用："+err.Error())
			return
		}
		b.reply(msg, fmt.Sprintf("当前工作区（%s）：%s (%s)\nID: %s", via, name, w.Slug, w.ID))
	case "list", "ls":
		list, err := b.store.ListWorkspaces(ctx, link.TenantID)
		if err != nil {
			b.reply(msg, "查询工作区失败："+err.Error())
			return
		}
		current, _, _ := b.resolveWorkspace(ctx, link, channelID)
		var out strings.Builder
		out.WriteString("工作区列表：\n")
		for _, w := range list {
			mark := "  "
			if w.ID == current {
				mark = "• "
			}
			fmt.Fprintf(&out, "%s%s (%s) · v%d\n", mark, w.Name, w.Slug, w.CurrentVersion)
		}
		out.WriteString("使用 /ws switch <slug> 切换，/ws unbind 解绑。")
		b.reply(msg, out.String())
	case "switch", "use":
		key := strings.TrimSpace(arg)
		if key == "" {
			b.reply(msg, "用法：/ws switch <slug 或工作区名称>")
			return
		}
		role, err := b.dir.GetMembership(ctx, link.TenantID, link.UserID)
		if err != nil || role == "viewer" {
			b.reply(msg, "当前账号没有切换工作区的写权限。")
			return
		}
		list, err := b.store.ListWorkspaces(ctx, link.TenantID)
		if err != nil {
			b.reply(msg, "查询工作区失败："+err.Error())
			return
		}
		var target *contracts.Workspace
		for i := range list {
			if list[i].Slug == key || strings.EqualFold(list[i].Name, key) || list[i].ID == key {
				target = &list[i]
				break
			}
		}
		if target == nil {
			b.reply(msg, "找不到工作区："+key+"。发送 /ws list 查看可用工作区。")
			return
		}
		if lease, err := b.store.GetWorkspaceLease(ctx, target.ID); err == nil && lease.ExpiresAt.After(time.Now()) {
			b.reply(msg, "该工作区当前有任务运行中，请稍后再切换。")
			return
		}
		if err := b.dir.SetChannelWorkspaceBinding(ctx, contracts.ChannelWorkspaceBinding{
			TenantID: link.TenantID, Provider: "feishu", ChannelID: channelID, ThreadID: "",
			WorkspaceID: target.ID, BoundBy: link.UserID,
		}); err != nil {
			b.reply(msg, "切换工作区失败："+err.Error())
			return
		}
		b.reply(msg, "已切换到工作区："+target.Name+" ("+target.Slug+")。下一条消息将开启新的会话。")
	case "unbind":
		if err := b.dir.DeleteChannelWorkspaceBinding(ctx, "feishu", channelID, ""); err != nil {
			b.reply(msg, "解绑失败："+err.Error())
			return
		}
		b.reply(msg, "已解绑工作区，后续消息将使用默认工作区。")
	default:
		b.reply(msg, "可用命令：/ws status、/ws list、/ws switch <slug>、/ws unbind、/ws bind <wsbind-code>")
	}
}

func (b *Bot) ensureSession(ctx context.Context, tenantID, userID, agentID, workspaceID, channelID, threadID, text string) (string, error) {
	b.bindingMu.Lock()
	defer b.bindingMu.Unlock()

	if existing, err := b.dir.GetChannelBinding(ctx, "feishu", channelID, threadID); err == nil {
		if sess, serr := b.store.GetSession(ctx, tenantID, existing.SessionID); serr == nil {
			if sess.WorkspaceID == workspaceID {
				return existing.SessionID, nil
			}
			// Switching workspace starts a new session to avoid context crossover.
			return b.createSessionBinding(ctx, tenantID, userID, agentID, workspaceID, channelID, threadID, text)
		}
	}
	return b.createSessionBinding(ctx, tenantID, userID, agentID, workspaceID, channelID, threadID, text)
}

func (b *Bot) createSessionBinding(ctx context.Context, tenantID, userID, agentID, workspaceID, channelID, threadID, text string) (string, error) {
	now := time.Now().UTC()
	sess := contracts.Session{
		ID:          "sess_" + store.NewID()[:16],
		TenantID:    tenantID,
		AgentID:     agentID,
		OwnerID:     userID,
		WorkspaceID: workspaceID,
		Status:      contracts.SessionCreated,
		Title:       "Feishu · " + truncateRunes(text, 36),
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	if err := b.store.CreateSession(ctx, sess); err != nil {
		return "", err
	}
	if err := b.dir.UpsertSessionMember(ctx, contracts.SessionMember{
		TenantID: tenantID, SessionID: sess.ID, UserID: userID, Role: "owner",
	}); err != nil {
		return "", err
	}
	if err := b.dir.SetChannelBinding(ctx, contracts.ChannelBinding{
		TenantID: tenantID, Provider: "feishu",
		ChannelID: channelID, ThreadID: threadID, SessionID: sess.ID,
	}); err != nil {
		return "", err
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

var workspaceBindingRe = regexp.MustCompile(`(?i)^wsbind-[a-f0-9]{8,64}$`)

func parseWorkspaceBindingCode(text string) (string, bool) {
	t := strings.TrimSpace(text)
	if !workspaceBindingRe.MatchString(t) {
		return "", false
	}
	return strings.ToLower(t), true
}

func parseWSCommand(text string) (string, string, bool) {
	fields := strings.Fields(strings.TrimSpace(text))
	if len(fields) == 0 || strings.ToLower(fields[0]) != "/ws" {
		return "", "", false
	}
	if len(fields) == 1 {
		return "status", "", true
	}
	cmd := strings.ToLower(fields[1])
	arg := strings.TrimSpace(strings.Join(fields[2:], " "))
	return cmd, arg, true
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
