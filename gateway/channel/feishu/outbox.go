package feishu

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	lark "github.com/larksuite/oapi-sdk-go/v3"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"

	"gateway/contracts"
	"gateway/outbox"
)

// DeliveryPayload is the JSON payload stored in outbox_deliveries for channel="feishu".
type DeliveryPayload struct {
	ChatID    string `json:"chat_id,omitempty"`
	MessageID string `json:"message_id,omitempty"`
	ThreadID  string `json:"thread_id,omitempty"`
	Text      string `json:"text"`
}

// Sender abstracts outbound Feishu IM calls so the executor can be unit tested
// without live network credentials.
type Sender interface {
	ReplyText(ctx context.Context, messageID string, replyInThread bool, text, uuid string) (retryable bool, err error)
	SendText(ctx context.Context, chatID, text, uuid string) (retryable bool, err error)
}

type larkSender struct {
	client *lark.Client
}

func (s *larkSender) ReplyText(ctx context.Context, messageID string, replyInThread bool, text, uuid string) (bool, error) {
	if s.client == nil {
		return false, fmt.Errorf("feishu client not configured")
	}
	content, err := json.Marshal(map[string]string{"text": text})
	if err != nil {
		return false, err
	}
	bodyBuilder := larkim.NewReplyMessageReqBodyBuilder().
		MsgType("text").
		Content(string(content)).
		ReplyInThread(replyInThread)
	if uuid != "" {
		bodyBuilder.Uuid(uuid)
	}
	req := larkim.NewReplyMessageReqBuilder().
		MessageId(messageID).
		Body(bodyBuilder.Build()).
		Build()
	resp, err := s.client.Im.V1.Message.Reply(ctx, req)
	if err != nil {
		return true, err
	}
	if !resp.Success() {
		return isRetryableFeishuCode(resp.Code), fmt.Errorf("feishu reply code=%d msg=%s", resp.Code, resp.Msg)
	}
	return false, nil
}

func (s *larkSender) SendText(ctx context.Context, chatID, text, uuid string) (bool, error) {
	if s.client == nil {
		return false, fmt.Errorf("feishu client not configured")
	}
	content, err := json.Marshal(map[string]string{"text": text})
	if err != nil {
		return false, err
	}
	bodyBuilder := larkim.NewCreateMessageReqBodyBuilder().
		ReceiveId(chatID).
		MsgType("text").
		Content(string(content))
	if uuid != "" {
		bodyBuilder.Uuid(uuid)
	}
	req := larkim.NewCreateMessageReqBuilder().
		ReceiveIdType("chat_id").
		Body(bodyBuilder.Build()).
		Build()
	resp, err := s.client.Im.V1.Message.Create(ctx, req)
	if err != nil {
		return true, err
	}
	if !resp.Success() {
		return isRetryableFeishuCode(resp.Code), fmt.Errorf("feishu send code=%d msg=%s", resp.Code, resp.Msg)
	}
	return false, nil
}

// isRetryableFeishuCode treats rate-limits, token expiry, and server errors as
// transient; invalid parameter / permission errors fail permanently.
func isRetryableFeishuCode(code int) bool {
	switch code {
	case 99991400, 99991663, 99991664, 99991668, 99991401:
		return true
	default:
		return code >= 500 && code < 600
	}
}

// deterministicUUID maps an arbitrary idempotency key to a stable 36-char UUID
// accepted by Feishu's 50-char uuid deduplication parameter.
func deterministicUUID(key string) string {
	sum := sha256.Sum256([]byte(key))
	sum[6] = (sum[6] & 0x0f) | 0x50
	sum[8] = (sum[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		sum[0:4], sum[4:6], sum[6:8], sum[8:10], sum[10:16])
}

type Executor struct {
	sender Sender
}

// NewExecutor creates an outbox.Executor backed by the given Feishu Sender.
func NewExecutor(sender Sender) *Executor {
	return &Executor{sender: sender}
}

// OutboxExecutor returns an outbox.Executor registered under channel="feishu".
func (b *Bot) OutboxExecutor() outbox.Executor {
	return NewExecutor(b.sender)
}

// RegisterOutbox registers the Feishu executor and its named side-effect MCP
// tool(s) into the platform's universal outbox.Engine.
func (b *Bot) RegisterOutbox(engine *outbox.Engine) {
	if engine == nil {
		return
	}
	engine.RegisterExecutor(b.OutboxExecutor())
	engine.RegisterTool(outbox.ToolSpec{
		Name:          "feishu_send_message",
		Description:   "Send a text message to a Feishu chat via the control-plane idempotent outbox.",
		Channel:       "feishu",
		Operation:     "feishu.send",
		UnknownPolicy: contracts.UnknownRetrySameKey,
		InputSchema: json.RawMessage(`{
			"type": "object",
			"properties": {
				"chat_id": {"type": "string", "description": "Target Feishu chat_id (e.g. oc_xxx)"},
				"text": {"type": "string", "description": "Plain text message body"},
				"idempotency_key": {"type": "string", "description": "Optional stable deduplication key"}
			},
			"required": ["chat_id", "text"]
		}`),
	})
}

func (e *Executor) Name() string { return "feishu" }

func (e *Executor) Execute(ctx context.Context, d contracts.OutboxDelivery) outbox.ExecResult {
	if e.sender == nil {
		return outbox.ExecResult{Permanent: true, Err: fmt.Errorf("feishu sender not configured")}
	}
	var p DeliveryPayload
	if err := json.Unmarshal(d.Payload, &p); err != nil {
		return outbox.ExecResult{Permanent: true, Err: fmt.Errorf("invalid payload: %w", err)}
	}
	text := p.Text
	if strings.TrimSpace(text) == "" {
		text = "（Agent 没有返回文本）"
	}
	chunks := splitText(text, 4000)
	sendCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	uuids := make([]string, 0, len(chunks))
	for i, chunk := range chunks {
		uuid := deterministicUUID(fmt.Sprintf("%s:chunk:%d", d.IdempotencyKey, i))
		var (
			retryable bool
			err       error
		)
		switch d.Operation {
		case "", "feishu.reply":
			if p.MessageID == "" {
				return outbox.ExecResult{Permanent: true, Err: fmt.Errorf("missing message_id for feishu.reply")}
			}
			retryable, err = e.sender.ReplyText(sendCtx, p.MessageID, p.ThreadID != "", chunk, uuid)
		case "feishu.send":
			if p.ChatID == "" {
				return outbox.ExecResult{Permanent: true, Err: fmt.Errorf("missing chat_id for feishu.send")}
			}
			retryable, err = e.sender.SendText(sendCtx, p.ChatID, chunk, uuid)
		default:
			return outbox.ExecResult{Permanent: true, Err: fmt.Errorf("unsupported operation: %s", d.Operation)}
		}
		if err != nil {
			return outbox.ExecResult{
				Retryable: retryable,
				Permanent: !retryable,
				Err:       err,
			}
		}
		uuids = append(uuids, uuid)
	}
	out, _ := json.Marshal(map[string]any{
		"chunks_sent": len(chunks),
		"uuids":       uuids,
	})
	return outbox.ExecResult{Output: out}
}

// ProcessOutboxOnce is a convenience helper for single-step Feishu outbox tests
// and callers; production runs the unified outbox.Engine dispatcher.
func (b *Bot) ProcessOutboxOnce(ctx context.Context, now time.Time) int {
	if b.store == nil || b.sender == nil {
		return 0
	}
	eng := outbox.NewEngine(b.store)
	eng.RegisterExecutor(b.OutboxExecutor())
	return eng.ProcessOnce(ctx, now)
}
