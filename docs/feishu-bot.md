# 飞书 Bot 接入（长连接）

平台通过飞书官方 Go SDK 的**长连接**接收事件，不需要公网回调地址，适合 fnOS / NAT 后的部署。

## 1. 飞书开放平台

1. 创建企业自建应用，启用「机器人」。
2. 添加权限：
   - `im:message`
   - `im:message:send_as_bot`
   - `im:message.p2p_msg:readonly`
   - `im:message.group_at_msg:readonly`
3. 事件与回调 → 事件配置 → 订阅方式选择「**使用长连接接收事件**」。
4. 添加事件 `im.message.receive_v1`（接收消息）。
5. 发布应用（或至少发布到测试企业）。

长连接模式不需要配置请求地址；`Encrypt Key` / `Verification Token` 仅在应用开启了加密或校验时填写。

## 2. 平台 Secret

```bash
kubectl -n default create secret generic ccs-feishu \
  --from-literal=app-id='<app-id>' \
  --from-literal=app-secret='<app-secret>' \
  --from-literal=agent-id='<optional-agent-id>' \
  --from-literal=verification-token='<optional>' \
  --from-literal=encrypt-key='<optional>'
```

`agent-id` 可选；不填时使用绑定用户所在工作区的第一个 Agent。

重启 gateway（或滚动发布）后，日志应出现：

```text
feishu: long connection starting
```

## 3. 绑定账号

正式版采用一次性绑定码，不自动信任任何飞书用户：

1. 用户在 Web UI 打开「成员」→「飞书绑定」→「生成绑定码」；
2. 复制形如 `bind-xxxxxxxxxxxx` 的绑定码（10 分钟有效、一次性）；
3. 在飞书中私聊 Bot，发送该绑定码；
4. Bot 回复「绑定成功」，并把发送者的 `open_id` 写入 `identity_links`。

之后：

- 私聊：直接发消息；
- 群聊：@Bot 发消息；
- 每个「飞书会话 + 租户」对应一个平台 Session（`channel_bindings`）；
- Bot 异步执行 Turn，完成后用文本消息回复；同一条飞书消息重复投递会被 `client_msg_id` 去重。

## 4. 路由与权限

- 绑定码写入 `tenant_id/user_id/provider/external_uid`；
- 后续消息按 `open_id` 找到用户/租户；
- Agent 取 `FEISHU_AGENT_ID`，否则取该租户第一个 Agent；
- Session 的 owner 是绑定用户，租户隔离沿用平台组织模型。

## 5. 限制

- 当前只处理文本消息；图片/文件会收到「暂时只支持文本消息」；
- 回复为纯文本，暂未使用卡片/流式卡片；
- 长连接断开由 SDK 自动重连；
- 需要在飞书后台发布应用后，事件才会推送到长连接。
