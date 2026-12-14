# 原版客户端注册和信令

## 客户端 1.5.5

在网络设置中填写 ID 服务器和中继服务器的公开域名，填写与该域名匹配的 HTTPS API 地址和现有 id_ed25519.pub 的内容，启用 WebSocket（allow-websocket）。使用域名并保留默认逻辑端口。请勿将 /ws/id 填入 ID 服务器或将后端 21118、21119 填作公开端口。客户端会根据设置生成 WSS URL。API 登录、设备组和通讯录继续由既有 API 提供。

启用 WS_REGISTER 后，观察客户端日志中 wss://域名/ws/id 和 keep_alive: 12000ms（默认）。在主控端发起实际连接，检查被控收到请求、中继建立和远端屏幕与输入。仅有 HTTP 101 不能确认注册。

## 消息与连接

| 来源 | 消息 | hbbs 行为 |
| --- | --- | --- |
| 未注册 WS | RegisterPeer | 回复 RegisterPeerResponse，请求公钥，不更新在线时间 |
| WS 设备 | RegisterPk | 走与 UDP 共用的 register_pk。成功返回 OK 和 keep_alive，进入长连接循环 |
| 已注册 WS | 同 ID RegisterPeer、RegisterPk | 前者返回 request_pk=false，后者再次校验身份、限频和所有权 |
| hbbs 和已注册 WS | 长度为零的二进制帧 | hbbs 定时发送，客户端回空帧。Ping/Pong 不续期 |
| 主控 TCP 或 WS | PunchHoleRequest | 校验配置的 key，选择目标路由。离线返回 PunchHoleResponse，在线推送 PunchHole 或 FetchLocalAddr |
| 被控另建连接 | PunchHoleSent、LocalAddr | 按原协议回送 PunchHoleResponse，保留公钥签名流程 |
| 主控 TCP 或 WS | RequestRelay | 校验 UUID，过滤控制方权限、令牌等字段，经有效路由推送 |
| 被控另建连接 | RelayResponse | 校验 UUID 和中继字段，按回显地址取走主控等待连接并应答 |
| TCP 21115 或 WS /ws/id | OnlineRequest | OnlineResponse 按查询顺序返回位图，每字节从最高位开始 |
| 双端到 hbbr | RequestRelay | 两端使用同一配对 UUID 及配置的中继 key |

普通客户端沿用 UDP 注册和 TCP 控制信令。纯 TCP 的 RegisterPk 仍返回 NOT_SUPPORT。未开启额外的 UDP 主控打洞入口。原生客户端为设备注册、主控请求、被控回信分别开连接，不能把设备注册通道当作任意双工 RPC 通道。

目标是 WS 时，hbbs 通过已有 SYMMETRIC 标记触发原生中继逻辑，避免把代理端口用于 P2P 或同网段探测。传统目标保留上游 LAN、NAT 和 ALWAYS_USE_RELAY 判断。WS 已失效、队列繁忙或写失败时不会改向历史 UDP 地址重发，必要时由主控超时重试。

## 身份和断线

- 首次注册令 ID 与 UUID、公钥关联。WS 的 ID 长 6–253 字节，UUID 长 1–256 字节，Ed25519 公钥为 32 字节。UUID 或公钥不匹配返回 UUID_MISMATCH，超过频率返回 TOO_FREQUENT，数据库写入失败返回 SERVER_ERROR。注册拒绝后退出。
- 新 WS 验证通过后才替换旧连接。同一连接不能换 ID，旧连接不能通过续期抢回。活跃 WS 期间 UDP RegisterPeer 会要求重新提交公钥，UDP RegisterPk 不能直接抢占。要切回普通协议，先关闭 WS，等待注销或超时，再完整注册。
- 路由判定依据会话是否仍有接收者、未撤销且心跳未过期。UDP 依据有效地址和上游 30 秒时限。SQLite 历史记录不会使设备上线。
- 优先检查 Nginx 路径、Upgrade、证书链、域名、key、反向代理信任、共享出口限频、读超时及实际运行的镜像。NOT_SUPPORT 通常表示开关关闭、连接到了普通 TCP 或仍在使用旧后端。不要通过删除数据库或替换密钥排查注册问题。
