# 配置

hbbs 启动时读取环境变量。修改后重建对应容器。新增变量留空使用默认值，显式非法开关、数值或网段导致启动失败，错误包含变量名。其他选项见 [上游环境变量](environment-variables.md)。

| 名称 | 默认 | 含义和限制 |
| --- | --- | --- |
| WS_REGISTER | N | Y 开启 WS 设备注册、心跳、在线查询和 WS 准入。Y/N 不区分大小写 |
| WS_KEEPALIVE_SECS | 12 | 1–300 秒，建议 12–15。客户端约在 1.5 倍间隔无入站消息时重连 |
| WS_HEARTBEAT_TIMEOUT_SECS | 45 | 至少为上项两倍，至多 3600 秒。控制服务端何时停止投递 |
| MAX_WS_PEERS | 10000 | 1–1000000。计入所有 hbbs WS 握手、控制、查询和已注册连接 |
| MAX_WS_CONN_PER_IP | 64 | 1–1000000。直连在握手前，可信代理在解析真实 IP 后计数 |
| TRUSTED_PROXY_CIDRS | 空 | 逗号分隔 IPv4/IPv6 CIDR。仅当 TCP 对端匹配时，采信唯一、合法的 X-Real-IP，保留 TCP 源端口。忽略 X-Forwarded-For |
| MAX_MESSAGE_KB | 64 | 上游 hbbs 单消息上限，单位 KiB，帧另受 tungstenite 限制。此项未在示例 Compose 中透传 |

即使 WS_REGISTER=N，hbbs 仍限制代理头来源、使用有界发送、按有效路由判断在线，并为升级后未注册的 WS 设定绝对期限。hbbr 没有读取这些新开关。

握手最多 30 秒，升级后 30 秒内必须进入注册流程或完成短请求。注册操作最多 10 秒，单次信令写入最多 5 秒，注册连接关闭尝试最多 1 秒。UDP 和 WS 共用原有限频，单 ID 连续快速注册三次后可能被拒绝，间隔需超过约 6 秒。IP 计数按最近活动计时，约 32 次密集注册和约 300 个不同 ID 的阈值独立于并发限制。共享 NAT 上分批启动，单纯提高并发不会取消注册限频。

Compose 的 SERVER_IMAGE 是本地镜像标签，RELAY_SERVER 是公开中继域名，DATA_DIR 是密钥和数据库目录，PUBLIC_BIND 控制传统端口绑定。SERVER_SUBNET 与 SERVER_GATEWAY 应选不冲突的专用网段。示例仅在确认宿主机 Nginx 的源地址为该网关时信任其 /32。裸机本地代理可用 `127.0.0.1/32,::1/128`。容器内代理请只信任代理自身地址。无法确认时留空。
