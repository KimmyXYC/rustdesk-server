# 上游调查和选型

2026-12-14 核对 Git 对象、协议、历史变更和测试源码。下列链接固定到调查快照。参考仓库的测试仅作设计对照，本项目的实际执行结果见 [testing.md](testing.md)。

## 官方实现

- [服务端 1.1.16](https://github.com/rustdesk/rustdesk-server/tree/73523b31cfd25d77dee862e6fc9f5e1fb5e485ef) 的 `src/rendezvous_server.rs` 在 WS 握手取代理 IP 后构造零端口，同 IP 的短连接可能共用响应地址。[e5c0a42 / #725](https://github.com/rustdesk/rustdesk-server/commit/e5c0a42) 已保留连接端口。
- 选用核查时的 [master 691a45e851f68fd7144d5936990a7f7eab9278b4](https://github.com/rustdesk/rustdesk-server/tree/691a45e851f68fd7144d5936990a7f7eab9278b4)，比最新标签 1.1.16 多 27 个提交。Cargo 包号 1.1.17，尚无对应稳定标签。该基线已包含上述端口修复、消息大小限制和 #761 依赖安全更新。保留 Cargo.lock、上游作者、版权和 AGPL-3.0。
- [基线信令实现](https://github.com/rustdesk/rustdesk-server/blob/691a45e851f68fd7144d5936990a7f7eab9278b4/src/rendezvous_server.rs) 的 `handle_tcp` 仍对 RegisterPk 返回 NOT_SUPPORT，握手采信任意来源的代理头，短连接读超时不能维持空闲设备注册。UDP 的注册与目标推送依赖 socket_addr 和 last_reg_time。仅把响应改成 OK 不能让已注册 WS 收到请求。原有边界测试位于该文件末尾、`src/relay_server.rs` 和 `tests/protobuf_recursion.rs`。
- [hbbr](https://github.com/rustdesk/rustdesk-server/blob/691a45e851f68fd7144d5936990a7f7eab9278b4/src/relay_server.rs) 的 `make_pair_` 校验配置的 key，再按 UUID 配对。只有双 TCP 切换 raw，混合和双 WS 由 StreamTrait 分帧传输。`relay` 双向转发并限制写入和空闲时间。现有 `paired_legs_carry_frames_past_the_relay_request_bound` 和本分支跨协议测试支持保持 hbbr 原样的决定。
- [原版客户端 1.5.5](https://github.com/rustdesk/rustdesk/blob/c8fcee54fa301850cbe22190e0c2dc38ba4f67bf/src/rendezvous_mediator.rs) 的 `start` 选择 WS 时进入 `start_tcp`，`register_pk` 提交设备 ID、UUID 和公钥。`handle_resp` 将 keep_alive 秒转为毫秒。第 638–696 行收到空载荷就原样回空字节，超过间隔的 1.5 倍未收到消息将重连。`handle_punch_hole` 可进入 `create_relay`，通过新连接回信。另见 [client.rs](https://github.com/rustdesk/rustdesk/blob/c8fcee54fa301850cbe22190e0c2dc38ba4f67bf/src/client.rs) 的 `query_online_states_` 使用 ID 端口减一，向 hbbs 的 RequestRelay 并不保证携带 licence_key。注册和中继入场是不同检查点。调查时客户端 master 为 536249f4，本次验收固定 1.5.5。
- 服务端固定 [hbb_common 69cea8dafee147848ae88702029f4bf7df7224c3](https://github.com/rustdesk/hbb_common/blob/69cea8dafee147848ae88702029f4bf7df7224c3/protos/rendezvous.proto)。客户端引用 [4aa4ed26519b15ede45ca3fa5b955c687b4cd3ae](https://github.com/rustdesk/hbb_common/blob/4aa4ed26519b15ede45ca3fa5b955c687b4cd3ae/src/websocket.rs)，其中 `check_ws`、Binary 收发和文件末尾路径断言说明域名下 21115、21116 映射 /ws/id，21117 映射 /ws/relay。直接填写 IP 可能选择 ws 和原端口加二。两版注册、保活、在线位图与中继所需字段兼容，未引入新版本的扩展协商。

## 其他实现

下表均以各自的 src/rendezvous_server.rs 为入口。各 fork 根目录 LICENSE 均为 GNU Affero General Public License。独立编写本分支实现和测试，未移植第三方代码，也未引入其运行依赖。

| 参考和版本 | 核对内容与取舍 |
| --- | --- |
| [Patina 2a4c4f0](https://github.com/gleruzh/patina/tree/2a4c4f0a32e635ba0045fd5b11b953aeab10661a)，38ddda9 | src/ws_peers.rs 的 WsSettings::from_env、WS_REGISTER、WS_KEEPALIVE_SECS、WsPeers::route、写任务和析构，handle_ws_register_pk 与 handle_ws_heartbeat。对照 newest_connection_wins_and_cleanup_is_owner_checked、writer_sends_keepalive_only_when_registered 和 tests/e2e/scripts/run-matrix.sh。本分支用 Peer 弱引用和单任务收发。 |
| [CortenDesk a0b469e](https://github.com/marcpope/cortendesk-server/tree/a0b469eddc56b9485d85926ef27816332ab02463)，80e9ef4 | register_pk_locked、send_to_peer 维护 TCP/WS 存活并转发 RequestRelay。tests/stream_registration.rs 覆盖同 IP、重连、伪造身份、空闲心跳及持久化失败。本分支仅新增 WS 设备，失效后禁止回退旧 UDP 地址。 |
| [lejianwen fb8b5b9](https://github.com/lejianwen/rustdesk-server/tree/fb8b5b9cf494d045f0feb370d83913b1a7506388)，872f1f9 | handle_register_pk 和按地址索引的 ws_map。未见与上述矩阵等价的专项测试。地址只用于寻址，不能作为设备身份。 |
| [alonginwind 09b4291](https://github.com/alonginwind/rustdesk-server/tree/09b4291c737e4f4edfe39b9c8bd98c0e3510ba3b)，6f5fb2b、f7e508c | 同 LAN 多连接与 TCP/WS 保活，send_heartbeat、send_keep_alive。文件末尾测试覆盖转发字段过滤、UUID 和大小限制。本分支不对未注册连接发送应用心跳。 |
| [bropines 876a723](https://github.com/bropines/rustdesk-server/tree/876a72388011dd2d63edb68d3b92f4810385be89)，10c1668 | send_to_ws_peer、remove_ws_peer 的 conn_id 检查，ws_client_addr_trusts_headers_only_from_trusted_proxies。未启用额外 KEY_EXCHANGE_V1。 |
| [官方 PR 657](https://github.com/rustdesk/rustdesk-server/pull/657)，[2f7da26](https://github.com/rustdesk/rustdesk-server/commit/2f7da269f9d1dcb1f32c1662cd784a6ae7d8eb36) | 在 handle_tcp 处理 RegisterPk、RegisterPeer 和 OnlineRequest，取出并放回 tcp_punch 中的 sink。差异集中在单个源文件。本分支分离一次性应答和设备长连接。 |
