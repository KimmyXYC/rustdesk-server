# 验证记录

日期 2026-12-14。服务端源码以 df81cfc 为准，另列早期版本测试。仅在本地 Linux amd64 的独立网络、临时身份和临时数据上验证。不包含生产部署。

## 自动化复现

从仓库根目录执行。Rust 侧需安装 protoc、SQLite、OpenSSL、libsodium 和 Rust 工具链。保留仓库原有编译期 SQLite 文件。协议侧需 Docker Compose v2、OpenSSL、protoc，首次构建需要联网拉取依赖。

```sh
git submodule update --init --recursive
cargo fmt --package hbbs -- --check
rustfmt --edition 2021 --check src/ws_peers.rs
cargo check --locked
cargo clippy --locked --all-targets
cargo test --locked
docker build -t rustdesk-server-ws:1.1.17-ws.1 .
TEST_IMAGE=rustdesk-server-ws:1.1.17-ws.1 tests/ws/run.sh
TEST_IMAGE=rustdesk-server-ws:1.1.17-ws.1 INTERVAL=12 TIMEOUT=45 IDLE_SECONDS=1800 LOAD_MIB=256 tests/ws/run.sh
```

脚本创建独立 Compose 项目、一次性证书、SQLite 卷和 internal 网络，不发布端口。结束后删除测试卷。默认网段 172.29.218.0/24，冲突时设置 LAB_PREFIX 为其他未用的前三段。默认间隔 2 秒、超时 6 秒。探针从原版 rendezvous.proto 生成描述符，使用 Python 同步 WS 客户端和 TLS 1.2 验证测试证书。此限制仅用于稳定同步探针的握手，不约束正式 Nginx。探针同时访问普通协议端口，443 单入口由下述原版客户端另行验证。

| 检查 | 实际结果 |
| --- | --- |
| cargo check、clippy | 退出码 0，有警告，包括旧依赖 nom 5.1.2 的 future-incompat 提示 |
| cargo test | 19 个库测试、14 个 hbbr 测试、1 个 protobuf 递归测试，共 34 通过，0 失败 |
| cargo fmt 检查 | 退出码 1。与 691a45e 对照，common.rs、relay_server.rs、rendezvous_server.rs 既有格式差异仍在。新增 ws_peers.rs 单独检查通过，未统一重排无关代码 |
| 容器 | amd64 和 arm64 本地构建成功。arm64 在 QEMU 用户态执行两个 --version，未在实体机器测吞吐 |
| 部署 | Compose config、独立网络覆盖端口后的 up --wait、hbbs/hbbr 健康检查和 Nginx 配置语法通过 |
| 兼容性 | 以 1.1.16 的建表语句、合成身份和测试密钥启动。错误公钥拒绝，正确身份通过，表结构、身份字段和密钥文件哈希未改变 |

Rust 测试覆盖准入、配置边界、会话撤销、有界投递、心跳刷新与过期、旧任务清理、UDP 切换、限频及 SQLite 插入冲突。协议测试覆盖注册前索取公钥、重复注册、错误 UUID/公钥、共享 IP、可信和伪造来源、断线重连、Pong 不续期、无注册超时、超大帧、默认关闭、无效 key、TCP/WS 在线位图、重启 Close 帧及历史离线。

## 端到端矩阵

普通被控用 UDP 注册，普通主控用 TCP 请求。协议探针对每种组合验证信令后再显式申请中继，核对双向随机数据各 16 × 256 KiB，合计 32 MiB。另一次双 WSS 单连接每方向 256 MiB 逐块比对通过。纯 TCP 中继走 raw，其余组合使用分帧。

| 主控 → 被控 | 协议信令与中继 | 原版 1.5.5 实际桌面 | 点击、指针位置与输入回显 |
| --- | --- | --- | --- |
| 普通 → 普通 | 通过，含 FetchLocalAddr 和 LocalAddr | 通过 | 通过 |
| WSS → 普通 | 通过 | 通过 | 通过 |
| 普通 → WSS | 通过 | 通过 | 通过 |
| WSS → WSS | 通过 | 通过 | 通过 |

使用 [官方 1.5.5 Linux amd64 发布包](https://github.com/rustdesk/rustdesk/releases/tag/1.5.5)，Debian 包 SHA-256 为 `351ad84e10042e061170287ef5332c9fd8d2c8a41596441ea1fefbc452f4f26f`。未修改客户端。隔离的 Xvfb、Openbox 桌面和 KVM 客户系统使用合成数据。未将用户桌面、镜像、凭据或录屏提交至仓库。

### 分层验收和复测步骤

1. 分别启动两台原版客户端，给每台使用独立配置目录和临时身份。普通客户端指向 hbbs 和 hbbr，WSS 客户端只接入通往 Nginx 的测试网络。证书域名为 rd.test，客户端信任实验 CA。核对 TCP 443 建连、TLS、/ws/id 的 101 Upgrade。
2. 核对 RegisterPkResponse 成功和 keep_alive 12000ms。从第三条连接发送 OnlineRequest，检查对应位。保持空闲，观察后续心跳。不能用健康检查代替此步骤。
3. 在主控连接临时设备，核实被控收到请求。需要中继时核对 /ws/relay 的 Upgrade 和 hbbr 配对事件。普通客户端允许 P2P 成功。随后检查真实桌面刷新，点击被控终端并输入每组独立标记，核对被控鼠标位置及主控画面中的回显。
4. 双 WSS 下分别从两端复制随机文本并在对端读取。文件传输用独立 1 MiB 随机文件，比对源和目标 SHA-256。音频在被控端播放 731 Hz 信号，在主控采集 PulseAudio 输出并对照 700、765 Hz。无登录会话的容器可能没有采集流，需单独验证。
5. 仅在实验网重启 Nginx 和 hbbs。确认断线后无需重启客户端即可再次收到注册成功响应。重启窗口可能短暂出现 502，客户端将 Close 也报告为连接结束，需结合协议帧判断是否异常。

### 版本和覆盖范围

- df81cfc 的 amd64 构建完成上表的协议探针和原版客户端验证、双向剪贴板和中继负载。重启 hbbs 时，探针收到 WS Close，原版两个客户端在约 17 秒后自行重新注册。旧记录在重启后不会被判定在线。
- 加入停机通知前的 1c6cb69 服务端另测了 Nginx 短断自动重连。同一测试网使用两个隔离 Linux 网络命名空间执行源地址转换，网关仅放行到代理的 TCP 443 及返回包。一台主控分别连接同出口和另一出口的被控端。服务端数据库中两台设备共享同一来源 IP，第三台使用另一 IP。两条会话均显示桌面并能键鼠操作。
- 4cf75f3 和 df81cfc 两轮双 WSS 会话中，原版客户端从主控向 KVM 被控传输 1 MiB 随机文件，两端 SHA-256 相同。KVM 内有真实登录会话，最终构建主控录音中 731 Hz 傅里叶幅度约 1021，两个邻频分别约 12、10。纯 Xvfb 容器在 df81cfc 的复测中只有静音，不能从中继配对推断可采集音频。
- 空闲长测使用 4cf75f3，WSS 经 Nginx 443，间隔 12 秒、服务端超时 45 秒。第 1800 秒达到 150 次，最终 151 次往返后在线查询通过，关闭后下一秒 TCP 查询为离线。期间旧版 Python 探针另开连接查询时遇到一次 Upgrade 等待超时，未影响原连接。独立 TCP 和限定 TLS 1.2 的 WSS 查询均确认在线。未定位该间歇握手问题根因，未在 df81cfc 重跑完整 30 分钟。
- 已配对但完全无载荷的 hbbr 连接约 30–33 秒后断开，符合原有超时。与 hbbs 空闲设备保活分开核验。不存在静默中继持续 30 分钟的通过结论。

### 尚未覆盖

未在生产数据、第三方 API 的实际登录和设备列表、运营商公网 NAT、Windows、macOS、移动端、实体 ARM、实体显示器或真实音频硬件上验证。未做万连接、跨天压力、长期资源曲线、代理链变化和生产回滚演练。协议级测试可通过仓库脚本复现，原版 GUI、KVM 与 NAT 验证使用临时环境，仍需按上述步骤单独复测。
