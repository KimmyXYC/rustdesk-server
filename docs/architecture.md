# hbbs 会话与路由

单实例 hbbs 继续使用原有 PeerMap 和 SQLite。WS 长连接仅存于内存，Nginx 负责 TLS。hbbr 保持上游实现，桌面数据不经过注册队列。

## 注册

```mermaid
sequenceDiagram
    participant C as 设备
    participant N as Nginx
    participant S as hbbs
    participant P as PeerMap / SQLite
    C->>N: WSS /ws/id
    N->>S: Upgrade + X-Real-IP
    S-->>C: 101（经 Nginx）
    opt 先发 RegisterPeer
        C->>S: RegisterPeer(id)
        S-->>C: RegisterPeerResponse(request_pk=true)
    end
    C->>S: RegisterPk(id, uuid, pk)
    S->>P: 限频，读取并锁定此 ID，验证身份
    alt 允许且持久化成功
        P-->>S: 撤销旧路由，安装新会话弱引用
        S-->>C: RegisterPkResponse(OK, keep_alive)
    else 拒绝
        S-->>C: 错误枚举，关闭连接
    end
```

## 心跳与断线重连

```mermaid
sequenceDiagram
    participant D as 设备
    participant S as hbbs
    participant P as Peer
    loop 已注册且未过期
        S->>D: 空 Binary 帧
        D-->>S: 空 Binary 帧
        S->>S: 刷新单调时钟
    end
    alt 读失败、取消或超时
        S->>P: 会话失效，路由不可用
    else 重连先到
        D->>S: 新 WSS + RegisterPk
        S->>P: 校验后替换并通知旧任务退出
        S-->>D: 新连接收到 OK
    end
    Note over S,P: 旧任务退出只释放自己的资源
    opt 服务端重启
        D->>S: 重新 RegisterPk
        S->>P: 从 SQLite 验证并恢复在线
    end
```

## 双 WSS 远程控制

图中所有 WSS 均经 443。长连接仅下发信令，回信和中继各自另建连接。

```mermaid
sequenceDiagram
    participant A as 主控
    participant S as hbbs
    participant B as 被控
    participant R as hbbr
    B->>S: 注册并保持 /ws/id
    A->>S: PunchHoleRequest
    S->>B: PunchHole(SYMMETRIC, relay_server)
    B->>S: 新连接回 RelayResponse
    S-->>A: RelayResponse + 已签名公钥（按版本）
    opt 显式申请中继
        A->>S: RequestRelay
        S->>B: 过滤后的 RequestRelay
        B->>S: RelayResponse
        S->>A: RelayResponse
    end
    A->>R: /ws/relay + RequestRelay(uuid, key)
    B->>R: /ws/relay + RequestRelay(uuid, key)
    R->>R: 校验 key，按 UUID 配对
    A->>B: 经 hbbr 进行原生认证和加密桌面传输
```

## 混合通信

```mermaid
flowchart LR
    W[原版 WS 客户端] -->|WSS 443| N[Nginx]
    N -->|/ws/id 21118| S[hbbs]
    N -->|/ws/relay 21119| R[hbbr]
    T[普通客户端] -->|UDP 注册 21116| S
    T -->|TCP 21115 / 21116| S
    T -->|TCP 21117| R
    S --- P[(SQLite)]
    S --> Q{Peer.route}
    Q -->|有效 WS| M[会话有界队列]
    M --> N
    Q -->|有效 UDP| U[UDP 发送前复核]
    U --> T
    Q -->|过期| X[离线]
```

## 所有权与并发

- `src/ws_peers.rs` 的 Settings 控制准入。全局信号量、分 IP Permit 都由连接任务持有。同步锁只保护计数、时间或待回复表，不跨网络等待。
- `PeerMap::get` 先查缓存，查库后用 entry 合并并发结果。释放 map 锁后获得单个 Peer 写锁。注册的 IP 限频锁在此之前释放。单设备写锁串行执行验证、IP 变化统计、必要的 SQLite 写入和发布。IP 变化锁在写库前释放。没有持有全局表锁执行数据库或网络 I/O。
- Session 的 Arc 分配标识一条连接，Peer 持有 Weak。身份由 Peer 的 UUID、公钥及该引用共同关联。续注册核对 Arc::ptr_eq。替换时在旧会话时间锁内清除时间，随后通知退出。不会按设备 ID 执行异步删除。
- 每个设备任务在一个 select 循环里处理入站、16 项有界队列、心跳、过期、替换和退出。查路由和入队均检查有效性，写前复核，已开始的系统调用无法撤回。UDP 的 1024 项内部通道按 ID 和目标地址再次核对。队列满即返回错误，不跨传输回退。
- Pending 保存短连接应答所有权。回包取走 sink 并在解锁后发送。地址同时撞车时拒绝覆盖，取消时只移除同一所有者。设备注册不占用这个表。
