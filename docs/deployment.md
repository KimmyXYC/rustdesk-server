# Docker 与 Nginx 部署

先在空目录和隔离网络验收。现有服务升级前阅读[升级与回滚](upgrade-and-rollback.md)。以下命令只适用于拟部署的独立项目，不能与正在使用相同端口或目录的另一个实例同时启动。

## 使用 GHCR 镜像

推送 feature/websocket-registration 分支后，Actions 在两种原生架构上构建，分别运行 hbbs 和 hbbr 的版本检查，再发布合并清单。ws 标签随分支更新。部署时从成功的工作流摘要复制完整的 `ghcr.io/kimmyxyc/rustdesk-server@sha256:…`，将其写入 ws.env 的 SERVER_IMAGE。也可使用 `ghcr.io/kimmyxyc/rustdesk-server:sha-<完整提交 SHA>`。

若包为私有，先用具有 read:packages 权限的账号登录 ghcr.io。由于 Compose 设置了 pull_policy: never，启动前需显式执行 `docker pull` 拉取 SERVER_IMAGE 指定的完整引用。不要在使用远程镜像时再执行本地构建覆盖该标签。

## 构建

需要 Git、Docker BuildKit 和 Compose v2。使用已审核的分支提交及其 gitlink。仓库已有 .env 和用于编译的 SQLite 文件，勿用生产数据覆盖它们。

```sh
git submodule update --init --recursive
git submodule status
git rev-parse HEAD
docker build -t rustdesk-server-ws:1.1.17-ws.1 .
```

在 amd64 构建机上也可以分别构建两个平台的本地镜像，无需推送。

```sh
docker buildx build --platform linux/amd64 --load -t rustdesk-server-ws:1.1.17-ws.1-amd64 .
docker buildx build --platform linux/arm64 --load -t rustdesk-server-ws:1.1.17-ws.1-arm64 .
```

Dockerfile 固定 Rust 1.94.0 和 Debian bookworm-slim 的多架构 digest。构建阶段用本机架构运行工具，跨架构时安装目标标准库和 GCC。按 src/database.rs 创建空编译期 schema，使用 cargo build --locked。上下文排除实际数据目录和根目录密钥。构建需要访问 Debian、Rust、Cargo 与 Git 依赖源。系统包源没有时间快照，无法保证逐字节一致。建议保留构建提交、docker image inspect 输出的镜像 ID 和离线镜像归档。旧版上游 Docker 构建脚本不包含这些部署约定。

## 配置与启动

1. 用 `cp -n .env.example ws.env` 创建独立设置文件。编辑 RELAY_SERVER、DATA_DIR、SERVER_IMAGE 和网段。选用与本机架构匹配的本地标签。示例不开启 WS 注册，验收时明确设 `WS_REGISTER=Y`。核实代理来源后再启用 TRUSTED_PROXY_CIDRS。
2. 新部署使用空的专属数据目录，权限 0700。迁移只挂载已核实的现有目录副本，检查 id_ed25519、id_ed25519.pub、db_v2.sqlite3 完整且可读写。旧数据库若使用 DB_URL 自定义路径须显式映射。密钥文件不得进入 Git、构建上下文或日志。示例以容器 root 运行，宿主机需保护该目录。
3. 执行下列命令。服务共享 /data。hbbs 先生成或读取密钥，健康后才启动 hbbr，二者都使用 `-k -`。pull_policy 为 never。

```sh
docker compose --env-file ws.env -f compose.yaml config -q
docker compose --env-file ws.env -f compose.yaml up -d --no-build --wait
docker compose --env-file ws.env -f compose.yaml ps
```

健康检查仅确认文件和 TCP 监听。通过后仍须执行真实注册、心跳、在线查询和控制测试。

## 入口

| 端口 | 角色 | 发布 |
| --- | --- | --- |
| 443/TCP | 现有 HTTPS Nginx | 域名证书及完整证书链 |
| 21114 | 现有 lejianwen API | 保留原容器、数据、认证及 location |
| 21115/TCP | NAT 和在线查询 | 传统客户端 |
| 21116/TCP、UDP | 原生 ID | 传统客户端 |
| 21117/TCP | 原生 Relay | 传统客户端 |
| 21118、21119/TCP | hbbs、hbbr 的 WS | 仅 127.0.0.1，对外只走 Nginx |

将 [deploy/nginx-ws.conf](../deploy/nginx-ws.conf) 的两个精确 location 合入宿主机已有 TLS server，替换同名旧段，避免重复。先做 nginx -t，确认通过再按已有流程重载。示例覆盖来源头，120 秒读写超时适合默认心跳。若增长周期，同步提高代理和上层网关超时。已有负载均衡器时只在受信链上还原 remote_addr。若 Nginx 在容器内，应通过独立私网服务名访问并相应修改可信来源，容器内 127.0.0.1 指向自身。

此 Compose 只管理 hbbs、hbbr。现有 API 若依赖原 Compose 网络名称、别名、数据库挂载或容器名称，升级时把这两个服务的镜像和设置合入原编排，保留相关网络和挂载。不要对原项目执行 down、清卷或删除孤立服务。
