# RustDesk Server 原生 WebSocket 注册分支

本地开发分支 `feature/websocket-registration` 基于 [官方 691a45e](https://github.com/rustdesk/rustdesk-server/commit/691a45e851f68fd7144d5936990a7f7eab9278b4)，保留 AGPL-3.0、原作者及原有协议。新增 hbbs 的原版 WS 被控端注册、保活、在线状态和混合信令路由。未修改客户端、hbbr、数据库格式或 protobuf。

**默认关闭。** 按[部署文档](docs/deployment.md)构建本地镜像，复制 .env.example 为 ws.env，调整域名、数据目录和可信代理，设 WS_REGISTER=Y。在现有 Nginx TLS 站点加入 [WS 路径](deploy/nginx-ws.conf)。请勿直接将此示例指向正在使用的生产目录。

原版 Linux 1.5.5 在隔离环境完成四种组合的桌面和键鼠验证。注册身份的可信程度受原协议约束，部署前请阅读[安全边界](docs/security.md)和[测试记录及限制](docs/testing.md)。分支推送后由 [Actions](https://github.com/KimmyXYC/rustdesk-server/actions/workflows/ghcr-ws.yaml) 发布双架构镜像 `ghcr.io/kimmyxyc/rustdesk-server:ws`，部署时建议固定 `sha-<完整提交 SHA>` 或 digest。下面的上游下载链接不包含本修改。

- [架构与时序](docs/architecture.md) · [上游和参考实现调查](docs/upstream-analysis.md) · [协议与客户端设置](docs/websocket-registration.md)
- [配置](docs/configuration.md) · [升级、回滚和上游同步](docs/upgrade-and-rollback.md) · [变更记录](CHANGELOG.md)

---

# RustDesk Server Program

[![build](https://github.com/rustdesk/rustdesk-server/actions/workflows/build.yaml/badge.svg)](https://github.com/rustdesk/rustdesk-server/actions/workflows/build.yaml)

[**Download**](https://github.com/rustdesk/rustdesk-server/releases)

[**Manual**](https://rustdesk.com/docs/en/self-host/)

[**Configuration & environment variables**](docs/environment-variables.md)

[**FAQ**](https://github.com/rustdesk/rustdesk/wiki/FAQ)

[**How to migrate OSS to Pro**](https://rustdesk.com/docs/en/self-host/rustdesk-server-pro/installscript/#convert-from-open-source)

Self-host your own RustDesk server, it is free and open source.

> [!IMPORTANT]
> **Need more features?** [RustDesk Server Pro](https://rustdesk.com/pricing.html) might suit you better.
>
> **Want to develop your own server?** Start with [rustdesk-server-demo](https://github.com/rustdesk/rustdesk-server-demo), a simpler starting point than this repository.

## How to build manually

```bash
cargo build --release
```

Three executables will be generated in target/release.

- hbbs - RustDesk ID/Rendezvous server
- hbbr - RustDesk relay server
- rustdesk-utils - RustDesk CLI utilities

You can find updated binaries on the [Releases](https://github.com/rustdesk/rustdesk-server/releases) page.

## Configuration

`hbbs` and `hbbr` can be configured with command-line flags, environment
variables, or an `.env` / config file. Run `hbbs --help` or `hbbr --help` to see
the available flags.

The most common options:

| Option | Flag | Env var | Applies to | Purpose |
| --- | --- | --- | --- | --- |
| Key | `-k` | `KEY` | hbbs, hbbr | `hbbs` loads/generates one by default |
| Bind address | `-b` | `BIND` | hbbs, hbbr | Local IP address to listen on (default: all interfaces; requires 1.1.17+) |
| Port | `-p` | `PORT` | hbbs, hbbr | Listening port (hbbs `21116`, hbbr `21117`) |
| Relay servers | `-r` | `RELAY-SERVERS` | hbbs | Override when the relay uses a different address or a non-standard port |
| Force relay | — | `ALWAYS_USE_RELAY` | hbbs | `Y` disables direct connections |
| Log level | — | `RUST_LOG` | hbbs, hbbr | e.g. `debug` (default `info`) |

See **[docs/environment-variables.md](docs/environment-variables.md)** for the
full list of variables, the file/flag/env precedence rules, database and relay
bandwidth tuning, Docker image variables, and examples.

## Installation

Please follow this [doc](https://rustdesk.com/docs/en/self-host/rustdesk-server-oss/)
