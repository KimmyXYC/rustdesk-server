# 升级、回滚与同步上游

## 升级

1. 记录旧镜像的不可变 ID、标签、Compose 展开配置、目录映射、Nginx 配置、服务启动参数及公钥指纹。敏感配置离线保管。预先备好旧镜像。先在独立网络和数据副本上演练。
2. 本分支未改数据库表、索引、protobuf 或密钥格式。1.1.16 到所选基线的 src/database.rs 只改动连接数参数读取。**无需数据库迁移**。仍应结合第三方 API 版本核实共享挂载和额外表。
3. 在获准的维护窗口内停掉相关旧 hbbs/hbbr，协调共享写者，使用 SQLite 一致性备份或停写后的完整快照（含可能的 WAL、SHM），保存 id_ed25519 和 id_ed25519.pub 及其权限。校验恢复副本可读、完整性检查通过。不要对正在写入的 SQLite 只复制主文件。
4. 保留原服务数据路径、API 容器及其认证，切换指定服务的镜像。先保持 WS_REGISTER=N，检查健康、密钥指纹、老客户端和 API，再按[部署说明](deployment.md)确认代理地址并单独开启 hbbs 注册。更改环境变量需重建容器，仅 restart 不会刷新环境。
5. 逐项检查[测试清单](testing.md)。尤其注意同 IP 限频、时钟、代理的空闲超时和中继流量。镜像内程序版本仍为 1.1.17，请在运维记录里另记 Git 提交和镜像 ID。

## 回滚

- 仅需暂停 WS 被控支持时，将 WS_REGISTER 设为 N 并重新创建 hbbs。原版 WS 被控将无法注册。此操作仍保留本分支代理头限制等通用修复。
- 完整回退时停止新实例，恢复记录的镜像、参数、挂载和 Nginx 配置。默认复用原数据库与同一密钥对，不能让两套进程同时写同一目录。只有确认数据损坏或不兼容才离线恢复一致快照，先保留故障现场，评估快照后新注册记录的损失。禁止删除卷或重新生成密钥。
- 检查公钥指纹、SQLite 完整性、普通客户端注册、中继及既有 API 登录。保留第三方数据库和容器。回退会断开活动连接，客户端需要重新连接。

## 上游同步

origin 是维护者 fork，upstream 指向 https://github.com/rustdesk/rustdesk-server 。当前基线见[调查](upstream-analysis.md)。以下示例在干净工作区创建本地审查分支，先审阅目标 SHA 和子模块变动。

```sh
git fetch upstream --tags
git switch feature/websocket-registration
git switch -c review/ws-upstream
git log --oneline 691a45e..upstream/master
git diff 691a45e upstream/master -- Cargo.lock Cargo.toml libs/hbb_common src
candidate=$(git rev-parse upstream/master)
git merge --no-commit --no-ff "$candidate"
git submodule update --init --recursive
```

确认冲突解决后用 --locked 构建，复查注册校验、消息上限、密钥和代理处理，运行协议、原版客户端及两种架构测试，再更新基线、版本和变更记录并提交。若需放弃未提交的合并，使用 git merge --abort，再按当前 gitlink 恢复子模块。不要跟踪子模块浮动分支。对外提供修改版服务时保留原版权和许可证，并向网络用户提供对应源码获取入口。
