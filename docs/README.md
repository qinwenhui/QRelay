# QRelay 文档

## 文档列表

| 文档 | 内容 | 主要读者 |
|------|------|----------|
| [用户指南](./03-user-guide.md) | 快速开始、全部配置项、CLI 命令、消费组、认证与 ACL、压实、死信、指标 | 使用者、运维 |
| [传输协议](./02-protocol.md) | 帧格式、全部消息类型、二进制线格式、错误码、分区分配算法 | 客户端开发者 |
| [客户端实现指南](./04-sdk-guide.md) | Rust SDK 用法；用任意语言实现客户端的步骤、参考实现与自检清单 | 应用开发者 |
| [客户端接入手册](./10-client-integration.md) | 接入路径选择、消息语义、各客户端要点、错误码与重试策略 | 应用开发者 |
| [部署指南](./08-deployment-guide.md) | 运行要求、多平台构建、离线安装、systemd、TLS、升级与回滚 | 运维 |
| [运维手册](./09-operations-runbook.md) | 日常巡检、监控与告警规则、故障处置、热操作、备份与恢复 | 运维 |
| [灾备与仲裁](./07-disaster-recovery.md) | 主备复制、自动故障转移、term 围栏、提升与演练流程 | 运维、架构 |
| [更新日志](../CHANGELOG.md) | 版本变更与 1.x 兼容承诺 | 所有人 |

## 按任务查找

| 我想…… | 看这里 |
|--------|--------|
| 五分钟跑起来 | [README 快速开始](../README.md#快速开始)、用户指南 §1 |
| 理解 QRelay 能做什么、性能如何 | [README](../README.md)、部署指南 §1.4（性能基线） |
| 写生产 / 消费代码 | 客户端接入手册 §1（选路径）→ 客户端实现指南 §2（Rust SDK） |
| 用 Java / Spring 接入 | [qrelay4j](https://github.com/qinwenhui/qrelay4j)、客户端接入手册 §4 |
| 自己实现一个客户端 | 客户端实现指南 §3–§8、传输协议 |
| 处理某个错误码 | 客户端接入手册 §6、传输协议 §4 |
| 把服务端部署上线 | 部署指南、`deploy/bundle-kylin-arm64/README-DEPLOY.md`（ARM64 一键部署包） |
| 配置认证、TLS、配额、磁盘水位 | 用户指南 §5、§6 |
| 做容量规划与性能调优 | 部署指南 §1、运维手册 §5 |
| 搭主备、做切换演练 | 灾备与仲裁、运维手册 §6 |
| 排查故障 | 运维手册 §3（故障处置矩阵）、用户指南 §8 |

## 示例与参考代码

| 位置 | 内容 |
|------|------|
| [`sdk/examples/quickstart.rs`](../sdk/examples/quickstart.rs) | Rust SDK：建题 → 生产 → 消费（含落盘确认、压缩批、时间点回放） |
| [`sdk/examples/raw_protocol.rs`](../sdk/examples/raw_protocol.rs) | 不依赖 SDK 的最小客户端：只用 JSON 线格式实现生产与消费 |
| [`config.yaml`](../config.yaml) | 最小配置 |
| [`config-full-example.yaml`](../config-full-example.yaml) | 全部配置项逐项注释 |
| [`config-auth-example.yaml`](../config-auth-example.yaml)、[`config-dr-standby-example.yaml`](../config-dr-standby-example.yaml) | 认证与 ACL、灾备 standby 示例 |
| [`src/protocol/binfmt.rs`](../src/protocol/binfmt.rs) | 二进制线格式的权威定义（类型码、字段布局、构建与解析） |
| [`bench/run_bench.sh`](../bench/run_bench.sh) | 性能复现脚本 |

## 获取帮助

- [GitHub Issues](https://github.com/qinwenhui/QRelay/issues)：报告问题、提需求
