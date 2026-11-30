//! QRelay CLI - 命令行工具
//!
//! 用于操作 QRelay 消息中间件

mod client;
mod commands;

use anyhow::Result;
use clap::{Parser, Subcommand};
use client::ConnectOptions;

/// QRelay CLI 主程序
#[derive(Parser, Debug)]
#[command(
    name = "qrelay-cli",
    about = "QRelay CLI - Command line tool for QRelay message broker",
    version
)]
struct Cli {
    /// Broker 地址
    #[arg(short = 'a', long, default_value = "127.0.0.1:15367")]
    address: String,

    /// 认证 token（服务端启用 auth 时必填；连接后自动发 AUTH）
    #[arg(long, env = "QRELAY_TOKEN")]
    token: Option<String>,

    /// 使用 TLS 连接（服务端需配置 server.tls 监听端口）
    #[arg(long)]
    tls: bool,

    /// TLS 跳过证书校验（自签证书；仅限内网/测试）
    #[arg(long, requires = "tls")]
    tls_insecure: bool,

    #[command(subcommand)]
    command: Commands,
}

/// CLI 子命令
#[derive(Subcommand, Debug)]
enum Commands {
    /// Topic 管理
    Topic {
        #[command(subcommand)]
        action: commands::topic::TopicCommands,
    },
    /// 生产消息
    Produce {
        /// Topic 名称
        #[arg(value_name = "TOPIC")]
        topic: String,

        /// 消息 key
        #[arg(short = 'k', long)]
        key: Option<String>,

        /// 消息值 (JSON 格式)
        #[arg(short = 'v', long, value_name = "VALUE")]
        value: String,

        /// 分区号
        #[arg(short = 'p', long, default_value = "0")]
        partition: i32,

        /// 持久化等级：1 = page cache 即应答（缺省）；2 = fsync 后应答（掉电不丢）
        #[arg(short = 'a', long, default_value = "1")]
        acks: u8,
    },
    /// 消费消息
    Consume {
        /// Topic 名称
        #[arg(value_name = "TOPIC")]
        topic: String,

        /// 消费组名称
        #[arg(short = 'g', long)]
        group: String,

        /// 从最早消息开始消费
        #[arg(long, conflicts_with = "offset")]
        from_beginning: bool,

        /// 最大消息数（0 表示无限制）
        #[arg(long, default_value = "0")]
        max: i32,

        /// 持续消费新消息
        #[arg(long)]
        follow: bool,

        /// 从指定 offset 开始消费
        #[arg(long, conflicts_with = "from_beginning")]
        offset: Option<i64>,

        /// 每次 FETCH 拉取的最大字节数
        #[arg(long, default_value = "8192")]
        batch_size: i32,

        /// 长轮询等待毫秒数（v0.6，follow 模式追平后挂起等服务端新消息；
        /// 0 = 立即返回客户端自轮询。默认取 --timeout 值）
        #[arg(long)]
        wait_ms: Option<u32>,

        /// 协商 Span 应答：FETCH 应答 0x10 原始字节直通
        /// （服务端组帧开销降一个量级；老服务端自动降级）
        #[arg(long)]
        span: bool,
    },
    /// 消费组管理
    Group {
        #[command(subcommand)]
        action: commands::group::GroupCommands,
    },
    /// 死信投递（v0.6.3）：把失败消息转入 {topic}.dlq
    Dlq {
        /// Topic 名称
        #[arg(value_name = "TOPIC")]
        topic: String,

        /// 分区号
        #[arg(short = 'p', long, default_value = "0")]
        partition: i32,

        /// 失败消息的 offset
        #[arg(long)]
        offset: i64,

        /// 报告失败的消费组
        #[arg(short = 'g', long)]
        group: String,

        /// 失败原因
        #[arg(short = 'r', long, default_value = "")]
        reason: String,

        /// 已重试次数
        #[arg(long, default_value = "0")]
        retry_count: u32,

        /// 持久化等级：1 = page cache 即应答（缺省）；2 = fsync 后应答
        #[arg(short = 'a', long, default_value = "1")]
        acks: u8,
    },
    /// 按时间查 offset（v0.8 时间戳索引）：定位首条 timestamp >= 目标 的消息
    Offset {
        /// Topic 名称
        #[arg(value_name = "TOPIC")]
        topic: String,

        /// 分区号
        #[arg(short = 'p', long, default_value = "0")]
        partition: i32,

        /// 目标时间：epoch 毫秒 / RFC3339 / 相对偏移（-1h -30m -2d）
        #[arg(short = 't', long)]
        at: String,
    },
    /// 计划内提升（v0.9 自动仲裁）：向 standby 发 Promote，提升其为主并围栏老主
    Failover {
        /// 提升原因（审计追溯，记入服务端日志）
        #[arg(short = 'r', long, default_value = "planned switchover")]
        reason: String,
    },
    /// 在线备份数据目录（不停服一致性快照，本地文件操作；详见 docs/09 §备份恢复）
    Backup {
        /// 服务端数据目录（storage.data_dir，须与数据盘同机执行）
        #[arg(long, value_name = "DIR")]
        data_dir: std::path::PathBuf,

        /// 备份输出目录（必须不存在或为空）
        #[arg(long, value_name = "DIR")]
        out: std::path::PathBuf,

        /// 拷贝完成后按 manifest 逐文件重算 CRC 校验
        #[arg(long, default_value_t = false)]
        verify: bool,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    let conn = ConnectOptions {
        address: cli.address.clone(),
        token: cli.token.clone(),
        tls: cli.tls,
        tls_insecure: cli.tls_insecure,
    };

    match cli.command {
        Commands::Topic { action } => {
            commands::topic::execute(&conn, action).await?;
        }
        Commands::Produce {
            topic,
            key,
            value,
            partition,
            acks,
        } => {
            let opts = commands::produce::ProduceOpts {
                topic,
                key,
                value,
                partition,
                acks,
            };
            commands::produce::execute(&conn, opts).await?;
        }
        Commands::Consume {
            topic,
            group,
            from_beginning,
            max,
            follow,
            offset,
            batch_size,
            wait_ms,
            span,
        } => {
            let opts = commands::consume::ConsumeOpts {
                topic,
                group,
                from_beginning,
                max,
                follow,
                timeout: 1000,
                offset,
                batch_size,
                wait_ms,
                span,
            };
            commands::consume::execute(&conn, opts).await?;
        }
        Commands::Group { action } => {
            commands::group::execute(&conn, action).await?;
        }
        Commands::Dlq {
            topic,
            partition,
            offset,
            group,
            reason,
            retry_count,
            acks,
        } => {
            let opts = commands::dlq::DlqOpts {
                topic,
                partition,
                offset,
                group,
                reason,
                retry_count,
                acks,
            };
            commands::dlq::execute(&conn, opts).await?;
        }
        Commands::Offset {
            topic,
            partition,
            at,
        } => {
            let opts = commands::offset::OffsetOpts {
                topic,
                partition,
                at,
            };
            commands::offset::execute(&conn, opts).await?;
        }
        Commands::Failover { reason } => {
            let opts = commands::failover::FailoverOpts { reason };
            commands::failover::execute(&conn, opts).await?;
        }
        Commands::Backup {
            data_dir,
            out,
            verify,
        } => {
            commands::backup::execute(&data_dir, &out, verify)?;
        }
    }

    Ok(())
}
