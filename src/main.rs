//! QRelay 服务端入口
//!
//! 模块实现全部位于 lib crate（`src/lib.rs`），本文件只做启动编排：
//! Banner → 参数解析 → 配置加载（校验 + 未知字段扫描）→ 日志 → Runtime。
//! （此前 main.rs 重复声明整棵 mod 树，bin 目标把所有模块
//! 重编译一遍，`pub` API 在 bin 内不可达导致大量伪 dead_code 警告。）
//!
//! v0.9.1 起启动面：
//! - 配置路径：`--config/-c <路径>` = 位置参数 > `QRELAY_CONFIG` 环境变量
//!   > 缺省 `config.yaml`（手写解析，不引 clap——服务端零依赖风格）；
//! - `--version/-V`、`--help/-h`；
//! - 配置先过 `validate()`（地址可解析、数值合理、TLS 文件存在，问题
//!   一次性全报）再启动，未知字段打 warning（拼写错误不再静默吞掉）。

// 全局分配器换成 mimalloc：消息中继的分配画像 = 海量短生命周期小对象
// （帧缓冲、Bytes、JSON 中间结构），系统 malloc 在多线程下锁竞争与
// 碎片都吃亏；mimalloc thread-local free list 恰好对口。
//
// 可选 jemalloc（编译开关，A/B 用）：`cargo build --release --features jemalloc`。
// 两个声明按 feature 互斥；examples/bench.rs 自带 mimalloc 声明，不受此
// 开关影响（压测客户端恒定，只比服务端）。
#[cfg(not(feature = "jemalloc"))]
#[global_allocator]
static GLOBAL_ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL_ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// 当前二进制链入的全局分配器名（启动日志回显，A/B 时核对用）
const ALLOCATOR_NAME: &str = if cfg!(feature = "jemalloc") {
    "jemalloc"
} else {
    "mimalloc"
};

use anyhow::{bail, Result};
use tracing::{error, info, warn};

use qrelay::banner::{print_banner, BannerConfig};
use qrelay::config::Config;
use qrelay::runtime::Runtime;

#[tokio::main]
async fn main() -> Result<()> {
    // 打印 Banner
    print_banner(&BannerConfig::default());

    // 解析命令行（--help/--version 在此内部处理后退出）
    let config_path = parse_config_path(std::env::args().skip(1))?;

    // 加载配置 + 扫描未知字段（拼写错误 warning，不拒载）
    let (config, unknown) = Config::load_and_scan(&config_path)?;

    // 初始化日志（带热调级 Handle；RUST_LOG 环境变量启动时优先）
    qrelay::logging::init(&config.log.level);

    info!("QRelay 启动中...");
    info!("全局分配器: {}", ALLOCATOR_NAME);
    info!("配置文件: {}", config_path.display());
    for u in &unknown {
        warn!("未知配置字段: {}", u);
    }

    // 基础校验：地址/数值/文件存在性，全部问题一次报完再退出
    if let Err(problems) = config.validate() {
        for p in &problems {
            error!("配置校验失败: {}", p);
        }
        bail!(
            "配置校验发现 {} 处问题（详见上方日志），拒绝启动",
            problems.len()
        );
    }

    // 创建并启动运行时（记录配置路径 → SIGHUP 热重载可用）
    let mut runtime = Runtime::new(config)?.with_config_path(&config_path);
    runtime.run().await?;

    Ok(())
}

/// 解析配置文件路径。
///
/// 优先级：`--config/-c`（含 `--config=<路径>` 形式）= 位置参数 >
/// `QRELAY_CONFIG` 环境变量 > 缺省 `config.yaml`。
/// `--config` 与位置参数同时出现时显式旗标优先；其余旗标一律报错
/// （悄悄吞掉打错的参数比报错更坑）。
fn parse_config_path<I: Iterator<Item = String>>(args: I) -> Result<std::path::PathBuf> {
    let mut from_flag: Option<String> = None;
    let mut positional: Option<String> = None;

    let mut it = args.peekable();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "-h" | "--help" => {
                print_usage();
                std::process::exit(0);
            }
            "-V" | "--version" => {
                println!("qrelay {}", env!("CARGO_PKG_VERSION"));
                std::process::exit(0);
            }
            "-c" | "--config" => {
                if from_flag.is_some() {
                    bail!("--config 重复出现");
                }
                let Some(v) = it.next() else {
                    bail!("--config 缺少参数值（如 --config /etc/qrelay/config.yaml）")
                };
                from_flag = Some(v);
            }
            _ if arg.starts_with("--config=") => {
                if from_flag.is_some() {
                    bail!("--config 重复出现");
                }
                from_flag = Some(arg["--config=".len()..].to_string());
            }
            _ if arg.starts_with('-') => {
                bail!("未知选项 '{}'（-h 查看用法）", arg);
            }
            _ => {
                if positional.is_some() {
                    bail!("多余的参数 '{}'（配置文件路径只需一个）", arg);
                }
                positional = Some(arg);
            }
        }
    }

    let path = from_flag
        .or(positional)
        .or_else(|| std::env::var("QRELAY_CONFIG").ok())
        .unwrap_or_else(|| "config.yaml".to_string());
    Ok(std::path::PathBuf::from(path))
}

fn print_usage() {
    println!(
        "QRelay v{} —— 轻量 CDC 消息中继\n\
         \n\
         用法:\n\
         \x20 qrelay [配置文件] [选项]\n\
         \n\
         参数:\n\
         \x20 [配置文件]            YAML 配置路径（缺省 config.yaml）\n\
         \n\
         选项:\n\
         \x20 -c, --config <路径>   配置文件路径（等价位置参数；也可用 QRELAY_CONFIG 环境变量）\n\
         \x20 -V, --version         打印版本号并退出\n\
         \x20 -h, --help            打印本帮助并退出\n\
         \n\
         配置优先级: --config/-c = 位置参数 > QRELAY_CONFIG > config.yaml\n\
         热重载(Unix): kill -HUP <pid> 重读配置，热生效 log.level 与 auth.tokens\n\
         字段说明: config-full-example.yaml（全字段注释版）",
        env!("CARGO_PKG_VERSION")
    );
}
