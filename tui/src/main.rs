//! QRelay TUI —— 运维监控终端界面
//!
//! 双数据通道：TCP 管理面（qrelay-sdk，AUTH/TLS 白拿）+ metrics HTTP。
//! 用法：
//! ```text
//! qrelay-tui [ADDRESS] [--metrics ADDR] [--token T] [--tls] [--tls-insecure]
//! ```
//! ADDRESS 缺省 127.0.0.1:15367；--token 同 CLI 支持 QRELAY_TOKEN 环境变量。
//!
//! `--snapshot`：无头模式——拉两拍数据渲染一帧到 stdout（不做全屏/raw
//! mode），用于冒烟验证与自动化测试。

mod app;
mod cmd;
mod data;
mod ui;

use std::io::{self, Write};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use clap::Parser;
use crossterm::event::{self, Event, KeyEventKind};
use crossterm::execute;
use qrelay_sdk::ConnectionOptions;

use app::App;
use cmd::AdminCommand;
use data::{poll_loop, Snapshot};

#[derive(Parser, Debug)]
#[command(name = "qrelay-tui", version, about = "QRelay 运维监控 TUI（ratatui）")]
struct Args {
    /// Broker 地址（host:port）
    #[arg(default_value = "127.0.0.1:15367")]
    address: String,

    /// metrics HTTP 端点（服务端 metrics.bind_address）；缺省自动探测同主机 16369
    #[arg(long)]
    metrics: Option<String>,

    /// 认证 token（也可经 QRELAY_TOKEN 环境变量）
    #[arg(short = 't', long, env = "QRELAY_TOKEN")]
    token: Option<String>,

    /// TLS 连接
    #[arg(long)]
    tls: bool,

    /// TLS 跳过证书校验（自签/内网）
    #[arg(long)]
    tls_insecure: bool,

    /// 刷新间隔毫秒（250-10000）
    #[arg(long, default_value_t = 1000)]
    interval: u64,

    /// 初始页签 1-4（Overview/Topics/Groups/Events）
    #[arg(long)]
    tab: Option<u8>,

    /// 无头模式：拉两拍数据渲染一帧文本到 stdout 后退出（冒烟/自动化）
    #[arg(long)]
    snapshot: bool,

    /// 无头模式下直接执行一条面板命令（不经确认弹窗；如 "topic create demo 2"）
    #[arg(long)]
    exec: Option<String>,

    /// 无头模式下渲染命令面板并预填文本（布局验证）
    #[arg(long)]
    palette: Option<String>,

    /// 无头模式下设置初始选中行（Topics 页验证窗口化滚动）
    #[arg(long)]
    select: Option<usize>,
}

fn build_options(args: &Args) -> ConnectionOptions {
    let mut opts = ConnectionOptions::new(&args.address);
    // 空串 token 视为未提供（QRELAY_TOKEN= 场景）——否则对未开认证的
    // 服务端发 AUTH 会吃 1007
    if let Some(t) = args.token.as_deref().filter(|t| !t.is_empty()) {
        opts = opts.with_token(t);
    }
    if args.tls {
        opts = opts.with_tls(args.tls_insecure);
    }
    opts
}

fn main() -> Result<()> {
    let args = Args::parse();
    let metrics_addr = resolve_metrics(&args);

    if args.snapshot {
        snapshot_mode(&args, metrics_addr)
    } else {
        interactive_mode(&args, metrics_addr)
    }
}

fn apply_start_tab(app: &mut App, tab: Option<u8>) {
    if let Some(t) = tab {
        if (1..=4).contains(&t) {
            app.tab = app::Tab::ALL[(t - 1) as usize];
        }
    }
}

/// metrics 端点：显式 --metrics 优先；未给时自动探测同主机 16369
/// （推荐部署约定），探测失败不致命（TUI 降级运行）
fn resolve_metrics(args: &Args) -> Option<String> {
    if let Some(m) = &args.metrics {
        return Some(m.clone());
    }
    let host = args.address.rsplit_once(':')?.0.to_string();
    let guess = format!("{host}:16369");
    let addr: SocketAddr = guess.parse().ok()?; // DNS 名不给探测，仅 IP
    std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(150)).is_ok().then_some(guess)
}

// ---------------------------------------------------------------------
// 交互模式
// ---------------------------------------------------------------------

fn interactive_mode(args: &Args, metrics_addr: Option<String>) -> Result<()> {
    let opts = build_options(args);

    // ratatui::init：raw mode + 备用屏 + panic hook 自动恢复终端
    let mut terminal = ratatui::init();
    execute!(io::stdout(), crossterm::event::EnableMouseCapture)
        .context("开启鼠标捕获失败")?;

    let (tx, mut rx) = tokio::sync::mpsc::channel::<Snapshot>(4);
    let interval = Arc::new(AtomicU64::new(args.interval.clamp(250, 10_000)));
    let rt = tokio::runtime::Runtime::new().context("tokio 运行时启动失败")?;
    {
        let poll_opts = opts.clone();
        let poll_metrics = metrics_addr.clone();
        let poll_interval = interval.clone();
        rt.spawn(async move {
            poll_loop(poll_opts, poll_metrics, tx, poll_interval).await;
        });
    }

    // 命令执行通道：UI 派发 → executor 独立连接执行 → 结果回流 UI
    let (cmd_tx, cmd_rx) = tokio::sync::mpsc::channel::<AdminCommand>(4);
    let (res_tx, mut res_rx) = tokio::sync::mpsc::channel::<(String, Result<String, String>)>(4);
    rt.spawn(admin_exec_loop(opts, cmd_rx, res_tx));

    let mut app = App::new(args.address.clone(), metrics_addr);
    app.cmd_tx = Some(cmd_tx);
    apply_start_tab(&mut app, args.tab);
    let res = run_ui(&mut terminal, &mut app, &mut rx, &mut res_rx, &interval);

    execute!(io::stdout(), crossterm::event::DisableMouseCapture).ok();
    ratatui::restore();
    res
}

/// 命令执行循环：每条命令开一条独立 admin 连接（与轮询连接分离——
/// 单连接请求严格配对，共享会互相插队）
async fn admin_exec_loop(
    opts: ConnectionOptions,
    mut rx: tokio::sync::mpsc::Receiver<AdminCommand>,
    tx: tokio::sync::mpsc::Sender<(String, Result<String, String>)>,
) {
    while let Some(c) = rx.recv().await {
        let desc = c.describe();
        let res = cmd::execute(&opts, &c).await;
        if tx.send((desc, res)).await.is_err() {
            break; // UI 已退出
        }
    }
}

fn run_ui(
    terminal: &mut ratatui::DefaultTerminal,
    app: &mut App,
    rx: &mut tokio::sync::mpsc::Receiver<Snapshot>,
    res_rx: &mut tokio::sync::mpsc::Receiver<(String, Result<String, String>)>,
    interval: &Arc<AtomicU64>,
) -> Result<()> {
    loop {
        // 消化新快照（非阻塞）
        while let Ok(snap) = rx.try_recv() {
            app.apply(snap);
        }
        // 消化命令结果（非阻塞 → toast + 事件）
        while let Ok((desc, res)) = res_rx.try_recv() {
            app.on_admin_result(&desc, &res);
        }
        app.check_toast_expire();
        // 间隔调整同步给轮询任务
        interval.store(app.interval_ms, Ordering::Relaxed);

        terminal.draw(|f| ui::render(f, app))?;

        if event::poll(Duration::from_millis(120))? {
            match event::read()? {
                Event::Key(k) if k.kind == KeyEventKind::Press => {
                    app.on_key(k.code, k.modifiers);
                }
                Event::Mouse(m) => {
                    let areas = app.areas; // Copy，避开双重借用
                    app.on_mouse(m.kind, m.column, m.row, &areas);
                }
                Event::Resize(_, _) => terminal.autoresize()?,
                _ => {}
            }
        }
        if app.quit {
            return Ok(());
        }
    }
}

// ---------------------------------------------------------------------
// --snapshot 无头模式：TestBackend 渲染一帧纯文本
// ---------------------------------------------------------------------

fn snapshot_mode(args: &Args, metrics_addr: Option<String>) -> Result<()> {
    let opts = build_options(args);
    let rt = tokio::runtime::Runtime::new()?;

    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let interval = Arc::new(AtomicU64::new(400));
    {
        let poll_opts = opts.clone();
        let poll_metrics = metrics_addr.clone();
        let poll_interval = interval.clone();
        rt.spawn(async move {
            poll_loop(poll_opts, poll_metrics, tx, poll_interval).await;
        });
    }

    let mut app = App::new(args.address.clone(), args.metrics.clone());
    apply_start_tab(&mut app, args.tab);
    // 等两拍（第一拍建基线，第二拍出速率；最多 4s）
    let deadline = Instant::now() + Duration::from_secs(4);
    let mut got = 0;
    while got < 2 && Instant::now() < deadline {
        let wait = deadline.saturating_duration_since(Instant::now());
        let frame = rt.block_on(async { tokio::time::timeout(wait, rx.recv()).await });
        match frame {
            Ok(Some(snap)) => {
                app.apply(snap);
                got += 1;
            }
            Ok(None) | Err(_) => break,
        }
    }

    // --exec：直接执行一条面板命令（独立连接，绕过确认弹窗），结果以
    // toast+事件呈现；执行后再收一拍让页面反映变化
    if let Some(cmdline) = &args.exec {
        match cmd::parse_command(cmdline.trim()) {
            Ok(c) => {
                let desc = c.describe();
                let res = rt.block_on(cmd::execute(&opts, &c));
                let wait = Duration::from_secs(2);
                let frame = rt.block_on(async { tokio::time::timeout(wait, rx.recv()).await });
                if let Ok(Some(snap)) = frame {
                    app.apply(snap);
                }
                app.on_admin_result(&desc, &res);
            }
            Err(e) => app.on_admin_result("解析命令", &Err(e)),
        }
    }

    // --palette：渲染命令面板布局
    if let Some(text) = &args.palette {
        app.cmd_input = text.clone();
        app.mode = app::Mode::Palette;
    }

    // --select：初始选中行（验证大列表窗口化——选中项必须滚入视野）
    if let Some(idx) = args.select {
        app.set_topic_selection(idx);
    }

    drop(rx);

    let backend = ratatui::backend::TestBackend::new(118, 40);
    let mut terminal = ratatui::Terminal::new(backend)?;
    terminal.draw(|f| ui::render(f, &mut app))?;

    // 导出 buffer 为纯文本（剥样式；每个 Cell 取 symbol）
    let width = 118usize;
    let mut out = String::new();
    let buf = terminal.backend().buffer();
    for chunk in buf.content.chunks(width) {
        let line: String = chunk.iter().map(|c| c.symbol().to_string()).collect();
        out.push_str(line.trim_end());
        out.push('\n');
    }
    io::stdout().write_all(out.as_bytes())?;
    io::stdout().flush()?;
    Ok(())
}
