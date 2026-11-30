//! 应用状态：页面/焦点/选择/过滤/toast/命令面板 + 快照差分（速率曲线、事件流）

use std::collections::HashMap;
use std::time::{Duration, Instant};

use crate::cmd::AdminCommand;
use crate::data::{Snapshot, MetricsSnapshot};

/// 页签
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tab {
    Overview,
    Topics,
    Groups,
    Events,
}

impl Tab {
    pub const ALL: [Tab; 4] = [Tab::Overview, Tab::Topics, Tab::Groups, Tab::Events];
    pub fn title(self) -> &'static str {
        match self {
            Tab::Overview => "Overview",
            Tab::Topics => "Topics",
            Tab::Groups => "Groups",
            Tab::Events => "Events",
        }
    }
    pub fn index(self) -> usize {
        Tab::ALL.iter().position(|t| *t == self).unwrap_or(0)
    }
}

/// 事件条目（Events 页与 toast）
#[derive(Debug, Clone)]
pub struct EventItem {
    pub at: Instant,
    pub text: String,
    pub kind: EventKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventKind {
    Info,
    Warn,
    Error,
    Ok,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToastKind {
    Ok,
    Error,
    Info,
}

/// 交互模式（命令面板 / 确认弹窗会盖在页签之上）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Normal,
    Palette,
    Confirm,
}

pub struct App {
    pub addr: String,
    /// metrics 端点（footer 展示——自动探测结果可核对）
    pub metrics_addr: Option<String>,
    /// 轮询间隔（毫秒，UI +/- 可调，经 AtomicU64 共享给轮询任务）
    pub interval_ms: u64,

    pub tab: Tab,
    pub quit: bool,
    pub show_help: bool,

    // 命令面板（M3）
    pub mode: Mode,
    pub cmd_input: String,
    /// 确认弹窗中待执行的命令
    pub pending: Option<AdminCommand>,
    /// 命令派发通道（interactive 模式接 executor 任务；snapshot --exec 直连）
    pub cmd_tx: Option<tokio::sync::mpsc::Sender<AdminCommand>>,

    // 当前快照 + 差分状态
    pub topics: Vec<TopicInfo>,
    pub groups: HashMap<String, Vec<GroupInfo>>,
    pub cluster_term: i64,
    pub metrics: Option<MetricsSnapshot>,
    pub admin_err: Option<String>,
    pub metrics_err: Option<String>,
    pub last_ok: Option<Instant>,
    #[allow(dead_code)]
    pub started: Instant,

    /// 吞吐速率曲线（60 点环形，msg/s）
    pub in_rates: Vec<u64>,
    pub out_rates: Vec<u64>,
    pub in_rate_now: f64,
    pub out_rate_now: f64,
    prev_msgs_in: Option<f64>,
    prev_msgs_out: Option<f64>,
    /// metrics 降级时的水位差分基线（与 prev_msgs_in 语义不同，独立字段防串）
    prev_latest_sum: Option<i64>,
    prev_at: Option<Instant>,

    /// 错误/事件差分
    pub events: Vec<EventItem>,
    prev_errors: HashMap<String, f64>,
    prev_failover: Option<f64>,
    prev_quota_produce: Option<f64>,
    prev_quota_fetch: Option<f64>,
    was_admin_err: bool,

    // 列表状态
    pub filter: String,
    pub filtering: bool,
    pub selected_topic: usize,
    pub selected_group: usize,
    /// topic 选择变化前的名字（切页/过滤后保持选择）
    selected_topic_name: Option<String>,
    /// 窗口化滚动状态（M4：大列表只渲染可视区，选中项自动滚入视野）
    pub topics_state: ratatui::widgets::ListState,
    pub groups_state: ratatui::widgets::TableState,

    pub toast: Option<(String, Instant, ToastKind)>,

    /// 渲染时回填的点击区域（页签栏位置，供鼠标判定）
    pub areas: AppAreas,
}

// 从协议层拿的只读结构直接透传（sdk 再导出）
use qrelay_sdk::{GroupInfo, TopicInfo};

pub const HISTORY: usize = 60;

impl App {
    pub fn new(addr: String, metrics_addr: Option<String>) -> Self {
        App {
            addr,
            metrics_addr,
            interval_ms: 1000,
            tab: Tab::Overview,
            quit: false,
            show_help: false,
            mode: Mode::Normal,
            cmd_input: String::new(),
            pending: None,
            cmd_tx: None,
            topics: Vec::new(),
            groups: HashMap::new(),
            cluster_term: 0,
            metrics: None,
            admin_err: Some("connecting…".into()),
            metrics_err: None,
            last_ok: None,
            started: Instant::now(),
            in_rates: Vec::new(),
            out_rates: Vec::new(),
            in_rate_now: 0.0,
            out_rate_now: 0.0,
            prev_msgs_in: None,
            prev_msgs_out: None,
            prev_latest_sum: None,
            prev_at: None,
            events: vec![EventItem {
                at: Instant::now(),
                text: "QRelay Ops 启动".into(),
                kind: EventKind::Info,
            }],
            prev_errors: HashMap::new(),
            prev_failover: None,
            prev_quota_produce: None,
            prev_quota_fetch: None,
            was_admin_err: true,
            filter: String::new(),
            filtering: false,
            selected_topic: 0,
            selected_group: 0,
            selected_topic_name: None,
            topics_state: ratatui::widgets::ListState::default(),
            groups_state: ratatui::widgets::TableState::default(),
            toast: None,
            areas: AppAreas::default(),
        }
    }

    /// 应用新快照：差分出速率与事件
    pub fn apply(&mut self, snap: Snapshot) {
        let now = snap.at.unwrap_or_else(Instant::now);

        // --- 管理面健康翻转 → 事件 ---
        match (&snap.admin_err, self.was_admin_err) {
            (Some(e), false) => self.push_event(format!("admin 通道断开: {e}"), EventKind::Error),
            (None, true) => self.push_event("admin 通道已连接".into(), EventKind::Ok),
            _ => {}
        }
        self.was_admin_err = snap.admin_err.is_some();
        self.admin_err = snap.admin_err.clone();
        self.metrics_err = snap.metrics_err.clone();
        if snap.admin_err.is_none() {
            self.last_ok = Some(now);
        }

        // --- topics/groups/term ---
        let prev_selected: Option<String> = self
            .filtered_topics()
            .get(self.selected_topic)
            .map(|t| t.name.clone());
        self.topics = snap.topics;
        self.groups = snap.groups;
        self.cluster_term = snap.cluster_term;
        // 尽量保持选中（新快照后按名字找回）
        let keep = self.selected_topic_name.clone().or(prev_selected);
        if let Some(name) = keep {
            if let Some(idx) = self.filtered_topics().iter().position(|t| t.name == name) {
                self.selected_topic = idx;
            }
        }
        self.selected_topic = self
            .selected_topic
            .min(self.filtered_topics().len().saturating_sub(1));
        self.selected_topic_name = self
            .filtered_topics()
            .get(self.selected_topic)
            .map(|t| t.name.clone());

        // --- metrics 差分：速率曲线 ---
        if let Some(m) = &snap.metrics {
            let dt = self
                .prev_at
                .map(|p| now.duration_since(p).as_secs_f64())
                .unwrap_or(0.0);
            let have_baseline = self.prev_msgs_in.is_some() && self.prev_msgs_out.is_some();
            if have_baseline && dt > 0.05 {
                let (pin, pout) = (self.prev_msgs_in.unwrap(), self.prev_msgs_out.unwrap());
                let din = ((m.msgs_in_total - pin).max(0.0) / dt) as u64;
                let dout = ((m.msgs_out_total - pout).max(0.0) / dt) as u64;
                self.in_rate_now = din as f64;
                self.out_rate_now = dout as f64;
                self.in_rates.push(din);
                self.out_rates.push(dout);
                let overflow = self.in_rates.len() as isize - HISTORY as isize;
                if overflow > 0 {
                    self.in_rates.drain(0..overflow as usize);
                    self.out_rates.drain(0..overflow as usize);
                }
                self.prev_msgs_in = Some(m.msgs_in_total);
                self.prev_msgs_out = Some(m.msgs_out_total);
                self.prev_at = Some(now);

                // 错误差分 → 事件
                for (k, v) in &m.errors {
                    let prev = self.prev_errors.get(k).copied().unwrap_or(0.0);
                    let delta = v - prev;
                    if delta > 0.5 && prev > 0.0
                        || (prev == 0.0 && *v > 0.5 && !self.prev_errors.contains_key(k))
                    {
                        self.push_event(format!("错误 {k} +{}", delta as i64), EventKind::Error);
                    }
                }
                self.prev_errors = m.errors.clone();

                // failover / 配额事件
                let fo = m.failover_events_total;
                if let Some(p) = self.prev_failover {
                    if fo - p > 0.5 {
                        self.push_event(format!("failover 事件（累计 {fo}）"), EventKind::Warn);
                    }
                }
                self.prev_failover = Some(fo);

                let qp = m.quota_rejected_produce_total;
                if let Some(p) = self.prev_quota_produce {
                    if qp - p > 0.5 {
                        self.push_event("配额拒绝 produce（1017）".into(), EventKind::Warn);
                    }
                }
                self.prev_quota_produce = Some(qp);

                let qf = m.quota_rejected_fetch_total;
                if let Some(p) = self.prev_quota_fetch {
                    if qf - p > 0.5 {
                        self.push_event("配额拒绝 fetch（1017）".into(), EventKind::Warn);
                    }
                }
                self.prev_quota_fetch = Some(qf);
            } else if !have_baseline {
                // 首拍只建基线（不产速率）
                self.prev_msgs_in = Some(m.msgs_in_total);
                self.prev_msgs_out = Some(m.msgs_out_total);
                self.prev_latest_sum = None; // 切换通道时清降级基线
                self.prev_at = Some(now);
                self.prev_errors = m.errors.clone();
                self.prev_failover = Some(m.failover_events_total);
                self.prev_quota_produce = Some(m.quota_rejected_produce_total);
                self.prev_quota_fetch = Some(m.quota_rejected_fetch_total);
            }
            self.metrics = Some(m.clone());
        } else {
            // metrics 通道不可用：topic 水位差分兜底算 in 速率
            // （只覆盖生产方向；out 显示为不可用）
            self.metrics = None;
            let total_latest: i64 = self
                .topics
                .iter()
                .map(|t| t.latest_offsets.iter().map(|o| (*o).max(0)).sum::<i64>())
                .sum();
            let dt = self
                .prev_at
                .map(|p| now.duration_since(p).as_secs_f64())
                .unwrap_or(0.0);
            if let Some(prev) = self.prev_latest_sum {
                if dt > 0.05 {
                    let din = ((total_latest - prev).max(0) as f64 / dt) as u64;
                    self.in_rate_now = din as f64;
                    self.out_rate_now = f64::NAN;
                    self.in_rates.push(din);
                    self.out_rates.push(0);
                    let overflow = self.in_rates.len() as isize - HISTORY as isize;
                    if overflow > 0 {
                        self.in_rates.drain(0..overflow as usize);
                        self.out_rates.drain(0..overflow as usize);
                    }
                    self.prev_latest_sum = Some(total_latest);
                    self.prev_at = Some(now);
                }
            } else {
                self.prev_latest_sum = Some(total_latest);
                self.prev_at = Some(now);
            }
        }
    }

    pub fn push_event(&mut self, text: String, kind: EventKind) {
        self.events.push(EventItem { at: Instant::now(), text, kind });
        let overflow = self.events.len() as isize - 500;
        if overflow > 0 {
            self.events.drain(0..overflow as usize);
        }
    }

    pub fn toast(&mut self, text: String, kind: ToastKind) {
        self.toast = Some((text, Instant::now(), kind));
    }

    pub fn filtered_topics(&self) -> Vec<&TopicInfo> {
        let f = self.filter.to_lowercase();
        self.topics
            .iter()
            .filter(|t| f.is_empty() || t.name.to_lowercase().contains(&f))
            .collect()
    }

    /// 选中 topic 的分区级生产速率（M2 候选展示，暂不实现）

    /// 组 lag：latest - committed（无记录分区不计）
    pub fn group_lag(&self, topic: &str, group: &GroupInfo) -> i64 {
        let Some(t) = self.topics.iter().find(|t| t.name == topic) else {
            return 0;
        };
        group
            .offsets
            .iter()
            .map(|po| {
                t.latest_offsets
                    .get(po.partition as usize)
                    .map(|latest| (latest - po.offset).max(0))
                    .unwrap_or(0)
            })
            .sum()
    }

    /// 全部 (topic, group, lag) 扁平列表（Groups 页）
    pub fn group_rows(&self) -> Vec<(String, String, i64, usize)> {
        let mut rows = Vec::new();
        let mut names: Vec<&String> = self.groups.keys().collect();
        names.sort();
        for t in names {
            for g in &self.groups[t] {
                rows.push((t.clone(), g.name.clone(), self.group_lag(t, g), g.offsets.len()));
            }
        }
        rows
    }

    // --- 输入处理 ---

    pub fn on_key(&mut self, code: crossterm::event::KeyCode, mods: crossterm::event::KeyModifiers) {
        use crossterm::event::{KeyCode, KeyModifiers};

        if mods.contains(KeyModifiers::CONTROL) && code == KeyCode::Char('c') {
            self.quit = true;
            return;
        }
        if self.show_help {
            // 任意键关帮助
            self.show_help = false;
            return;
        }
        if self.mode == Mode::Palette {
            self.on_palette_key(code);
            return;
        }
        if self.mode == Mode::Confirm {
            self.on_confirm_key(code);
            return;
        }
        if self.filtering {
            match code {
                KeyCode::Esc => {
                    self.filtering = false;
                    self.filter.clear();
                }
                KeyCode::Enter => self.filtering = false,
                KeyCode::Backspace => {
                    self.filter.pop();
                }
                KeyCode::Char(c) => self.filter.push(c),
                _ => {}
            }
            self.selected_topic = 0;
            return;
        }

        match code {
            KeyCode::Char('q') => self.quit = true,
            KeyCode::Char('?') => self.show_help = true,
            KeyCode::Tab => self.cycle_tab(1),
            KeyCode::BackTab => self.cycle_tab(-1),
            KeyCode::Char(c @ '1'..='4') => {
                self.tab = Tab::ALL[(c as u8 - b'1') as usize];
            }
            KeyCode::Char('/') => {
                if self.tab == Tab::Topics {
                    self.filtering = true;
                }
            }
            KeyCode::Char(':') => {
                self.filtering = false;
                self.mode = Mode::Palette;
            }
            KeyCode::Char('+') | KeyCode::Char('=') => self.adjust_interval(-250),
            KeyCode::Char('-') => self.adjust_interval(250),
            KeyCode::Down | KeyCode::Char('j') => self.move_selection(1),
            KeyCode::Up | KeyCode::Char('k') => self.move_selection(-1),
            KeyCode::PageDown => self.page_selection(1),
            KeyCode::PageUp => self.page_selection(-1),
            KeyCode::Char('g') => self.jump_selection(0),
            KeyCode::Char('G') => self.jump_selection(usize::MAX),
            _ => {}
        }
    }

    fn on_palette_key(&mut self, code: crossterm::event::KeyCode) {
        use crossterm::event::KeyCode;
        match code {
            KeyCode::Esc => {
                self.mode = Mode::Normal;
                self.cmd_input.clear();
            }
            KeyCode::Enter => match crate::cmd::parse_command(self.cmd_input.trim()) {
                Ok(cmd) => {
                    if cmd.needs_confirm() {
                        self.pending = Some(cmd);
                        self.mode = Mode::Confirm;
                    } else {
                        self.dispatch_command(cmd);
                    }
                }
                Err(e) => self.toast(format!("✗ {e}"), ToastKind::Error),
            },
            KeyCode::Backspace => {
                self.cmd_input.pop();
            }
            KeyCode::Char(c) => self.cmd_input.push(c),
            _ => {}
        }
    }

    fn on_confirm_key(&mut self, code: crossterm::event::KeyCode) {
        use crossterm::event::KeyCode;
        match code {
            KeyCode::Char('y') | KeyCode::Char('Y') => {
                if let Some(cmd) = self.pending.take() {
                    self.dispatch_command(cmd);
                } else {
                    self.mode = Mode::Normal;
                }
            }
            KeyCode::Esc | KeyCode::Char('n') | KeyCode::Char('N') => {
                self.pending = None;
                self.mode = Mode::Normal;
                self.toast("已取消".into(), ToastKind::Info);
            }
            _ => {}
        }
    }

    /// 派发命令到 executor 任务（独立连接执行；结果经 on_admin_result 回来）
    fn dispatch_command(&mut self, cmd: AdminCommand) {
        self.mode = Mode::Normal;
        self.cmd_input.clear();
        let Some(tx) = self.cmd_tx.clone() else {
            self.toast("命令通道未就绪（snapshot 模式用 --exec）".into(), ToastKind::Error);
            return;
        };
        match tx.try_send(cmd.clone()) {
            Ok(()) => {
                self.push_event(format!("已提交：{}", cmd.describe()), EventKind::Info);
                self.toast(format!("执行中：{}", cmd.describe()), ToastKind::Info);
            }
            Err(_) => self.toast("命令队列忙，稍后再试".into(), ToastKind::Error),
        }
    }

    /// executor 结果回流 → 事件 + toast
    pub fn on_admin_result(&mut self, desc: &str, res: &Result<String, String>) {
        match res {
            Ok(msg) => {
                self.push_event(format!("✓ {desc} — {msg}"), EventKind::Ok);
                self.toast(format!("✓ {msg}"), ToastKind::Ok);
            }
            Err(msg) => {
                self.push_event(format!("✗ {desc} — {msg}"), EventKind::Error);
                self.toast(format!("✗ {msg}"), ToastKind::Error);
            }
        }
    }

    pub fn on_mouse(&mut self, kind: crossterm::event::MouseEventKind, col: u16, row: u16, area: &AppAreas) {
        use crossterm::event::MouseEventKind;
        match kind {
            // 滚轮一格走 3 行（大列表里 ±1 太慢）
            MouseEventKind::ScrollDown => self.move_selection(3),
            MouseEventKind::ScrollUp => self.move_selection(-3),
            MouseEventKind::Down(crossterm::event::MouseButton::Left) => {
                // 点页签标题行（宽度 = 标题 + 左右 padding 各 1 + 分隔符 3）
                let titles = Tab::ALL;
                let mut x = area.tabs_x;
                for t in titles {
                    let w = t.title().len() as u16 + 5;
                    if col >= x && col < x + w && row == area.tabs_row {
                        self.tab = t;
                        return;
                    }
                    x += w;
                }
            }
            _ => {}
        }
    }

    fn cycle_tab(&mut self, dir: i32) {
        let n = Tab::ALL.len() as i32;
        let cur = self.tab.index() as i32;
        self.tab = Tab::ALL[((cur + dir).rem_euclid(n)) as usize];
    }

    fn adjust_interval(&mut self, delta: i64) {
        let v = self.interval_ms as i64 + delta;
        self.interval_ms = v.clamp(250, 10000) as u64;
        self.toast(format!("刷新间隔 {} ms", self.interval_ms), ToastKind::Info);
    }

    fn move_selection(&mut self, dir: i32) {
        let len = match self.tab {
            Tab::Topics => self.filtered_topics().len(),
            Tab::Groups => self.group_rows().len(),
            _ => 0,
        };
        if len == 0 {
            return;
        }
        let idx = match self.tab {
            Tab::Topics => &mut self.selected_topic,
            Tab::Groups => &mut self.selected_group,
            _ => return,
        };
        *idx = (*idx as i32 + dir).clamp(0, len as i32 - 1) as usize;
        if self.tab == Tab::Topics {
            self.selected_topic_name = self
                .filtered_topics()
                .get(self.selected_topic)
                .map(|t| t.name.clone());
        }
    }

    fn jump_selection(&mut self, to: usize) {
        let len = match self.tab {
            Tab::Topics => self.filtered_topics().len(),
            Tab::Groups => self.group_rows().len(),
            _ => return,
        };
        if len == 0 {
            return;
        }
        let idx = match self.tab {
            Tab::Topics => &mut self.selected_topic,
            Tab::Groups => &mut self.selected_group,
            _ => return,
        };
        *idx = to.min(len - 1);
        if self.tab == Tab::Topics {
            self.selected_topic_name = self
                .filtered_topics()
                .get(self.selected_topic)
                .map(|t| t.name.clone());
        }
    }

    /// 翻页（PageUp/PageDown，一页 10 行）
    fn page_selection(&mut self, dir: i32) {
        self.move_selection(dir * 10);
    }

    /// 直接设置 topic 选中行（clamp + 记名保持；--select 用）
    pub fn set_topic_selection(&mut self, idx: usize) {
        let len = self.filtered_topics().len();
        if len == 0 {
            return;
        }
        self.selected_topic = idx.min(len - 1);
        self.selected_topic_name = self
            .filtered_topics()
            .get(self.selected_topic)
            .map(|t| t.name.clone());
    }

    pub fn check_toast_expire(&mut self) {
        if let Some((_, at, _)) = &self.toast {
            if at.elapsed() > Duration::from_millis(2500) {
                self.toast = None;
            }
        }
    }
}

/// 页签栏的点击区域信息（render 时回填）
#[derive(Debug, Default, Clone, Copy)]
pub struct AppAreas {
    pub tabs_x: u16,
    pub tabs_row: u16,
}
