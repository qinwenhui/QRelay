//! 渲染层：主题 + 总布局（头部状态栏/页签/主体/底栏）+ 四个页签 + 弹窗
//!
//! 美化约定（M3/M4）：全部块用圆角边框（`soft()`）；头部状态/角色用
//! 反色 pill（bg 色 + 黑字）；页签高亮 = WARN 底 pill；图标一律用常见
//! Unicode 块字符（▲▼◉⬡⧉▸●），Windows Terminal / tmux UTF-8 均安全。

use std::time::{Duration, Instant};

use ratatui::layout::{Alignment, Constraint, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::symbols::border;
use ratatui::text::{Line, Span};
use ratatui::widgets::{
    Block, Cell, Clear, Gauge, List, ListItem, Paragraph, Row, Sparkline, Table, Tabs,
    Wrap,
};
use ratatui::Frame;

use crate::app::{App, EventKind, Mode, Tab, ToastKind};

/// 语义色集中定义（改主题只动这里）
pub mod theme {
    use ratatui::style::Color;
    pub const PRIMARY: Color = Color::LightGreen; // 主节点/健康
    pub const STANDBY: Color = Color::LightBlue; // 备节点
    pub const FENCED: Color = Color::LightRed; // 围栏/错误
    pub const WARN: Color = Color::LightYellow; // 滞后/告警/选中
    pub const INFO: Color = Color::Cyan; // 交互提示
    pub const DIM: Color = Color::DarkGray; // 次要文本
    pub const TEXT: Color = Color::Gray; // 正文
    pub const BRIGHT: Color = Color::White; // 强调
    /// pill 底色上的前景（亮底配深字）
    pub const ON_PILL: Color = Color::Black;
}

/// 圆角 + 暗色描边的基础块（页面统一质感）
fn soft<'a>() -> Block<'a> {
    Block::bordered()
        .border_set(border::ROUNDED)
        .border_style(Style::new().fg(theme::DIM))
}

/// 反色 pill（如 ` ● ONLINE `）
fn pill(text: &str, color: Color) -> Span<'static> {
    Span::styled(
        text.to_string(),
        Style::new().fg(theme::ON_PILL).bg(color).add_modifier(Modifier::BOLD),
    )
}

/// footer 按键提示 `[k] 描述`
fn key_hint(key: &str, desc: &str) -> Vec<Span<'static>> {
    vec![
        Span::styled("[", Style::new().fg(theme::DIM)),
        Span::styled(key.to_string(), Style::new().fg(theme::WARN).add_modifier(Modifier::BOLD)),
        Span::styled("]", Style::new().fg(theme::DIM)),
        Span::styled(format!(" {desc}  "), Style::new().fg(theme::DIM)),
    ]
}

pub fn render(f: &mut Frame, app: &mut App) {
    let whole = f.area();

    let [header, tabs, body, footer] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Length(1),
        Constraint::Min(3),
        Constraint::Length(1),
    ])
    .areas(whole);

    render_header(f, header, app);
    render_tabs(f, tabs, app);
    match app.tab {
        Tab::Overview => render_overview(f, body, app),
        Tab::Topics => render_topics(f, body, app),
        Tab::Groups => render_groups(f, body, app),
        Tab::Events => render_events(f, body, app),
    }
    render_footer(f, footer, app);

    if app.mode == Mode::Palette {
        render_palette(f, whole, app);
    }
    if app.mode == Mode::Confirm {
        if let Some(cmd) = app.pending.clone() {
            render_confirm(f, whole, &cmd);
        }
    }
    if app.show_help {
        render_help(f, whole);
    }
    if let Some((text, _, kind)) = app.toast.clone() {
        render_toast(f, whole, &text, kind);
    }
}

// ---------------------------------------------------------------------
// 头部状态栏
// ---------------------------------------------------------------------

fn render_header(f: &mut Frame, area: Rect, app: &App) {
    let mut spans = vec![
        Span::styled(" ◆ ", Style::new().fg(theme::WARN).add_modifier(Modifier::BOLD)),
        Span::styled("QRelay Ops", Style::new().fg(theme::BRIGHT).add_modifier(Modifier::BOLD)),
        Span::styled(format!("  {} ", app.addr), Style::new().fg(theme::INFO)),
    ];

    // 在线状态（反色 pill）
    match &app.admin_err {
        Some(e) => {
            spans.push(pill(" ● OFFLINE ", theme::FENCED));
            spans.push(Span::styled(format!(" {e}"), Style::new().fg(theme::FENCED)));
        }
        None => spans.push(pill(" ● ONLINE ", theme::PRIMARY)),
    }

    // 集群角色 + term（角色也是 pill）
    let role = app.metrics.as_ref().and_then(|m| m.cluster_role.clone());
    match role.as_deref() {
        Some("primary") => {
            spans.push(Span::raw("  "));
            spans.push(pill(" PRIMARY ", theme::PRIMARY));
        }
        Some("standby") => {
            spans.push(Span::raw("  "));
            spans.push(pill(" STANDBY ", theme::STANDBY));
        }
        Some("fenced") => {
            spans.push(Span::raw("  "));
            spans.push(pill(" FENCED ", theme::FENCED));
        }
        _ => {}
    }
    let term = if app.cluster_term > 0 {
        app.cluster_term
    } else {
        app.metrics.as_ref().map(|m| m.cluster_term as i64).unwrap_or(0)
    };
    if term > 0 {
        spans.push(Span::styled(format!("  term {term}"), Style::new().fg(theme::DIM)));
    }

    // 连接数 + 吞吐
    if let Some(m) = &app.metrics {
        spans.push(Span::styled(
            format!("  conns {}", m.active_connections as i64),
            Style::new().fg(theme::TEXT),
        ));
    }
    spans.push(Span::styled(
        format!("  ↑{}/s", rate(app.in_rate_now)),
        Style::new().fg(theme::PRIMARY).add_modifier(Modifier::BOLD),
    ));
    if !app.out_rate_now.is_nan() {
        spans.push(Span::styled(
            format!(" ↓{}/s", rate(app.out_rate_now)),
            Style::new().fg(theme::STANDBY).add_modifier(Modifier::BOLD),
        ));
    }

    // metrics 通道降级提示
    if app.metrics.is_none() {
        spans.push(Span::styled("  (metrics 未启用，吞吐为水位差分)", Style::new().fg(theme::DIM)));
    }

    f.render_widget(Paragraph::new(Line::from(spans)), area);
}

fn render_tabs(f: &mut Frame, area: Rect, app: &mut App) {
    // 记录页签起始位置供鼠标点击判定（padding 也算点击区）
    app.areas.tabs_x = area.x;
    app.areas.tabs_row = area.y;

    let tabs = Tabs::new(Tab::ALL.iter().map(|t| t.title().to_string()).collect::<Vec<_>>())
        .select(app.tab.index())
        .padding(" ", " ")
        .highlight_style(
            Style::new()
                .fg(theme::ON_PILL)
                .bg(theme::WARN)
                .add_modifier(Modifier::BOLD),
        )
        .style(Style::new().fg(theme::TEXT))
        .divider(Span::styled(" │ ", Style::new().fg(theme::DIM)));
    f.render_widget(tabs, area);
}

// ---------------------------------------------------------------------
// Overview
// ---------------------------------------------------------------------

fn render_overview(f: &mut Frame, area: Rect, app: &App) {
    let [charts, stats, events] = Layout::vertical([
        Constraint::Length(8),
        Constraint::Length(6),
        Constraint::Min(3),
    ])
    .areas(area);

    // -- 吞吐双曲线 --
    let [in_chart, out_chart] =
        Layout::horizontal([Constraint::Percentage(50), Constraint::Percentage(50)]).areas(charts);
    f.render_widget(
        Sparkline::default()
            .data(&app.in_rates)
            .style(Style::new().fg(theme::PRIMARY))
            .block(
                soft()
                    .title(format!(" ▲ msg/s in   now {} ", rate(app.in_rate_now))),
            ),
        in_chart,
    );
    let out_title = if app.out_rate_now.is_nan() {
        " ▼ msg/s out   (metrics 未启用) ".to_string()
    } else {
        format!(" ▼ msg/s out   now {} ", rate(app.out_rate_now))
    };
    f.render_widget(
        Sparkline::default()
            .data(&app.out_rates)
            .style(Style::new().fg(theme::STANDBY))
            .block(soft().title(out_title)),
        out_chart,
    );

    // -- 磁盘/计数/复制 --
    let [disk_area, info_area] =
        Layout::horizontal([Constraint::Percentage(34), Constraint::Percentage(66)]).areas(stats);

    let m = app.metrics.as_ref();
    let used = m.map(|m| m.disk_used_percent).unwrap_or(f64::NAN);
    let ratio = if used.is_finite() { (used / 100.0).clamp(0.0, 1.0) } else { 0.0 };
    let disk_color = if used >= 90.0 {
        theme::FENCED
    } else if used >= 75.0 {
        theme::WARN
    } else {
        theme::PRIMARY
    };
    f.render_widget(
        Gauge::default()
            .ratio(ratio)
            .label(format!(
                "disk {}  {} free",
                if used.is_finite() { format!("{used:.1}%") } else { "n/a".into() },
                m.map(|m| human_bytes(m.disk_free_bytes)).unwrap_or_else(|| "-".into())
            ))
            .gauge_style(Style::new().fg(disk_color))
            .use_unicode(true)
            .block(soft().title(" ◉ 磁盘水位 ")),
        disk_area,
    );

    let mut info = vec![Line::from(vec![
        Span::styled("topics ", Style::new().fg(theme::DIM)),
        Span::styled(app.topics.len().to_string(), Style::new().fg(theme::BRIGHT)),
        Span::styled("   groups ", Style::new().fg(theme::DIM)),
        Span::styled(app.group_rows().len().to_string(), Style::new().fg(theme::BRIGHT)),
        Span::styled("   uptime ", Style::new().fg(theme::DIM)),
        Span::styled(
            m.map(|m| dur(m.uptime_seconds)).unwrap_or_else(|| "-".into()),
            Style::new().fg(theme::BRIGHT),
        ),
    ])];

    if let Some(m) = m {
        let total_errors: f64 = m.errors.values().sum();
        info.push(Line::from(vec![
            Span::styled("累计错误 ", Style::new().fg(theme::DIM)),
            Span::styled(
                format!("{}", total_errors as i64),
                Style::new().fg(if total_errors > 0.0 { theme::WARN } else { theme::DIM }),
            ),
            Span::styled("   failover ", Style::new().fg(theme::DIM)),
            Span::styled(
                format!("{}", m.failover_events_total as i64),
                Style::new().fg(if m.failover_events_total > 0.0 { theme::WARN } else { theme::DIM }),
            ),
            Span::styled("   配额拒绝 ", Style::new().fg(theme::DIM)),
            Span::styled(
                format!("P{}/F{}", m.quota_rejected_produce_total as i64, m.quota_rejected_fetch_total as i64),
                Style::new().fg(theme::DIM),
            ),
            Span::styled("   连接接受 ", Style::new().fg(theme::DIM)),
            Span::styled(format!("{}", m.accepted_total as i64), Style::new().fg(theme::DIM)),
        ]));
        // standby 复制面板
        if let Some(conn) = m.replication_connected {
            let lag = m.replication_lag_messages.unwrap_or(0.0);
            info.push(Line::from(vec![
                Span::styled("复制链路 ", Style::new().fg(theme::DIM)),
                if conn >= 1.0 {
                    Span::styled("已连接", Style::new().fg(theme::PRIMARY))
                } else {
                    Span::styled("断开", Style::new().fg(theme::FENCED))
                },
                Span::styled(
                    format!("   lag {} msg", human_count(lag)),
                    Style::new().fg(if lag > 100_000.0 { theme::FENCED } else { theme::TEXT }),
                ),
            ]));
        }
    } else {
        info.push(Line::from(Span::styled(
            "metrics 未启用——完整体验请在服务端配置 metrics.bind_address",
            Style::new().fg(theme::DIM),
        )));
    }
    f.render_widget(
        Paragraph::new(info).block(soft().title(" ⬡ 节点 ")),
        info_area,
    );

    // -- 事件流（尾部）--
    render_events_block(f, events, app, " 事件流 ");
}

// ---------------------------------------------------------------------
// Topics
// ---------------------------------------------------------------------

fn render_topics(f: &mut Frame, area: Rect, app: &mut App) {
    let [list_area, detail_area] =
        Layout::horizontal([Constraint::Length(36), Constraint::Min(10)]).areas(area);

    let (title, items, list_len) = {
        let topics = app.filtered_topics();
        let title = if app.filtering || !app.filter.is_empty() {
            format!(" Topics（过滤: {}） ", app.filter)
        } else {
            " Topics（/ 过滤） ".to_string()
        };

        let items: Vec<ListItem> = topics
            .iter()
            .enumerate()
            .map(|(i, t)| {
                let selected = i == app.selected_topic;
                let mut line = vec![Span::styled(
                    if selected { "▸ " } else { "  " },
                    Style::new().fg(theme::WARN),
                )];
                line.push(Span::styled(
                    t.name.clone(),
                    Style::new().fg(if selected { theme::BRIGHT } else { theme::TEXT }),
                ));
                if t.compact {
                    line.push(Span::styled(" ⧉", Style::new().fg(theme::INFO)));
                }
                line.push(Span::styled(
                    format!("  {}p", t.partitions),
                    Style::new().fg(theme::DIM),
                ));
                let style = if selected {
                    Style::new().bg(ratatui::style::Color::DarkGray).add_modifier(Modifier::BOLD)
                } else {
                    Style::new()
                };
                ListItem::new(Line::from(line)).style(style)
            })
            .collect();
        (title, items, topics.len())
    }; // 不可变借用到此结束，才能写滚动 state

    // 窗口化：只渲染可视区、选中项自动滚入视野（上下文各留 2 行）
    app.topics_state.select(if list_len == 0 {
        None
    } else {
        Some(app.selected_topic.min(list_len - 1))
    });
    f.render_stateful_widget(
        List::new(items).scroll_padding(2).block(soft().title(title)),
        list_area,
        &mut app.topics_state,
    );

    // 右侧明细（新起不可变借用）
    let Some(topic) = app.filtered_topics().into_iter().nth(app.selected_topic) else {
        f.render_widget(
            Paragraph::new("（无 topic）").block(soft()),
            detail_area,
        );
        return;
    };

    let [part_area, group_area] =
        Layout::vertical([Constraint::Percentage(55), Constraint::Percentage(45)]).areas(detail_area);

    // 分区表（空分区 latest=-1 → 显示 "—"）
    let rows: Vec<Row> = topic
        .latest_offsets
        .iter()
        .enumerate()
        .map(|(p, latest)| {
            let latest_disp = if *latest < 0 {
                "—（空）".to_string()
            } else {
                human_count(*latest as f64)
            };
            Row::new(vec![
                Cell::from(format!("#{p}")),
                Cell::from(latest_disp).style(Style::new().fg(theme::TEXT)),
            ])
        })
        .collect();
    let total_latest: i64 = topic.latest_offsets.iter().map(|o| (*o).max(0)).sum();
    f.render_widget(
        Table::new(
            rows,
            [Constraint::Length(6), Constraint::Length(16)],
        )
        .header(
            Row::new(vec![Cell::from("分区"), Cell::from("latest offset")])
                .style(Style::new().fg(theme::DIM).add_modifier(Modifier::BOLD)),
        )
        .block(
            soft().title(format!(
                " {} · {} partitions · compact {} · 总水位 {} ",
                topic.name,
                topic.partitions,
                if topic.compact { "✓" } else { "✗" },
                human_count(total_latest as f64)
            )),
        ),
        part_area,
    );

    // 该 topic 的组
    let groups = app.groups.get(&topic.name).cloned().unwrap_or_default();
    let grows: Vec<Row> = groups
        .iter()
        .map(|g| {
            let lag = app.group_lag(&topic.name, g);
            let (heat, color) = lag_heat(lag);
            Row::new(vec![
                Cell::from(g.name.clone()),
                Cell::from(format!("{}", g.offsets.len())),
                Cell::from(heat).style(Style::new().fg(color)),
            ])
        })
        .collect();
    f.render_widget(
        Table::new(
            grows,
            [Constraint::Min(16), Constraint::Length(10), Constraint::Length(14)],
        )
        .header(
            Row::new(vec![Cell::from("消费组"), Cell::from("已提交分区"), Cell::from("lag")])
                .style(Style::new().fg(theme::DIM).add_modifier(Modifier::BOLD)),
        )
        .block(
            soft().title(format!(" {} 的消费组（{}） ", topic.name, groups.len())),
        ),
        group_area,
    );
}

// ---------------------------------------------------------------------
// Groups
// ---------------------------------------------------------------------

fn render_groups(f: &mut Frame, area: Rect, app: &mut App) {
    let mut rows_data = app.group_rows();
    // lag 降序（问题组置顶）
    rows_data.sort_by(|a, b| b.2.cmp(&a.2).then(a.0.cmp(&b.0)));

    let rows: Vec<Row> = rows_data
        .iter()
        .enumerate()
        .map(|(i, (topic, group, lag, nparts))| {
            let selected = i == app.selected_group;
            let (heat, color) = lag_heat(*lag);
            let style = if selected {
                Style::new().bg(ratatui::style::Color::DarkGray)
            } else {
                Style::new()
            };
            Row::new(vec![
                Cell::from(topic.clone()),
                Cell::from(group.clone()),
                Cell::from(format!("{nparts}")),
                Cell::from(heat).style(Style::new().fg(color)),
            ])
            .style(style)
        })
        .collect();

    // 窗口化（同 Topics 列表）
    app.groups_state.select(if rows_data.is_empty() {
        None
    } else {
        Some(app.selected_group.min(rows_data.len() - 1))
    });
    f.render_stateful_widget(
        Table::new(
            rows,
            [
                Constraint::Percentage(34),
                Constraint::Percentage(34),
                Constraint::Length(10),
                Constraint::Length(16),
            ],
        )
        .header(
            Row::new(vec![Cell::from("TOPIC"), Cell::from("GROUP"), Cell::from("已提交分区"), Cell::from("LAG")])
                .style(Style::new().fg(theme::DIM).add_modifier(Modifier::BOLD)),
        )
        .block(soft().title(" ⧉ 消费组（lag 降序） ")),
        area,
        &mut app.groups_state,
    );
}

// ---------------------------------------------------------------------
// Events
// ---------------------------------------------------------------------

fn render_events(f: &mut Frame, area: Rect, app: &App) {
    render_events_block(f, area, app, " 事件流（错误差分 / failover / 配额 / 通道） ");
}

fn render_events_block(f: &mut Frame, area: Rect, app: &App, title: &str) {
    let inner_h = area.height.saturating_sub(2) as usize;
    let start = app.events.len().saturating_sub(inner_h);
    let items: Vec<ListItem> = app.events[start..]
        .iter()
        .map(|e| {
            let color = match e.kind {
                EventKind::Error => theme::FENCED,
                EventKind::Warn => theme::WARN,
                EventKind::Ok => theme::PRIMARY,
                EventKind::Info => theme::DIM,
            };
            // 彩点带语义色、正文保持可读灰（色盲友好：色只做点缀不做载体）
            ListItem::new(Line::from(vec![
                Span::styled(format!("{:>6} ", ago(e.at)), Style::new().fg(theme::DIM)),
                Span::styled("● ", Style::new().fg(color)),
                Span::styled(e.text.clone(), Style::new().fg(theme::TEXT)),
            ]))
        })
        .collect();
    f.render_widget(
        List::new(items).block(soft().title(title.to_string())),
        area,
    );
}

// ---------------------------------------------------------------------
// footer / toast / help
// ---------------------------------------------------------------------

fn render_footer(f: &mut Frame, area: Rect, app: &App) {
    let mut spans: Vec<Span> = vec![Span::raw(" ")];
    for (k, d) in [
        ("1-4", "页签"),
        ("j/k", "移动"),
        ("/", "过滤"),
        (":", "命令"),
        ("+/-", "刷新"),
        ("?", "帮助"),
        ("q", "退出"),
    ] {
        spans.extend(key_hint(k, d));
    }
    let right = format!(
        "{} · 刷新 {}ms · 数据 {} ",
        app.metrics_addr.as_deref().unwrap_or("metrics 未启用"),
        app.interval_ms,
        app.last_ok.map(ago).unwrap_or_else(|| "-".into())
    );
    let used = area.width.saturating_sub(right.chars().count() as u16 + 1);
    let mut text = Line::from(spans);
    text.spans.push(Span::raw(" ".repeat(used as usize)));
    text.spans.push(Span::styled(right, Style::new().fg(theme::DIM)));
    f.render_widget(Paragraph::new(text).wrap(Wrap { trim: false }), area);
}

fn render_toast(f: &mut Frame, whole: Rect, text: &str, kind: ToastKind) {
    let icon = match kind {
        ToastKind::Ok => "✓",
        ToastKind::Error => "✗",
        ToastKind::Info => "ℹ",
    };
    let shown = format!("{icon} {text}");
    let w = (shown.chars().count() as u16 + 4).min(whole.width.saturating_sub(4));
    let h = 3u16;
    let x = whole.x + whole.width.saturating_sub(w + 1);
    let y = whole.y + whole.height.saturating_sub(h + 2);
    let rect = Rect { x, y, width: w, height: h };
    let color = match kind {
        ToastKind::Ok => theme::PRIMARY,
        ToastKind::Error => theme::FENCED,
        ToastKind::Info => theme::INFO,
    };
    f.render_widget(Clear, rect);
    f.render_widget(
        Paragraph::new(Line::from(Span::styled(
            format!(" {shown} "),
            Style::new().fg(color).add_modifier(Modifier::BOLD),
        )))
        .block(
            Block::bordered()
                .border_set(border::ROUNDED)
                .border_style(Style::new().fg(color)),
        )
        .alignment(Alignment::Center),
        rect,
    );
}

// ---------------------------------------------------------------------
// 命令面板（M3）：底部悬浮输入框 + 命令速查
// ---------------------------------------------------------------------

fn render_palette(f: &mut Frame, whole: Rect, app: &App) {
    let h = 7u16;
    let w = whole.width.saturating_sub(8).max(40);
    let x = whole.x + (whole.width.saturating_sub(w)) / 2;
    let y = whole.y + whole.height.saturating_sub(h + 2);
    let rect = Rect { x, y, width: w, height: h };

    let input = Line::from(vec![
        Span::styled(" : ", Style::new().fg(theme::WARN).add_modifier(Modifier::BOLD)),
        Span::styled(app.cmd_input.clone(), Style::new().fg(theme::BRIGHT)),
        Span::styled("█", Style::new().fg(theme::WARN)),
    ]);
    let hint_lines =
        ["topic create <名字> [分区数] [compact]   建题（免确认）", "topic compact <名字>   手动压实（需确认）", "failover <standby地址> [原因]   计划内提升（需确认）"];
    let mut lines = vec![input, Line::raw("")];
    for h in hint_lines {
        lines.push(Line::from(Span::styled(h, Style::new().fg(theme::DIM))));
    }
    f.render_widget(Clear, rect);
    f.render_widget(
        Paragraph::new(lines)
            .block(
                Block::bordered()
                    .border_set(border::ROUNDED)
                    .border_style(Style::new().fg(theme::WARN))
                    .title(" ⌘ 命令面板（Enter 执行 · Esc 关闭） "),
            )
            .wrap(Wrap { trim: false }),
        rect,
    );
}

/// 确认弹窗（危险命令）
fn render_confirm(f: &mut Frame, whole: Rect, cmd: &crate::cmd::AdminCommand) {
    let rect = centered_rect(66, 42, whole);

    let mut lines = vec![
        Line::from(vec![
            Span::styled(" 即将执行  ", Style::new().fg(theme::DIM)),
            Span::styled(cmd.describe(), Style::new().fg(theme::BRIGHT).add_modifier(Modifier::BOLD)),
        ]),
        Line::raw(""),
    ];
    for l in cmd.danger_lines() {
        lines.push(Line::from(vec![
            Span::styled(" ⚠ ", Style::new().fg(theme::FENCED).add_modifier(Modifier::BOLD)),
            Span::styled(l, Style::new().fg(theme::WARN)),
        ]));
    }
    lines.push(Line::raw(""));
    lines.push(Line::from(vec![
        Span::raw("   "),
        Span::styled("[y]", Style::new().fg(theme::PRIMARY).add_modifier(Modifier::BOLD)),
        Span::styled(" 确认执行      ", Style::new().fg(theme::TEXT)),
        Span::styled("[Esc/n]", Style::new().fg(theme::FENCED).add_modifier(Modifier::BOLD)),
        Span::styled(" 取消", Style::new().fg(theme::TEXT)),
    ]));

    f.render_widget(Clear, rect);
    f.render_widget(
        Paragraph::new(lines)
            .block(
                Block::bordered()
                    .border_set(border::ROUNDED)
                    .border_style(Style::new().fg(theme::FENCED))
                    .title(" ⚠ 确认执行 "),
            )
            .wrap(Wrap { trim: false }),
        rect,
    );
}

fn render_help(f: &mut Frame, whole: Rect) {
    let rect = centered_rect(60, 66, whole);
    let keys = [
        ("1-4 / Tab", "切换页签（Overview/Topics/Groups/Events）"),
        ("j/k ↑↓", "上下移动选择（Topics/Groups 页）"),
        ("PgUp/PgDn", "翻页（10 行）；g/G 跳头/尾"),
        ("/", "topic 过滤（Enter 结束，Esc 清空）"),
        (":", "命令面板（建题/压实/failover）"),
        ("+ / -", "刷新间隔 ±250ms（250-10000）"),
        ("鼠标", "点击页签切换；滚轮移动选择（格 3 行）"),
        ("q / Ctrl+C", "退出"),
    ];
    let cmds = [
        ("topic create", "<名字> [分区数] [compact]  建题"),
        ("topic compact", "<名字>  手动压实（需确认）"),
        ("failover", "<standby地址> [原因]  计划内提升（需确认）"),
    ];
    let mut lines: Vec<Line> = keys
        .iter()
        .map(|(k, v)| {
            Line::from(vec![
                Span::styled(format!("{k:<11}"), Style::new().fg(theme::WARN).add_modifier(Modifier::BOLD)),
                Span::raw("  "),
                Span::styled(*v, Style::new().fg(theme::TEXT)),
            ])
        })
        .collect();
    lines.push(Line::from(vec![
        Span::styled(format!("{:<11}", "命令面板"), Style::new().fg(theme::WARN).add_modifier(Modifier::BOLD)),
        Span::raw("  "),
        Span::styled("按 : 后输入（空格分隔参数）", Style::new().fg(theme::TEXT)),
    ]));
    for (k, v) in cmds {
        lines.push(Line::from(vec![
            Span::styled(format!("  {:<14}", k), Style::new().fg(theme::INFO)),
            Span::styled(v, Style::new().fg(theme::TEXT)),
        ]));
    }
    lines.push(Line::raw(""));
    lines.push(Line::from(Span::styled(
        "数据通道：TCP 管理面（topics/groups/term）+ metrics HTTP（吞吐/错误/磁盘）；未配 metrics 时吞吐按水位差分（仅生产方向）",
        Style::new().fg(theme::DIM),
    )));
    f.render_widget(Clear, rect);
    f.render_widget(
        Paragraph::new(lines)
            .block(
                Block::bordered()
                    .border_set(border::ROUNDED)
                    .border_style(Style::new().fg(theme::INFO))
                    .title(" ? 帮助（任意键关闭） "),
            )
            .wrap(Wrap { trim: false }),
        rect,
    );
}

fn centered_rect(percent_x: u16, percent_y: u16, whole: Rect) -> Rect {
    let v = Layout::vertical([
        Constraint::Percentage((100 - percent_y) / 2),
        Constraint::Percentage(percent_y),
        Constraint::Percentage((100 - percent_y) / 2),
    ])
    .split(whole);
    let h = Layout::horizontal([
        Constraint::Percentage((100 - percent_x) / 2),
        Constraint::Percentage(percent_x),
        Constraint::Percentage((100 - percent_x) / 2),
    ])
    .split(v[1]);
    h[1]
}

// ---------------------------------------------------------------------
// 小工具：格式化 + lag 热力
// ---------------------------------------------------------------------

/// 速率/数值人话化：1234 → "1.2k"
pub fn rate(v: f64) -> String {
    if !v.is_finite() {
        return "-".into();
    }
    human_count(v)
}

pub fn human_count(v: f64) -> String {
    if !v.is_finite() {
        return "-".into();
    }
    let v = v as f64;
    if v >= 1_000_000_000.0 {
        format!("{:.1}B", v / 1_000_000_000.0)
    } else if v >= 1_000_000.0 {
        format!("{:.1}M", v / 1_000_000.0)
    } else if v >= 1_000.0 {
        format!("{:.1}k", v / 1_000.0)
    } else {
        format!("{}", v as i64)
    }
}

pub fn human_bytes(v: f64) -> String {
    if !v.is_finite() {
        return "-".into();
    }
    const U: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut x = v;
    let mut i = 0;
    while x >= 1024.0 && i < 4 {
        x /= 1024.0;
        i += 1;
    }
    if i == 0 {
        format!("{x:.0}B")
    } else {
        format!("{x:.1}{}", U[i])
    }
}

pub fn dur(secs: f64) -> String {
    let s = secs.max(0.0) as u64;
    let d = s / 86400;
    let h = (s % 86400) / 3600;
    let m = (s % 3600) / 60;
    if d > 0 {
        format!("{d}d{h}h")
    } else if h > 0 {
        format!("{h}h{m}m")
    } else {
        format!("{m}m{}s", s % 60)
    }
}

pub fn ago(at: Instant) -> String {
    let e = at.elapsed();
    if e < Duration::from_secs(5) {
        "now".into()
    } else if e < Duration::from_secs(60) {
        format!("{}s", e.as_secs())
    } else if e < Duration::from_secs(3600) {
        format!("{}m", e.as_secs() / 60)
    } else {
        format!("{}h", e.as_secs() / 3600)
    }
}

/// lag 热力（对数分档 → 方块字符 + 颜色）
pub fn lag_heat(lag: i64) -> (String, Color) {
    let blocks = ["·", "▁", "▂", "▃", "▄", "▅", "▆", "█"];
    let colors = [
        theme::DIM,
        theme::PRIMARY,
        theme::PRIMARY,
        theme::WARN,
        theme::WARN,
        theme::WARN,
        theme::FENCED,
        theme::FENCED,
    ];
    let idx = if lag <= 0 {
        0
    } else {
        let l = (lag as f64).log10().floor() as usize;
        (l + 1).min(blocks.len() - 1)
    };
    (format!("{} {}", blocks[idx], human_count(lag as f64)), colors[idx])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn human_fmt() {
        assert_eq!(human_count(950.0), "950");
        assert_eq!(human_count(45_200.0), "45.2k");
        assert_eq!(human_count(1_230_000.0), "1.2M");
        assert_eq!(human_bytes(512.0), "512B");
        assert_eq!(human_bytes(15_728_640.0), "15.0MB");
    }

    #[test]
    fn lag_heat_levels() {
        assert_eq!(lag_heat(0).0, "· 0");
        assert!(lag_heat(5).0.starts_with("▁"));
        assert!(lag_heat(50_000).0.starts_with("▅"));
        assert!(lag_heat(9_000_000).0.starts_with("█"));
    }

    #[test]
    fn dur_fmt() {
        assert_eq!(dur(59.0), "0m59s");
        assert_eq!(dur(3720.0), "1h2m");
        assert_eq!(dur(90000.0), "1d1h");
    }
}
