//! Banner 模块
//!
//! 提供程序启动横幅展示，支持从文件加载 banner 内容
//!
//! Banner 文件格式:
//! - `{{section:name}}` - 标记section
//! - `{{color:#RRGGBB}}` - 设置颜色
//! - `{{version}}` - 替换为版本号
//! - `{{author}}` - 替换为作者
//! - `#` 开头的行是注释

use std::fs;
use std::io::{self, Write};
use std::path::Path;
use std::thread;
use std::time::Duration;

/// ANSI 颜色定义
const RESET: &str = "\x1b[0m";

/// Banner 配置
#[derive(Debug, Clone)]
pub struct BannerConfig {
    /// 是否启用 Banner
    pub enable: bool,
    /// 是否启用动画效果
    pub animated: bool,
    /// 颜色模式
    pub color: ColorMode,
    /// Banner 风格 (文件名，不含 .txt)
    pub style: String,
}

impl Default for BannerConfig {
    fn default() -> Self {
        Self {
            enable: true,
            animated: true,
            color: ColorMode::Auto,
            style: "default".to_string(),
        }
    }
}

/// 颜色模式
#[derive(Debug, Clone, Copy)]
pub enum ColorMode {
    /// 自动检测 TTY
    Auto,
    /// 始终使用颜色
    Always,
    /// 从不使用颜色
    Never,
}

/// 解析后的 Banner 行
#[derive(Debug, Clone)]
enum BannerLine {
    /// 带颜色的文本行
    ColoredText { text: String, color: String },
    /// 版本信息行
    Version {
        text_before: String,
        version: String,
        text_between: String,
        author: String,
        text_after: String,
    },
}

fn should_use_color(mode: ColorMode) -> bool {
    match mode {
        ColorMode::Always => true,
        ColorMode::Never => false,
        ColorMode::Auto => atty::is(atty::Stream::Stdout),
    }
}

fn sleep_ms(ms: u64) {
    thread::sleep(Duration::from_millis(ms));
}

/// 安全打印一行
fn safe_println(line: &str) {
    let _ = writeln!(io::stdout(), "{}", line);
}

/// 解析 banner 文件内容
fn parse_banner_content(content: &str) -> Vec<BannerLine> {
    let mut lines = Vec::new();
    let mut current_color = "#F0C040".to_string(); // 默认黄色

    for line in content.lines() {
        // 跳过空行和注释
        if line.trim().is_empty() || line.trim().starts_with('#') {
            continue;
        }

        // 处理纯 section 标记行
        let trimmed = line.trim();
        if trimmed.starts_with("{{section:") && trimmed.ends_with("}}") {
            continue;
        }

        // 处理可能包含 color 指令的文本行
        // 例如: "{{color:#F0C040}}   🐂  QRelay  ·  Lightweight Message Broker"
        // 注意：传入原始行（不做 trim）——ASCII 艺术的行首空格是对齐的一部分
        let (text, new_color) = extract_color_and_text(line, &current_color);
        current_color = new_color;

        // 跳过纯 color 指令（没有文本内容）
        if text.trim().is_empty() {
            continue;
        }

        // 处理 version 指令
        if text.contains("{{version}}") && text.contains("{{author}}") {
            // 解析版本行: "Version: {{version}}  Author: {{author}}"
            if let (Some(v_start), Some(v_end)) =
                (text.find("{{version}}"), text.find("{{author}}"))
            {
                let text_before = text[..v_start].to_string();
                // 两个占位符之间的文本（如 "  Author: "）此前被丢弃，导致彩色
                // 模式版本号与作者粘连、无色模式丢标签——补上
                let text_between = text[v_start + "{{version}}".len()..v_end].to_string();
                let text_after_start = v_end + "{{author}}".len();
                let text_after = if text_after_start < text.len() {
                    text[text_after_start..].to_string()
                } else {
                    String::new()
                };

                lines.push(BannerLine::Version {
                    text_before,
                    version: env!("CARGO_PKG_VERSION").to_string(),
                    text_between,
                    author: env!("CARGO_PKG_AUTHORS").to_string(),
                    text_after,
                });
            } else {
                // 只有 {{version}} 或只有 {{author}}
                let text = text
                    .replace("{{version}}", env!("CARGO_PKG_VERSION"))
                    .replace("{{author}}", env!("CARGO_PKG_AUTHORS"));
                lines.push(BannerLine::ColoredText {
                    text,
                    color: current_color.clone(),
                });
            }
        } else {
            // 替换 {{version}} 和 {{author}}（单独出现的情况）
            let text = text
                .replace("{{version}}", env!("CARGO_PKG_VERSION"))
                .replace("{{author}}", env!("CARGO_PKG_AUTHORS"));
            lines.push(BannerLine::ColoredText {
                text,
                color: current_color.clone(),
            });
        }
    }

    lines
}

/// 从一行文本中提取颜色指令和实际文本内容
/// 返回 (实际文本, 当前颜色)
fn extract_color_and_text(input: &str, default_color: &str) -> (String, String) {
    let mut current_color = default_color.to_string();
    let mut remaining = input;
    let mut result_text = String::new();

    // 循环处理所有 {{color:...}} 指令
    while let Some(color_start) = remaining.find("{{color:") {
        // 累积 color 指令之前的文本
        result_text.push_str(&remaining[..color_start]);

        if let Some(color_end) = remaining[color_start..].find("}}") {
            let color_code = &remaining[color_start + 8..color_start + color_end];
            current_color = color_code.to_string();
            remaining = &remaining[color_start + color_end + 2..];
        } else {
            // 没有找到 "}}" ，把剩下的都作为文本
            remaining = &remaining[color_start + 8..];
            break;
        }
    }

    // 剩余的文本
    result_text.push_str(remaining);

    // 清理空白但保留缩进（不 trim 掉前端空白）
    (result_text, current_color)
}

/// 应用 ANSI 颜色
fn apply_color(color: &str) -> &'static str {
    // 预设颜色名称
    match color {
        "yellow" | "#F0C040" => "\x1b[38;5;220m",
        "gray" | "#9E9E9E" => "\x1b[38;5;250m",
        "brown" | "#8B7355" => "\x1b[38;5;137m",
        "cream" | "#F5F5DC" => "\x1b[38;5;229m",
        "red" | "#FF6B6B" => "\x1b[38;5;203m",
        "green" | "#4CAF50" => "\x1b[38;5;76m",
        "blue" | "#64B5F6" => "\x1b[38;5;75m",
        "purple" | "#BA68C8" => "\x1b[38;5;176m",
        "cyan" | "#4DD0E1" => "\x1b[38;5;14m",
        "white" | "#FFFFFF" => "\x1b[38;5;15m",
        _ => "\x1b[38;5;220m", // 默认黄色
    }
}

/// 渲染一行 BannerLine
fn render_line(line: &BannerLine, use_color: bool) -> String {
    match line {
        BannerLine::ColoredText { text, color } => {
            if use_color {
                format!("{}{}{}", apply_color(color), text, RESET)
            } else {
                text.clone()
            }
        }
        BannerLine::Version {
            text_before,
            version,
            text_between,
            author,
            text_after,
        } => {
            // Version: 1.0.0  Author: someone（text_after 为作者后的尾缀文本，
            // 此前解析了但渲染时被丢弃，已修正）
            if use_color {
                format!(
                    "{}{}{}{}{}{}{}{}{}{}{}",
                    apply_color("#9E9E9E"),
                    text_before,
                    apply_color("#F5F5DC"),
                    version,
                    apply_color("#9E9E9E"),
                    text_between,
                    apply_color("#F5F5DC"),
                    author,
                    apply_color("#9E9E9E"),
                    text_after,
                    RESET
                )
            } else {
                // 直接拼接：模板文本自带间距（"Version: {{version}}  Author: {{author}}"）
                format!(
                    "{}{}{}{}{}",
                    text_before, version, text_between, author, text_after
                )
            }
        }
    }
}

/// 查找 banner 文件
fn find_banner_file(style: &str) -> Option<String> {
    // 可能的路径
    let possible_paths = [
        // 1. 当前目录的 banners/ 子目录
        format!("banners/{}.txt", style),
        // 2. 可执行文件同目录的 banners/
        format!(
            "{}/banners/{}.txt",
            std::env::current_exe().ok()?.parent()?.display(),
            style
        ),
        // 3. 工程根目录的 banners/
        format!("{}/banners/{}.txt", env!("CARGO_MANIFEST_DIR"), style),
    ];

    for path in &possible_paths {
        if Path::new(path).exists() {
            if let Ok(content) = fs::read_to_string(path) {
                return Some(content);
            }
        }
    }

    None
}

/// 编译期内置 banner（include_str!）：部署只拷单个二进制也能显示完整 banner。
/// 优先级低于外部文件（上面的三级查找），便于不重编译自定义样式。
const EMBEDDED_BANNERS: &[(&str, &str)] = &[
    ("default", include_str!("../banners/default.txt")),
    ("mini", include_str!("../banners/mini.txt")),
];

fn embedded_banner(style: &str) -> Option<&'static str> {
    EMBEDDED_BANNERS
        .iter()
        .find(|(s, _)| *s == style)
        .map(|(_, c)| *c)
}

/// 打印 Banner
pub fn print_banner(cfg: &BannerConfig) {
    if !cfg.enable {
        return;
    }

    let use_color = should_use_color(cfg.color);

    // 尝试加载 banner：外部文件（CWD/exe 目录/源码树）→ 编译期内置 → 简单文本
    let content = match find_banner_file(&cfg.style) {
        Some(c) => c,
        None => match embedded_banner(&cfg.style) {
            Some(c) => c.to_string(),
            None => {
                // fallback: 打印简单信息
                safe_println("");
                safe_println(&format!(
                    "QRelay v{} starting...",
                    env!("CARGO_PKG_VERSION")
                ));
                safe_println(&format!("Author: {}", env!("CARGO_PKG_AUTHORS")));
                safe_println("");
                return;
            }
        },
    };

    let lines = parse_banner_content(&content);

    safe_println("");

    for line in &lines {
        let rendered = render_line(line, use_color);
        safe_println(&rendered);

        if cfg.animated {
            sleep_ms(25);
        }
    }

    safe_println("");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_banner() {
        let content = r#"
# Comment line
{{color:#FF0000}}Red text
{{color:#00FF00}}Green text

{{section:title}}
Yellow title

{{section:slogan}}
{{color:#9E9E9E}}Gray slogan

Version: {{version}} Author: {{author}}
"#;

        let lines = parse_banner_content(content);
        assert!(!lines.is_empty());
    }

    #[test]
    fn test_color_parsing() {
        let color = "#F0C040";
        assert_eq!(apply_color(color), "\x1b[38;5;220m");
    }

    #[test]
    fn test_version_line_keeps_separator() {
        // default.txt 风格：" Author: " 标签不得丢失（曾因 text_between 未解析被丢弃）
        let lines = parse_banner_content("Version: {{version}}  Author: {{author}}");
        assert_eq!(lines.len(), 1);
        let rendered = render_line(&lines[0], false);
        assert_eq!(
            rendered,
            format!(
                "Version: {}  Author: {}",
                env!("CARGO_PKG_VERSION"),
                env!("CARGO_PKG_AUTHORS")
            )
        );
    }

    #[test]
    fn test_version_line_keeps_suffix_text() {
        // mini.txt 风格 + 作者后缀文本：后缀一个字符都不能少（曾 off-by-one 吃掉 1 字符）
        let lines = parse_banner_content("v{{version}} by {{author}} (c) 2026");
        let rendered = render_line(&lines[0], false);
        assert_eq!(
            rendered,
            format!(
                "v{} by {} (c) 2026",
                env!("CARGO_PKG_VERSION"),
                env!("CARGO_PKG_AUTHORS")
            )
        );
    }

    #[test]
    fn test_leading_spaces_preserved() {
        // ASCII 艺术行首空格是对齐的一部分，不得 trim
        let lines = parse_banner_content(" _______  _______");
        match &lines[0] {
            BannerLine::ColoredText { text, .. } => assert_eq!(text, " _______  _______"),
            other => panic!("expect ColoredText, got {:?}", other),
        }
    }

    #[test]
    fn test_embedded_banners_parse() {
        // 内置 banner 必须能解析出非空行（部署无 banners/ 目录时的兜底）
        for (style, content) in EMBEDDED_BANNERS {
            let lines = parse_banner_content(content);
            assert!(!lines.is_empty(), "内置 banner {} 解析为空", style);
            assert!(embedded_banner(style).is_some());
        }
        assert!(embedded_banner("no-such-style").is_none());
    }
}
