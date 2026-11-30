//! offset 命令实现（v0.8 时间戳索引）
//!
//! 按时间查 offset：定位分区首条 timestamp >= 目标 的消息，
//! 消费端可拿该 offset 走 `consume --offset` 实现时间点回放。

use anyhow::{bail, Context, Result};

use qrelay::protocol::{ClientMessage, ServerMessage};

use crate::client::QRelayClient;

/// offset 命令参数
#[derive(Debug)]
pub struct OffsetOpts {
    pub topic: String,
    pub partition: i32,
    /// 时间参数（epoch 毫秒 / RFC3339 / 相对偏移如 -1h -30m -2d）
    pub at: String,
}

/// 解析时间参数 → epoch 毫秒
///
/// 支持三种形态：
/// - 纯数字：epoch 毫秒（如 1737936000000）
/// - RFC3339：如 2026-11-22T10:00:00+08:00 / 2026-11-22T02:00:00Z
///   （无时区后缀按本地时区）
/// - 相对偏移：-1h / -30m / -10s / -2d（当前时间之前；正数同理）
fn parse_time_arg(at: &str) -> Result<i64> {
    let at = at.trim();
    // 1) 纯数字 = epoch 毫秒
    if let Ok(ms) = at.parse::<i64>() {
        if ms >= 0 {
            return Ok(ms);
        }
        bail!("epoch 毫秒不能为负：{}", ms);
    }
    // 2) 相对偏移：[-+]<数><单位>，单位 s/m/h/d
    let bytes = at.as_bytes();
    if bytes.len() >= 2 && (bytes[0] == b'-' || bytes[0] == b'+') {
        let unit = bytes[bytes.len() - 1];
        let num: i64 = at[1..at.len() - 1]
            .parse()
            .with_context(|| format!("无法解析相对时间: {}", at))?;
        let unit_ms: i64 = match unit {
            b's' => 1_000,
            b'm' => 60_000,
            b'h' => 3_600_000,
            b'd' => 86_400_000,
            _ => bail!("相对时间单位只支持 s/m/h/d：{}", at),
        };
        let now = chrono::Utc::now().timestamp_millis();
        let delta = num * unit_ms;
        let ts = if bytes[0] == b'-' { now - delta } else { now + delta };
        if ts < 0 {
            bail!("算出的时间戳为负：{}", ts);
        }
        return Ok(ts);
    }
    // 3) RFC3339 / 常见日期时间（无时区后缀按本地时区）
    let ts = if let Ok(d) = chrono::DateTime::parse_from_rfc3339(at) {
        d.timestamp_millis()
    } else {
        let naive = chrono::NaiveDateTime::parse_from_str(at, "%Y-%m-%dT%H:%M:%S")
            .or_else(|_| chrono::NaiveDateTime::parse_from_str(at, "%Y-%m-%d %H:%M:%S"))
            .with_context(|| {
                format!("无法解析时间: {}（支持 epoch 毫秒 / RFC3339 / 相对偏移 -1h）", at)
            })?;
        use chrono::TimeZone;
        chrono::Local
            .from_local_datetime(&naive)
            .single()
            .ok_or_else(|| anyhow::anyhow!("本地时区解析歧义: {}", at))?
            .timestamp_millis()
    };
    if ts < 0 {
        bail!("算出的时间戳为负：{}", ts);
    }
    Ok(ts)
}

/// 执行 offset 命令
pub async fn execute(conn: &crate::client::ConnectOptions, opts: OffsetOpts) -> Result<()> {
    let target_ms = parse_time_arg(&opts.at)?;

    let mut client = QRelayClient::connect(conn).await?;
    let resp = client
        .send(&ClientMessage::OffsetForTime {
            topic: opts.topic.clone(),
            partition: opts.partition,
            timestamp_ms: target_ms,
        })
        .await?;

    match resp {
        ServerMessage::OffsetForTimeOk {
            offset: Some(offset),
            match_timestamp: Some(ts),
            ..
        } => {
            let time_str = chrono::DateTime::from_timestamp_millis(ts)
                .map(|d| d.format("%Y-%m-%d %H:%M:%S%.3f %:z").to_string())
                .unwrap_or_else(|| ts.to_string());
            println!(
                "topic='{}' partition={} 目标时间={} ({} ms)",
                opts.topic,
                opts.partition,
                chrono::DateTime::from_timestamp_millis(target_ms)
                    .map(|d| d.to_rfc3339())
                    .unwrap_or_else(|| target_ms.to_string()),
                target_ms
            );
            println!("  -> offset={} (首条消息时间 {} = {} ms)", offset, time_str, ts);
            println!("  回放: qrelay consume {} -g <group> --offset {}", opts.topic, offset);
        }
        ServerMessage::OffsetForTimeOk { offset: None, .. } => {
            println!(
                "topic='{}' partition={} 目标时间={} ({} ms) 之后暂无消息（offset=null，可从 latest 起等新数据）",
                opts.topic,
                opts.partition,
                chrono::DateTime::from_timestamp_millis(target_ms)
                    .map(|d| d.to_rfc3339())
                    .unwrap_or_else(|| target_ms.to_string()),
                target_ms
            );
        }
        ServerMessage::Error { code, message } => {
            bail!("Error {}: {}", code, message);
        }
        other => bail!("意外的响应: {:?}", other),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::parse_time_arg;

    #[test]
    fn parses_epoch_millis() {
        assert_eq!(parse_time_arg("1737936000000").unwrap(), 1_737_936_000_000);
        assert!(parse_time_arg("-5").is_err());
    }

    #[test]
    fn parses_rfc3339() {
        let ts = parse_time_arg("2026-01-27T16:00:00Z").unwrap();
        assert_eq!(ts, 1_769_529_600_000);
        // 带偏移（同一时刻）
        assert_eq!(
            parse_time_arg("2026-01-27T18:00:00+02:00").unwrap(),
            1_769_529_600_000
        );
    }

    #[test]
    fn parses_relative() {
        let now = chrono::Utc::now().timestamp_millis();
        let h = parse_time_arg("-1h").unwrap();
        assert!((now - 3_600_000 - h).abs() < 5_000, "now-1h={}", h);
        let d = parse_time_arg("-2d").unwrap();
        assert!((now - 172_800_000 - d).abs() < 5_000);
        assert!(parse_time_arg("-3x").is_err());
    }
}
