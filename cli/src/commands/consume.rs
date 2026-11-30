//! consume 命令实现
//!
//! 从指定 Topic 消费消息，支持多分区轮询消费。
//!
//! 实现要点（自研客户端同样适用）：
//! - **时间驱动心跳**（每 10s，两种模式一致）：服务端仅 Heartbeat/Connect 消息刷新
//!   last_heartbeat，FETCH/COMMIT 不会。心跳必须与数据流解耦——只在"全部分区
//!   都空"时才补心跳的话，持续有数据的消费者反而会在 60s 后被服务端清理。
//! - **时间驱动自动提交**（每 1s，两种模式一致，脏分区才提交）：
//!   只在 follow 模式提交、且每次全量提交所有分区的话，非 follow 模式中途被杀
//!   会丢整段进度。另捕获 Ctrl+C 优雅退出并执行最终提交。
//! - **1010 重平衡处理**：FETCH 收到 NOT_PARTITION_OWNER 时重新 Connect 合并
//!   新分配——保留仍归属分区的本地 offset、被移除的分区直接丢弃（不替它
//!   提交）、新增分区从服务端已提交 offset 起步。
//! - **周期分配同步（仅 follow 模式，每 30s）**：重注册一次
//!   合并最新分配——同伴离开后释放且无人认领的分区，由存活成员在重注册时
//!   接管（故障转移；FETCH 不会报 1010，不重注册就永远不知道）。老服务端
//!   上重注册等价心跳，无副作用。

use anyhow::Result;
use clap::Parser;
use qrelay::error::ErrorCode;
use qrelay::protocol::{ClientMessage, PartitionAssignment, ServerMessage, Status};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;

use crate::client::QRelayClient;

/// 心跳间隔：服务端超时 60s（清理任务每 30s 扫描），10s 间隔留 6 倍余量
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
/// 分配同步周期（follow 模式）：服务端掉线检测 60s + 清理扫描 30s 之后，
/// 存活成员最迟再过本间隔接管离队成员的分区
const ASSIGNMENT_REFRESH_INTERVAL: Duration = Duration::from_secs(30);
/// 自动提交间隔：进程被硬杀时的进度丢失上界
const AUTO_COMMIT_INTERVAL: Duration = Duration::from_secs(1);

/// Consume 命令参数
#[derive(Parser, Debug)]
#[command(about = "消费消息")]
pub struct ConsumeOpts {
    /// Topic 名称
    #[arg(value_name = "TOPIC")]
    pub topic: String,

    /// 消费组名称
    #[arg(short = 'g', long)]
    pub group: String,

    /// 从最早消息开始消费（默认从最新开始）
    #[arg(long, default_value = "false")]
    pub from_beginning: bool,

    /// 最大消息数（0 表示无限制）
    #[arg(long, default_value = "0")]
    pub max: i32,

    /// 持续消费新消息（类似 tail -f）
    #[arg(long, default_value = "false")]
    pub follow: bool,

    /// 等待超时时间（毫秒）
    #[arg(long, default_value = "1000")]
    pub timeout: i32,

    /// 从指定 offset 开始消费
    #[arg(long)]
    pub offset: Option<i64>,

    /// 每次 FETCH 拉取的最大字节数
    #[arg(long, default_value = "8192")]
    pub batch_size: i32,

    /// 长轮询等待毫秒数（v0.6，follow 模式）：追平后 FETCH 挂起在服务端，
    /// 新消息到达立即唤醒（取代客户端空转轮询）。0 = 禁用走客户端轮询。
    /// 缺省 = --timeout 的值
    #[arg(long)]
    pub wait_ms: Option<u32>,

    /// 协商 Span 应答：FETCH 应答 0x10 原始字节直通，服务端
    /// 组帧开销降一个量级（应答透明解码，输出不变；老服务端自动降级）
    #[arg(long, default_value = "false")]
    pub span: bool,
}

/// 执行 consume 命令
pub async fn execute(conn: &crate::client::ConnectOptions, opts: ConsumeOpts) -> Result<()> {
    let mut client = QRelayClient::connect(conn).await?;
    if opts.span {
        client.negotiate_span().await?;
    }

    // 生成客户端 ID
    let client_id = format!("cli-{}", Uuid::new_v4());

    let connect_msg = ClientMessage::Connect {
        topic: opts.topic.clone(),
        group: opts.group.clone(),
        client_id: client_id.clone(),
    };

    // 1. 连接消费组
    let mut assignments = expect_connect_ok(client.send(&connect_msg).await?)?;

    // 初始分配为空：follow 模式等待其他消费者释放分区，非 follow 直接退出
    if assignments.is_empty() {
        if opts.follow {
            println!("No partitions assigned (all may be in use). Waiting for available partitions...");
            match wait_for_assignment(&mut client, &connect_msg, opts.timeout as u64).await? {
                Some(a) => assignments = a,
                None => {
                    println!("Server rejected re-connection, exiting");
                    return Ok(());
                }
            }
        } else {
            println!("Server assigned no partitions. Topic may have no data yet.");
            println!("Total messages received: 0");
            return Ok(());
        }
    }

    // 根据分配建立 per-partition offset（值为"下一条要拉取的 offset"）
    let mut partition_offsets: HashMap<i32, i64> = assignments
        .iter()
        .map(|a| (a.partition, start_offset(&opts, a)))
        .collect();
    // 有未提交进度的分区（自动提交只处理这些，避免无谓流量）
    let mut dirty: HashSet<i32> = HashSet::new();

    // 分区轮询：Vec + 游标（迭代器无法在重分配后重建）
    let mut part_list: Vec<i32> = assignments.iter().map(|a| a.partition).collect();
    let mut cycle_idx: usize = 0;

    println!(
        "Connected to group '{}', partitions={:?}",
        opts.group, part_list
    );

    let mut messages_received = 0i32;
    // follow 模式：本轮暂时无数据的分区；非 follow 模式：已耗尽的分区
    let mut empty_partitions: HashSet<i32> = HashSet::new();

    let mut last_heartbeat = Instant::now();
    let mut last_commit = Instant::now();
    let mut last_refresh = Instant::now();

    // v0.6 长轮询预算：--wait-ms 缺省取 --timeout；非 follow / 禁用时为 0
    let long_poll_wait = if opts.follow {
        opts.wait_ms.unwrap_or(opts.timeout.max(0) as u32)
    } else {
        0
    };

    // Ctrl+C 优雅退出：置位后主循环在下一次检查点退出，走最终提交路径
    let interrupted = Arc::new(AtomicBool::new(false));
    let int_flag = interrupted.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            int_flag.store(true, Ordering::SeqCst);
        }
    });

    loop {
        if interrupted.load(Ordering::SeqCst) {
            println!("\n[Interrupt] 收到 Ctrl+C，提交最终 offset 后退出...");
            break;
        }

        // 达到最大消息数
        if opts.max > 0 && messages_received >= opts.max {
            println!("Reached max messages limit ({})", opts.max);
            break;
        }

        // 非 follow 模式：所有分区耗尽即完成
        if !opts.follow && part_list.iter().all(|p| empty_partitions.contains(p)) {
            if messages_received > 0 {
                println!("All messages consumed");
            } else {
                println!("No messages available");
            }
            break;
        }

        // 时间驱动心跳：与数据流解耦，两种模式一致
        if last_heartbeat.elapsed() >= HEARTBEAT_INTERVAL {
            let heartbeat = ClientMessage::Heartbeat {
                group: opts.group.clone(),
                client_id: client_id.clone(),
            };
            if let Err(e) = client.send(&heartbeat).await {
                anyhow::bail!("Heartbeat failed (connection lost?): {}", e);
            }
            last_heartbeat = Instant::now();
        }

        // 时间驱动自动提交：只提交脏分区
        if !dirty.is_empty() && last_commit.elapsed() >= AUTO_COMMIT_INTERVAL {
            commit_dirty(&mut client, &opts, &client_id, &partition_offsets, &mut dirty, false).await;
            last_commit = Instant::now();
        }

        // 周期分配同步（follow 模式）：重注册合并最新分配——接管离队成员
        // 释放且无人认领的分区（故障转移）。分配有变才打印。
        if opts.follow && last_refresh.elapsed() >= ASSIGNMENT_REFRESH_INTERVAL {
            let before: Vec<i32> = {
                let mut v = part_list.clone();
                v.sort();
                v
            };
            sync_assignment(
                &mut client,
                &connect_msg,
                &mut partition_offsets,
                &mut part_list,
                &mut cycle_idx,
                &mut empty_partitions,
                &mut dirty,
            )
            .await?;
            last_refresh = Instant::now();
            last_heartbeat = Instant::now(); // Connect 刷新了服务端心跳计时
            let mut after = part_list.clone();
            after.sort();
            if before != after {
                println!("[Rebalance] 分配同步: {:?} -> {:?}", before, after);
            }
        }

        // 所有分区被抢走（重平衡后为空）
        if part_list.is_empty() {
            if opts.follow {
                match wait_for_assignment(&mut client, &connect_msg, opts.timeout as u64).await? {
                    Some(a) => {
                        for assignment in &a {
                            partition_offsets
                                .entry(assignment.partition)
                                .or_insert(start_offset(&opts, assignment));
                        }
                        part_list = a.iter().map(|a| a.partition).collect();
                        empty_partitions.clear();
                        println!("[Rebalance] 重新获得分区: {:?}", part_list);
                        // Connect 本身会刷新服务端心跳计时
                        last_heartbeat = Instant::now();
                    }
                    None => {
                        println!("Server rejected re-connection, exiting");
                        break;
                    }
                }
            } else {
                println!("All partitions reassigned, exiting");
                break;
            }
        }

        let partition = part_list[cycle_idx % part_list.len()];
        cycle_idx = (cycle_idx + 1) % part_list.len();

        // 跳过已耗尽的非 follow 分区
        if !opts.follow && empty_partitions.contains(&partition) {
            continue;
        }

        let current_offset = *partition_offsets.get(&partition).unwrap_or(&0);

        // v0.6 长轮询：其余分区都已追平时，本次 FETCH 挂起在服务端等新消息
        // （新消息到达即唤醒返回，取代"整轮空转 + 客户端 sleep 重扫"）
        let others_caught_up = part_list
            .iter()
            .all(|p| *p == partition || empty_partitions.contains(p));
        let fetch_wait_ms = if long_poll_wait > 0 && others_caught_up {
            long_poll_wait
        } else {
            0
        };

        // 2. Fetch 消息
        let fetch_msg = ClientMessage::Fetch {
            topic: opts.topic.clone(),
            partition,
            offset: current_offset,
            max_bytes: opts.batch_size,
            group: opts.group.clone(),
            client_id: client_id.clone(),
            wait_ms: fetch_wait_ms,
        };

        let resp = client.send(&fetch_msg).await?;

        match resp {
            ServerMessage::FetchResponse { messages, .. } => {
                if messages.is_empty() {
                    empty_partitions.insert(partition);
                    if opts.follow
                        && fetch_wait_ms == 0
                        && empty_partitions.len() == part_list.len()
                    {
                        // 长轮询禁用时的旧行为：整轮都空 → 客户端等一轮再扫
                        tokio::time::sleep(Duration::from_millis(opts.timeout as u64)).await;
                        empty_partitions.clear();
                    }
                    continue;
                }

                empty_partitions.remove(&partition);

                // 打印消息
                let mut max_reached = false;
                for msg in &messages {
                    if opts.max > 0 && messages_received >= opts.max {
                        max_reached = true;
                        break;
                    }

                    let key_str = msg.key.as_deref().unwrap_or("-");
                    let value_str = serde_json::to_string(&msg.value).unwrap_or_default();
                    println!(
                        "[partition={} offset={}] key={} value={}",
                        partition, msg.offset, key_str, value_str
                    );
                    messages_received += 1;
                    partition_offsets.insert(partition, msg.offset + 1);
                    dirty.insert(partition);
                }

                if max_reached {
                    println!("Reached max messages limit ({})", opts.max);
                    break;
                }
            }
            ServerMessage::Error { code, message }
                if code == ErrorCode::NOT_PARTITION_OWNER.0 =>
            {
                // 重平衡（客户端侧）：分区已不归本消费者，重新 Connect 合并分配
                println!(
                    "[Rebalance] partition {} no longer owned ({}), re-connecting...",
                    partition, message
                );
                sync_assignment(
                    &mut client,
                    &connect_msg,
                    &mut partition_offsets,
                    &mut part_list,
                    &mut cycle_idx,
                    &mut empty_partitions,
                    &mut dirty,
                )
                .await?;
                println!("[Rebalance] 新分区分配: {:?}", part_list);

                // Connect 刷新了服务端心跳计时
                last_heartbeat = Instant::now();

                if part_list.is_empty() && !opts.follow {
                    println!("All partitions reassigned, exiting");
                    break;
                }
            }
            ServerMessage::Error { code, message } => {
                anyhow::bail!("Fetch error {}: {}", code, message);
            }
            _ => {
                anyhow::bail!("Unexpected response: {:?}", resp);
            }
        }
    }

    // 3. 最终提交（正常结束与 Ctrl+C 优雅退出共用此路径）
    commit_dirty(&mut client, &opts, &client_id, &partition_offsets, &mut dirty, true).await;

    println!("Total messages received: {}", messages_received);
    Ok(())
}

/// 分区起始 offset：--from-beginning 取 0，--offset 显式指定，默认取组已提交位点
fn start_offset(opts: &ConsumeOpts, assignment: &PartitionAssignment) -> i64 {
    if opts.from_beginning {
        0
    } else if let Some(offset) = opts.offset {
        offset
    } else {
        assignment.last_offset
    }
}

/// 解析 Connect 响应；非 ConnectOk 一律报错
fn expect_connect_ok(resp: ServerMessage) -> Result<Vec<PartitionAssignment>> {
    match resp {
        ServerMessage::ConnectOk { assignments, .. } => Ok(assignments),
        ServerMessage::Error { code, message } => {
            anyhow::bail!("Failed to connect: Error {} - {}", code, message)
        }
        other => anyhow::bail!("Unexpected response: {:?}", other),
    }
}

/// 重新 Connect 并合并服务端最新分配（1010 重平衡与周期分配同步共用）。
///
/// 仍归属的分区保留本地 offset、新增分区从**已提交 offset** 续读；被移除的
/// 分区连同其脏标记一并丢弃，**不替它提交**——旧实现"先提交被移除分区的最终
/// 进度"有竞态：发现分区易主时新主可能已提交到更靠后的位点（服务端无
/// fencing、COMMIT 不校验所有权），迟到的旧进度提交会把组位点回拨；本方未
/// 提交的进度由新主按已提交位点重放（at-least-once：重复而非回拨）。
///
/// 新增分区不走 `--from-beginning/--offset`：那两个选项只决定**初始分配**的
/// 起点（在 execute 里建表时生效）；之后接管同伴的分区是续读语义，与官方
/// SDK / QRelay4j 一致——否则 `--from-beginning` 的 follow 消费者每次接管都把
/// 整个分区从头重读一遍。
#[allow(clippy::too_many_arguments)]
async fn sync_assignment(
    client: &mut QRelayClient,
    connect_msg: &ClientMessage,
    partition_offsets: &mut HashMap<i32, i64>,
    part_list: &mut Vec<i32>,
    cycle_idx: &mut usize,
    empty_partitions: &mut HashSet<i32>,
    dirty: &mut HashSet<i32>,
) -> Result<()> {
    let new_assignments = expect_connect_ok(client.send(connect_msg).await?)?;
    let new_parts: HashSet<i32> = new_assignments.iter().map(|a| a.partition).collect();

    // 合并：仍归属的保留本地 offset；新增的从已提交 offset 续读；已提交位点
    // 领先于本地 offset 的以已提交为准（分区可能在两次观察之间易主义回归，
    // 本地是落后的旧位点；本方一直在消费的分区本地 offset 恒 ≥ 已提交，不会
    // 误触发）
    partition_offsets.retain(|p, _| new_parts.contains(p));
    for assignment in &new_assignments {
        if partition_offsets
            .get(&assignment.partition)
            .map_or(true, |cur| *cur < assignment.last_offset)
        {
            partition_offsets.insert(assignment.partition, assignment.last_offset);
        }
    }
    *part_list = new_assignments.iter().map(|a| a.partition).collect();
    *cycle_idx = 0;
    empty_partitions.retain(|p| new_parts.contains(p));
    // 不再归属的分区：脏标记一并丢弃（没有它们的位点，留着会按兜底值 0 提交）
    dirty.retain(|p| new_parts.contains(p));
    Ok(())
}

/// 等待分区分配（follow 模式，分区全部被占用时）。
///
/// 每个轮询周期后重新 Connect：服务端把重注册视作心跳并返回当前分配
/// （可能已因其他消费者退出而被重新分给本消费者）。返回 None 表示服务端拒绝。
async fn wait_for_assignment(
    client: &mut QRelayClient,
    connect_msg: &ClientMessage,
    poll_ms: u64,
) -> Result<Option<Vec<PartitionAssignment>>> {
    loop {
        tokio::time::sleep(Duration::from_millis(poll_ms.max(100))).await;

        match client.send(connect_msg).await {
            Ok(ServerMessage::ConnectOk { assignments, .. }) => {
                if !assignments.is_empty() {
                    return Ok(Some(assignments));
                }
                // 仍然为空，继续等待
            }
            Ok(ServerMessage::Error { code, message }) => {
                println!("Server error: {} - {}", code, message);
                return Ok(None);
            }
            Err(e) => {
                println!("Reconnect attempt failed ({}), will retry...", e);
            }
            _ => {}
        }
    }
}

/// 提交脏分区的 offset。quiet=false 用于周期自动提交（失败仅告警），
/// quiet=true 场景不打印逐条成功（最终提交打印摘要由调用方负责）。
async fn commit_dirty(
    client: &mut QRelayClient,
    opts: &ConsumeOpts,
    client_id: &str,
    partition_offsets: &HashMap<i32, i64>,
    dirty: &mut HashSet<i32>,
    verbose: bool,
) {
    let parts: Vec<i32> = dirty.iter().copied().collect();
    for partition in parts {
        // 没有本地位点的分区（已被移除）不提交：兜底 0 会把组位点打回开头
        let Some(offset) = partition_offsets.get(&partition).copied() else {
            dirty.remove(&partition);
            continue;
        };
        let commit_msg = ClientMessage::Commit {
            topic: opts.topic.clone(),
            partition,
            group: opts.group.clone(),
            client_id: client_id.to_string(),
            offset,
        };

        match client.send(&commit_msg).await {
            Ok(ServerMessage::CommitAck { status }) if status == Status::Ok => {
                dirty.remove(&partition);
                if verbose {
                    println!("Offset committed: partition={}, offset={}", partition, offset);
                }
            }
            Ok(other) => {
                eprintln!(
                    "Warning: commit for partition {} got unexpected response: {:?}",
                    partition, other
                );
            }
            Err(e) => {
                // best-effort：保留脏标记，下个周期重试
                eprintln!("Warning: auto-commit failed for partition {}: {}", partition, e);
            }
        }
    }
}
