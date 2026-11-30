//! QRelay 错误码定义（**唯一权威表**）
//!
//! 本模块是全仓库唯一的错误码定义来源；docs/02-protocol.md
//! 的错误码表必须与此保持一致。
//! runtime 等处一律引用常量，禁止新增裸数字字面量。
//!
//! | 错误码 | 常量 | 说明 |
//! |--------|------|------|
//! | 1001 | TOPIC_NOT_FOUND | Topic 不存在（读 / 管理类操作；Produce 会自动建题） |
//! | 1002 | PARTITION_NOT_FOUND | 分区不存在或越界（含负数） |
//! | 1003 | INVALID_OFFSET | Offset 非法（负数等） |
//! | 1004 | CLIENT_NOT_REGISTERED | 客户端未注册或不在该消费组 |
//! | 1005 | GROUP_NOT_FOUND | 保留，不返回 |
//! | 1006 | STORAGE_WRITE_FAIL | 存储读写失败（根因为 io::Error 的内部错误） |
//! | 1007 | PROTOCOL_ERROR | 消息无法解析（含未知类型）/ 参数非法 / 请求无法执行；连接保持 |
//! | 1008 | CONSUMER_IN_GROUP | 保留，不返回（该情形回 1007，message 说明原因） |
//! | 1009 | NO_MESSAGE | 保留，不返回（拉取无数据时应答空列表） |
//! | 1010 | NOT_PARTITION_OWNER | 分区已被重平衡，消费者需重新 CONNECT |
//! | 1011 | INVALID_NAME | Topic/Group 名非法（字符集、长度、路径穿越） |
//! | 1012 | AUTH_REQUIRED | 未认证（需先发 AUTH 消息，v0.6） |
//! | 1013 | AUTH_FAILED | 认证失败（token 无效） |
//! | 1014 | FORBIDDEN | ACL 拒绝（身份无该操作的权限） |
//! | 1015 | DISK_FULL | 磁盘水位超限，写入被拒绝（读取不受影响） |
//! | 1016 | NOT_PRIMARY | 本节点不接受写入：standby 复制中（只读）或已被仲裁降级（fenced，只读） |
//! | 1017 | QUOTA_EXCEEDED | 配额超限（按 principal 的生产/消费字节速率令牌桶耗尽） |

/// QRelay 错误码
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ErrorCode(pub i32);

impl ErrorCode {
    pub const TOPIC_NOT_FOUND: ErrorCode = ErrorCode(1001);
    pub const PARTITION_NOT_FOUND: ErrorCode = ErrorCode(1002);
    pub const INVALID_OFFSET: ErrorCode = ErrorCode(1003);
    pub const CLIENT_NOT_REGISTERED: ErrorCode = ErrorCode(1004);
    pub const GROUP_NOT_FOUND: ErrorCode = ErrorCode(1005);
    pub const STORAGE_WRITE_FAIL: ErrorCode = ErrorCode(1006);
    pub const PROTOCOL_ERROR: ErrorCode = ErrorCode(1007);
    pub const CONSUMER_IN_GROUP: ErrorCode = ErrorCode(1008);
    pub const NO_MESSAGE: ErrorCode = ErrorCode(1009);
    pub const NOT_PARTITION_OWNER: ErrorCode = ErrorCode(1010);
    pub const INVALID_NAME: ErrorCode = ErrorCode(1011);
    pub const AUTH_REQUIRED: ErrorCode = ErrorCode(1012);
    pub const AUTH_FAILED: ErrorCode = ErrorCode(1013);
    pub const FORBIDDEN: ErrorCode = ErrorCode(1014);
    pub const DISK_FULL: ErrorCode = ErrorCode(1015);
    pub const NOT_PRIMARY: ErrorCode = ErrorCode(1016);
    pub const QUOTA_EXCEEDED: ErrorCode = ErrorCode(1017);

    /// 错误码名（metrics 标签用；与模块头注释表保持一致）
    pub fn name(&self) -> &'static str {
        match self.0 {
            1001 => "TOPIC_NOT_FOUND",
            1002 => "PARTITION_NOT_FOUND",
            1003 => "INVALID_OFFSET",
            1004 => "CLIENT_NOT_REGISTERED",
            1005 => "GROUP_NOT_FOUND",
            1006 => "STORAGE_WRITE_FAIL",
            1007 => "PROTOCOL_ERROR",
            1008 => "CONSUMER_IN_GROUP",
            1009 => "NO_MESSAGE",
            1010 => "NOT_PARTITION_OWNER",
            1011 => "INVALID_NAME",
            1012 => "AUTH_REQUIRED",
            1013 => "AUTH_FAILED",
            1014 => "FORBIDDEN",
            1015 => "DISK_FULL",
            1016 => "NOT_PRIMARY",
            1017 => "QUOTA_EXCEEDED",
            _ => "UNKNOWN",
        }
    }
}
