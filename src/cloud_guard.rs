//! 云盘接口防风控策略：不再使用全局请求排队 / 冷却机制。
//!
//! 历史版本用 `wait_slot()` 给所有云盘请求排队、并在疑似风控时进入全局指数冷却，
//! 结果导致前端搜索/匹配频繁等待或被 35 秒交互预算截断，反而更容易出问题。
//! 现在改为完全依赖 `api_cache` 的 TTL + 单飞（singleflight）+ 过期兜底来减少
//! 实际打到网盘的接口次数，请求本身即发即走，不做任何排队或冷却。
//!
//! 这里仅保留兼容接口与请求时间预算（`with_deadline` / `deadline_remaining`）
//! 以及纯函数 `risk_signal`（识别上游返回的风控文本，便于保留原始错误信息）。

use std::future::Future;
use std::time::{Duration, Instant};

tokio::task_local! {
    /// 交互式 HTTP 请求的时间预算截止点，用于防止单个上游请求挂死到反向代理 504。
    /// 这只限制单次请求的网络超时，不是排队等待。
    static REQUEST_DEADLINE: Option<Instant>;
}

/// 兼容旧调用点的排队拒绝类型；当前无排队，永远不会构造出实例。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GuardBusy {
    pub retry_after_ms: u64,
    pub penalty_remaining_ms: u64,
    pub deadline_limited: bool,
}

impl std::fmt::Display for GuardBusy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "云盘接口繁忙，请稍后重试")
    }
}

impl std::error::Error for GuardBusy {}

/// 风控状态快照；无排队无冷却，字段全为 0 / false，供前端状态展示兼容。
#[derive(Debug, Clone, Copy, Default)]
pub struct GuardSnapshot {
    pub penalty_remaining_ms: u64,
    pub retry_after_ms: u64,
    pub strikes: u32,
    pub min_interval_ms: u64,
}

impl GuardSnapshot {
    pub fn is_risk_controlled(&self) -> bool {
        false
    }
}

/// 识别 HTTP 状态或响应正文中的限流/风控信号（纯检测，不触发全局冷却）。
pub fn risk_signal(status: u16, body: &str) -> bool {
    if matches!(status, 429 | 503 | 520 | 521 | 522 | 523 | 524) {
        return true;
    }
    let lower = body.to_ascii_lowercase();
    const NEEDLES: &[&str] = &[
        "频繁",
        "风控",
        "限流",
        "安全验证",
        "验证码",
        "操作过快",
        "账号异常",
        "存在异常",
        "访问受限",
        "操作受限",
        "封禁",
        "冻结",
        "系统繁忙",
        "稍后再试",
        "请稍后重试",
        "too many requests",
        "rate limit",
        "rate_limit",
        "risk control",
        "captcha",
        "suspended",
        "blocked",
        "unusual activity",
    ];
    NEEDLES
        .iter()
        .any(|needle| body.contains(needle) || lower.contains(needle))
}

/// 给一段异步逻辑设置交互请求截止点。嵌套调用时内层截止点覆盖外层。
pub async fn with_deadline<F: Future>(deadline: Instant, fut: F) -> F::Output {
    REQUEST_DEADLINE.scope(Some(deadline), fut).await
}

/// 当前 task-local 截止点剩余时间；没有设置预算时返回 None。
pub fn deadline_remaining() -> Option<Duration> {
    REQUEST_DEADLINE
        .try_with(|d| *d)
        .ok()
        .flatten()
        .map(|deadline| deadline.saturating_duration_since(Instant::now()))
}

/// 兼容旧调用点：立即返回，不排队、不等待、不冷却。
pub async fn wait_slot() -> Result<(), GuardBusy> {
    Ok(())
}

/// 兼容旧调用点：始终返回无风控状态。
pub async fn snapshot() -> GuardSnapshot {
    GuardSnapshot::default()
}

/// 兼容旧调用点：仅记录日志，不再触发全局降速或冷却。
pub async fn report_risk(reason: &str) {
    tracing::debug!(reason = %reason, "上游返回疑似限流/风控信号（仅记录，不排队不冷却）");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn risk_signal_detects_limits_and_ignores_normal_errors() {
        assert!(risk_signal(429, ""));
        assert!(risk_signal(200, "操作频繁，请稍后再试"));
        assert!(risk_signal(200, "您的账号存在异常，请完成安全验证"));
        assert!(risk_signal(200, "too many requests"));
        assert!(risk_signal(503, "upstream unavailable"));
        assert!(!risk_signal(200, "文件不存在"));
        assert!(!risk_signal(400, "invalid cookie"));
    }

    #[tokio::test]
    async fn no_queue_no_cooldown() {
        assert!(wait_slot().await.is_ok());
        let snap = snapshot().await;
        assert!(!snap.is_risk_controlled());
        assert_eq!(snap.penalty_remaining_ms, 0);
        assert_eq!(snap.retry_after_ms, 0);
        report_risk("test").await;
        assert!(wait_slot().await.is_ok());
        assert!(!snapshot().await.is_risk_controlled());
    }
}
