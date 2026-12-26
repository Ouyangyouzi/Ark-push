use std::fmt;
use std::future::Future;
use std::sync::OnceLock;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio::time::sleep;

/// 全局云盘请求节流：所有 Ark 发起的云目录/API 请求共用同一把锁并保持最小间隔，
/// 避免多账号/多任务/搜索扫描同时打满 115 或其他网盘的接口触发风控。
const DEFAULT_INTERVAL_MS: u64 = 700;
const MIN_INTERVAL_MS: u64 = 200;
const MAX_INTERVAL_MS: u64 = 60_000;
const MAX_RISK_STRIKES: u32 = 4;
const RISK_DECAY_SECS: u64 = 15 * 60;

tokio::task_local! {
    /// 交互式 HTTP 请求的时间预算截止点。后台任务（tokio::spawn 出来的离线推送/同步）
    /// 不会继承这个 task-local，因此仍可等待完整冷却；只有前端同步请求会被限制，
    /// 避免反向代理 60 秒超时返回 504。
    static REQUEST_DEADLINE: Option<Instant>;
}

#[derive(Default)]
struct Gate {
    last: Option<Instant>,
    penalty_until: Option<Instant>,
    strikes: u32,
    last_risk_at: Option<Instant>,
}

/// 等待云盘请求槽位被时间预算拒绝时返回给调用方的信息。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GuardBusy {
    /// 距离下一个可用槽位还需要等待的毫秒数。
    pub retry_after_ms: u64,
    /// 风控冷却剩余毫秒数（没有冷却时为 0）。
    pub penalty_remaining_ms: u64,
    /// 是否因为交互请求时间预算不足而被拒绝。
    pub deadline_limited: bool,
}

impl fmt::Display for GuardBusy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let secs = ((self.retry_after_ms.max(self.penalty_remaining_ms) as f64) / 1000.0)
            .ceil() as u64;
        if self.penalty_remaining_ms > 0 {
            write!(f, "云盘防风控冷却中，请 {} 秒后重试", secs.max(1))
        } else if self.deadline_limited {
            write!(f, "云盘接口繁忙（防风控排队中），请稍后重试")
        } else {
            write!(f, "云盘接口繁忙，请稍后重试")
        }
    }
}

impl std::error::Error for GuardBusy {}

/// 当前风控/节流状态快照，随搜索等接口返回给前端用于展示和退避。
#[derive(Debug, Clone, Copy, Default)]
pub struct GuardSnapshot {
    pub penalty_remaining_ms: u64,
    pub retry_after_ms: u64,
    pub strikes: u32,
    pub min_interval_ms: u64,
}

impl GuardSnapshot {
    pub fn is_risk_controlled(&self) -> bool {
        self.penalty_remaining_ms > 0
    }
}

static CLOUD_GATE: OnceLock<Mutex<Gate>> = OnceLock::new();

fn gate() -> &'static Mutex<Gate> {
    CLOUD_GATE.get_or_init(|| Mutex::new(Gate::default()))
}

fn base_interval_ms() -> u64 {
    std::env::var("CLOUD_API_MIN_INTERVAL_MS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_INTERVAL_MS)
        .clamp(MIN_INTERVAL_MS, MAX_INTERVAL_MS)
}

fn jitter_ms(base: u64) -> u64 {
    let jitter = base / 4;
    if jitter == 0 {
        0
    } else {
        rand::RngCore::next_u64(&mut rand::thread_rng()) % (jitter + 1)
    }
}

fn decayed_strikes(strikes: u32, last_risk_at: Option<Instant>, now: Instant) -> u32 {
    match last_risk_at {
        Some(t) if now.saturating_duration_since(t) <= Duration::from_secs(RISK_DECAY_SECS) => {
            strikes
        }
        _ => 0,
    }
}

fn risk_cooldown_ms(base_ms: u64, strikes: u32) -> u64 {
    let strike = strikes.clamp(1, MAX_RISK_STRIKES);
    let first = base_ms.saturating_mul(4).max(15_000);
    first
        .saturating_mul(1u64 << (strike - 1))
        .clamp(15_000, 10 * 60_000)
}

/// 计算从 `now` 起还要等多久才能拿到下一个云盘请求槽位。
/// `penalty_until` 早于 `now` 时视为已过期。
fn compute_slot_wait(
    now: Instant,
    last: Option<Instant>,
    penalty_until: Option<Instant>,
    gap: Duration,
) -> (Duration, Duration) {
    let penalty_rem = penalty_until
        .map(|until| until.saturating_duration_since(now))
        .unwrap_or_default();
    let mut slot = now + penalty_rem;
    if let Some(prev) = last {
        let target = prev + gap;
        if target > slot {
            slot = target;
        }
    }
    (slot.saturating_duration_since(now), penalty_rem)
}

/// 识别 HTTP 状态或响应正文中的限流/风控信号。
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

async fn wait_slot_inner() -> Result<(), GuardBusy> {
    let deadline = REQUEST_DEADLINE.try_with(|d| *d).ok().flatten();
    let base = base_interval_ms();
    let gap = Duration::from_millis(base + jitter_ms(base));
    let gate = gate();
    let mut state = gate.lock().await;
    let now = Instant::now();
    state.strikes = decayed_strikes(state.strikes, state.last_risk_at, now);
    if state.strikes == 0 {
        state.last_risk_at = None;
        state.penalty_until = None;
    }
    let penalty_until = state.penalty_until.filter(|until| *until > now);
    if state.penalty_until.is_some() && penalty_until.is_none() {
        state.penalty_until = None;
    }
    let (wait, penalty_rem) = compute_slot_wait(now, state.last, penalty_until, gap);
    if let Some(deadline) = deadline {
        if now + wait > deadline {
            let retry_after_ms = wait.as_millis().min(u64::MAX as u128) as u64;
            let penalty_remaining_ms = penalty_rem.as_millis().min(u64::MAX as u128) as u64;
            let limited = penalty_remaining_ms > 0 || wait > gap;
            return Err(GuardBusy {
                retry_after_ms: retry_after_ms.max(1),
                penalty_remaining_ms,
                deadline_limited: limited,
            });
        }
    }
    // 采用“预约槽位”的方式：先在锁内占住下一个时间点，再释放锁去等待。
    // 这样等待期间不会堵住其他请求，同时后续请求会自动排到更后的槽位，保持节流间隔。
    state.last = Some(now + wait);
    drop(state);
    if !wait.is_zero() {
        sleep(wait).await;
    }
    Ok(())
}

/// 等待一个云盘请求槽位。若当前位于交互式请求预算内且等待会超出预算，
/// 立即返回 `Err(GuardBusy)`，由调用方转换成友好错误，避免挂到反向代理超时。
pub async fn wait_slot() -> Result<(), GuardBusy> {
    wait_slot_inner().await
}

/// 读取当前风控冷却与节流状态。
pub async fn snapshot() -> GuardSnapshot {
    let base = base_interval_ms();
    let gate = gate();
    let mut state = gate.lock().await;
    let now = Instant::now();
    state.strikes = decayed_strikes(state.strikes, state.last_risk_at, now);
    if state.strikes == 0 {
        state.last_risk_at = None;
        state.penalty_until = None;
    }
    let penalty_remaining_ms = state
        .penalty_until
        .map(|until| until.saturating_duration_since(now))
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64;
    let retry_after_ms = if penalty_remaining_ms > 0 {
        penalty_remaining_ms
    } else if let Some(last) = state.last {
        (last + Duration::from_millis(base))
            .saturating_duration_since(now)
            .as_millis()
            .min(u64::MAX as u128) as u64
    } else {
        0
    };
    GuardSnapshot {
        penalty_remaining_ms,
        retry_after_ms,
        strikes: state.strikes,
        min_interval_ms: base,
    }
}

/// 调用方在收到疑似风控/限流响应时上报，触发全局指数冷却，冷却期间所有云盘请求都会等待。
pub async fn report_risk(reason: &str) {
    let base = base_interval_ms();
    let gate = gate();
    let mut state = gate.lock().await;
    let now = Instant::now();
    state.strikes = decayed_strikes(state.strikes, state.last_risk_at, now)
        .saturating_add(1)
        .min(MAX_RISK_STRIKES);
    state.last_risk_at = Some(now);
    let cooldown = Duration::from_millis(risk_cooldown_ms(base, state.strikes));
    let until = now + cooldown;
    if state.penalty_until.map(|u| u < until).unwrap_or(true) {
        state.penalty_until = Some(until);
    }
    let strikes = state.strikes;
    drop(state);
    tracing::warn!(
        reason = %reason,
        strikes,
        cooldown_ms = cooldown.as_millis() as u64,
        "云盘接口疑似触发风控/限流，进入全局冷却"
    );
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

    #[test]
    fn cooldown_grows_with_strikes_and_is_clamped() {
        assert_eq!(risk_cooldown_ms(2000, 1), 15_000);
        assert_eq!(risk_cooldown_ms(2000, 2), 30_000);
        assert_eq!(risk_cooldown_ms(2000, 3), 60_000);
        assert_eq!(risk_cooldown_ms(2000, 4), 120_000);
        assert_eq!(risk_cooldown_ms(60_000, 4), 600_000);
    }

    #[test]
    fn strikes_decay_after_quiet_window() {
        let now = Instant::now();
        let recent = now - Duration::from_secs(60);
        let old = now - Duration::from_secs(RISK_DECAY_SECS + 1);
        assert_eq!(decayed_strikes(3, Some(recent), now), 3);
        assert_eq!(decayed_strikes(3, Some(old), now), 0);
        assert_eq!(decayed_strikes(3, None, now), 0);
    }

    #[test]
    fn slot_wait_respects_penalty_spacing_and_expiry() {
        let now = Instant::now();
        let gap = Duration::from_millis(700);
        let (wait, penalty) = compute_slot_wait(now, None, None, gap);
        assert_eq!(wait, Duration::ZERO);
        assert_eq!(penalty, Duration::ZERO);

        let (wait, _) = compute_slot_wait(
            now,
            Some(now - Duration::from_millis(200)),
            None,
            gap,
        );
        assert_eq!(wait, Duration::from_millis(500));

        let penalty_until = now + Duration::from_secs(20);
        let (wait, penalty_rem) =
            compute_slot_wait(now, Some(now + Duration::from_secs(5)), Some(penalty_until), gap);
        assert_eq!(penalty_rem, Duration::from_secs(20));
        assert_eq!(wait, Duration::from_secs(20));

        let expired = now - Duration::from_secs(1);
        let (wait, penalty_rem) = compute_slot_wait(now, None, Some(expired), gap);
        assert_eq!(wait, Duration::ZERO);
        assert_eq!(penalty_rem, Duration::ZERO);
    }

    #[test]
    fn guard_busy_message_mentions_cooldown_seconds() {
        let busy = GuardBusy {
            retry_after_ms: 15_000,
            penalty_remaining_ms: 15_000,
            deadline_limited: true,
        };
        assert!(busy.to_string().contains("15"));
        let busy = GuardBusy {
            retry_after_ms: 800,
            penalty_remaining_ms: 0,
            deadline_limited: false,
        };
        assert!(busy.to_string().contains("繁忙"));
    }
}
