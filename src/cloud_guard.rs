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

#[derive(Default)]
struct Gate {
    last: Option<Instant>,
    penalty_until: Option<Instant>,
    strikes: u32,
    last_risk_at: Option<Instant>,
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

pub async fn wait_slot() {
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
    if let Some(until) = state.penalty_until.take() {
        let now = Instant::now();
        if until > now {
            sleep(until - now).await;
        }
    }
    let now = Instant::now();
    if let Some(prev) = state.last {
        let target = prev + gap;
        if target > now {
            sleep(target - now).await;
        }
    }
    state.last = Some(Instant::now());
}

/// 当前全局风控冷却剩余毫秒数（0 表示未处于冷却）。
/// 供搜索/目录接口在冷却期间直接跳过实时云盘请求，只返回本地索引，避免继续排队放大风控。
pub async fn cooldown_remaining_ms() -> u64 {
    let gate = gate();
    let mut state = gate.lock().await;
    let now = Instant::now();
    state.strikes = decayed_strikes(state.strikes, state.last_risk_at, now);
    if state.strikes == 0 {
        state.last_risk_at = None;
        state.penalty_until = None;
        return 0;
    }
    state
        .penalty_until
        .and_then(|u| u.checked_duration_since(now))
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

pub async fn in_cooldown() -> bool {
    cooldown_remaining_ms().await > 0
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

    #[tokio::test]
    async fn cooldown_value_is_bounded() {
        let left = cooldown_remaining_ms().await;
        assert!(left <= 10 * 60_000);
        assert_eq!(in_cooldown().await, left > 0);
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
}
