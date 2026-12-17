use std::sync::OnceLock;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::Instant;

static CLOUD_GATE: OnceLock<Mutex<Option<Instant>>> = OnceLock::new();

/// 全局云盘请求节流：所有 Ark 发起的云目录/API 请求共用同一把锁并保持最小间隔，
/// 避免多账号/多任务/搜索扫描同时打满 115 或其他网盘的接口触发风控。
pub async fn wait_slot() {
    let base = std::env::var("CLOUD_API_MIN_INTERVAL_MS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(1200)
        .clamp(300, 60_000);
    let jitter = base / 4;
    let extra = if jitter > 0 {
        rand::RngCore::next_u64(&mut rand::thread_rng()) % (jitter + 1)
    } else {
        0
    };
    let gap = Duration::from_millis(base + extra);
    let gate = CLOUD_GATE.get_or_init(|| Mutex::new(None));
    let mut last = gate.lock().await;
    if let Some(prev) = *last {
        let elapsed = prev.elapsed();
        if elapsed < gap {
            tokio::time::sleep(gap - elapsed).await;
        }
    }
    *last = Some(Instant::now());
}
