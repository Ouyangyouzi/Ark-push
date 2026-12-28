//! 统一的接口结果缓存：搜索/匹配这类「读多写少、上游昂贵、易触发风控」的请求走
//! 内存 TTL + 单飞（同一 key 并发只放行一个计算），失败时优先返回过期结果并标记
//! `stale`，而不是把上游超时原样抛给前端（前端会看到 HTTP 504）。

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use serde_json::Value;

const MAX_ENTRIES: usize = 4096;

/// 缓存策略：命中 TTL、空结果 TTL、错误结果 TTL、过期兜底窗口、单次计算上限。
#[derive(Debug, Clone)]
pub struct CachePolicy {
    /// 有有效结果的缓存命中时间。
    pub hit_ttl: Duration,
    /// 结果为空（无条目且无错误）的缓存时间。
    pub empty_ttl: Duration,
    /// 结果带 errors / ok:false 的缓存时间。
    pub error_ttl: Duration,
    /// 计算失败时，多久以内的旧结果仍可作为过期兜底返回。
    pub stale_window: Duration,
    /// 单次计算（上游调用）的整体超时。
    pub compute_timeout: Duration,
}

impl Default for CachePolicy {
    fn default() -> Self {
        CachePolicy {
            hit_ttl: Duration::from_secs(600),
            empty_ttl: Duration::from_secs(180),
            error_ttl: Duration::from_secs(120),
            stale_window: Duration::from_secs(600),
            compute_timeout: Duration::from_secs(30),
        }
    }
}

/// 一次缓存查询的输入。
#[derive(Debug, Clone)]
pub struct CacheRequest {
    /// 缓存键，必须包含所有影响结果的维度（账号、关键字、scope、路径等）。
    pub key: String,
    /// 强制刷新：跳过缓存直接计算，不写入新条目。
    pub fresh: bool,
    pub policy: CachePolicy,
    /// 计算超时未完成时返回的兜底值（通常是 HTTP 200 的友好错误响应）。
    pub timeout_value: Value,
}

#[derive(Debug, Clone)]
struct Entry {
    body: Value,
    created_at: Instant,
    /// 该条目的生命周期截止时刻；超过后可作为 stale 兜底，命中不再返回。
    fresh_until: Instant,
    /// 过期兜底截止时刻。
    stale_until: Instant,
}

#[derive(Debug, Default)]
struct Store {
    entries: HashMap<String, Entry>,
    in_flight: HashMap<String, Arc<tokio::sync::Mutex<()>>>,
}

/// 全局共享的接口缓存，挂在 `AppState` 上。
#[derive(Default)]
pub struct ApiCache {
    store: Mutex<Store>,
}

#[derive(Debug, Clone, Copy)]
pub struct CacheOutcome {
    /// 是否命中缓存（含 stale 兜底）。
    pub cached: bool,
    /// 是否为过期兜底结果。
    pub stale: bool,
    /// 缓存条目年龄（秒）。
    pub age_secs: u64,
}

pub struct CachedResult {
    pub body: Value,
    pub outcome: CacheOutcome,
}

impl ApiCache {
    pub fn new() -> Self {
        Self::default()
    }

    /// 只读查询（含过期兜底），不触发计算。用于「同一番号第二次匹配直接走缓存」。
    pub fn get(&self, key: &str) -> Option<CachedResult> {
        let now = Instant::now();
        let mut store = self.store.lock();
        Self::lookup(&mut store, key, now).map(|(body, outcome)| CachedResult { body, outcome })
    }

    /// 把已计算出的有效结果同时写入另一个缓存键（例如忽略演员提示的番号主键）。
    pub fn remember(&self, key: &str, body: &Value, policy: &CachePolicy) {
        let now = Instant::now();
        let (fresh_until, stale_until) = Self::classify_ttl(body, policy, now);
        let mut store = self.store.lock();
        store.entries.insert(
            key.to_string(),
            Entry::new(body.clone(), now, fresh_until, stale_until),
        );
        Self::prune(&mut store, now);
    }

    fn classify_ttl(body: &Value, policy: &CachePolicy, now: Instant) -> (Instant, Instant) {
        let has_items = body
            .get("items")
            .and_then(|items| items.as_array())
            .map(|items| !items.is_empty())
            .unwrap_or(false);
        let error_text = body
            .get("errors")
            .and_then(|errors| errors.as_array())
            .map(|errors| {
                errors
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .unwrap_or_default();
        let has_errors = !error_text.is_empty();
        let failed = body.get("ok").and_then(|ok| ok.as_bool()) == Some(false);
        let busy = ["防风控", "繁忙", "超时", "429", "rate limit", "too many",
            "net-search plugin unavailable", "plugin unavailable", "插件不可用"]
            .iter()
            .any(|needle| error_text.to_lowercase().contains(needle));
        let soft_ttl = if busy {
            // 风控/排队/插件暂不可用类错误只短暂缓存，冷却结束后立刻允许重试，
            // 避免把「115 搜索插件暂时不可用」锁死两分钟导致明明网盘里有文件却搜不到。
            policy.error_ttl.min(Duration::from_secs(15))
        } else if failed || (has_errors && !has_items) {
            policy.error_ttl
        } else if has_items {
            policy.hit_ttl
        } else {
            policy.empty_ttl
        };
        let fresh_until = now + soft_ttl;
        let stale_until = now + soft_ttl.max(policy.stale_window);
        (fresh_until, stale_until)
    }

    fn prune(store: &mut Store, now: Instant) {
        store.entries.retain(|_, entry| entry.stale_until > now);
        if store.entries.len() > MAX_ENTRIES {
            let mut by_age: Vec<(Instant, String)> = store
                .entries
                .iter()
                .map(|(k, entry)| (entry.created_at, k.clone()))
                .collect();
            by_age.sort_by_key(|(created, _)| *created);
            let remove_count = store.entries.len().saturating_sub(MAX_ENTRIES);
            for (_, key) in by_age.into_iter().take(remove_count) {
                store.entries.remove(&key);
            }
        }
    }

    fn lookup(store: &mut Store, key: &str, now: Instant) -> Option<(Value, CacheOutcome)> {
        let entry = store.entries.get(key).cloned()?;
        let age = now.saturating_duration_since(entry.created_at).as_secs();
        if entry.fresh_until > now {
            return Some((
                entry.body,
                CacheOutcome { cached: true, stale: false, age_secs: age },
            ));
        }
        if entry.stale_until > now {
            let mut body = entry.body.clone();
            // 过期兜底时，如果旧结果有有效条目，剔除错误字段以免前端把过期错误展示成失败。
            if body
                .get("items")
                .and_then(|items| items.as_array())
                .map(|items| !items.is_empty())
                .unwrap_or(false)
            {
                if let Some(errors) = body.get_mut("errors") {
                    *errors = Value::Array(Vec::new());
                }
                body["stale"] = Value::Bool(true);
            }
            return Some((
                body,
                CacheOutcome { cached: true, stale: true, age_secs: age },
            ));
        }
        None
    }

    /// 执行一次缓存查询：命中返回缓存，未命中用 `compute` 计算并写回。
    /// 计算整体受 `policy.compute_timeout` 约束；超时则尝试返回过期兜底，
    /// 否则返回 `timeout_value`，避免把慢上游的 504 透传给前端。
    pub async fn run<F, Fut>(
        &self,
        req: CacheRequest,
        compute: F,
    ) -> Result<CachedResult, Value>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Value>,
    {
        let CacheRequest {
            key,
            fresh,
            policy,
            timeout_value,
        } = req;
        let now = Instant::now();
        // 整个请求（等单飞锁 + 上游计算）共享同一个截止时刻，保证总耗时不超过
        // compute_timeout，不会出现“等锁 30s 再算 30s”把反代拖成 504。
        let deadline = now + policy.compute_timeout;

        if !fresh {
            {
                let mut store = self.store.lock();
                if let Some((body, outcome)) = Self::lookup(&mut store, &key, now) {
                    return Ok(CachedResult { body, outcome });
                }
            }
        }

        // 单飞：同 key 并发请求只放行一个上游计算，其余等待锁结果。
        let flight: Arc<tokio::sync::Mutex<()>> = {
            let mut store = self.store.lock();
            Self::prune(&mut store, now);
            store
                .in_flight
                .entry(key.clone())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
                .clone()
        };
        let _guard = match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline),flight.lock()).await {
            Ok(guard) => guard,
            Err(_) => {
                // 等锁超时：能拿到过期兜底就给兜底，否则返回友好超时值。
                let mut store = self.store.lock();
                if let Some((body, outcome)) = Self::lookup(&mut store, &key, Instant::now()) {
                    return Ok(CachedResult { body, outcome });
                }
                return Err(timeout_value);
            }
        };

        // 等锁期间可能已有别的请求写入了缓存，再查一次。
        if !fresh {
            let mut store = self.store.lock();
            if let Some((body, outcome)) = Self::lookup(&mut store, &key, Instant::now()) {
                return Ok(CachedResult { body, outcome });
            }
        }

        let compute_body = tokio::time::timeout_at(tokio::time::Instant::from_std(deadline),compute()).await;

        match compute_body {
            Ok(body) => {
                let computed_at = Instant::now();
                let (fresh_until, stale_until) = Self::classify_ttl(&body, &policy, computed_at);
                let entry = Entry::new(body.clone(), computed_at, fresh_until, stale_until);
                {
                    let mut store = self.store.lock();
                    store.entries.insert(key.clone(), entry);
                    if store
                        .in_flight
                        .get(&key)
                        .map(|cur| Arc::ptr_eq(cur, &flight))
                        .unwrap_or(false)
                    {
                        store.in_flight.remove(&key);
                    }
                }
                Ok(CachedResult {
                    body,
                    outcome: CacheOutcome { cached: false, stale: false, age_secs: 0 },
                })
            }
            Err(_elapsed) => {
                // 计算超时：优先返回过期兜底，否则写入一个短 TTL 的超时占位并返回
                // 调用方给的友好错误；单飞中的同 key 请求直接复用它，不会继续叠加重算。
                let mut store = self.store.lock();
                if let Some((body, outcome)) = Self::lookup(&mut store, &key, Instant::now()) {
                    if store
                        .in_flight
                        .get(&key)
                        .map(|cur| Arc::ptr_eq(cur, &flight))
                        .unwrap_or(false)
                    {
                        store.in_flight.remove(&key);
                    }
                    return Ok(CachedResult { body, outcome });
                }
                let computed_at = Instant::now();
                let fresh_until = computed_at + policy.error_ttl.min(Duration::from_secs(10));
                let stale_until = computed_at + policy.stale_window;
                store.entries.insert(
                    key.clone(),
                    Entry::new(timeout_value.clone(), computed_at, fresh_until, stale_until),
                );
                if store
                    .in_flight
                    .get(&key)
                    .map(|cur| Arc::ptr_eq(cur, &flight))
                    .unwrap_or(false)
                {
                    store.in_flight.remove(&key);
                }
                drop(store);
                Err(timeout_value)
            }
        }
    }
}

impl Entry {
    fn new(body: Value, created_at: Instant, fresh_until: Instant, stale_until: Instant) -> Self {
        Entry {
            body,
            created_at,
            fresh_until,
            stale_until,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn caches_hits_and_misses() {
        let cache = ApiCache::new();
        let policy = CachePolicy {
            hit_ttl: Duration::from_secs(60),
            ..Default::default()
        };
        let mut calls = 0;
        let run = cache.run(
            CacheRequest {
                key: "k".into(),
                fresh: false,
                policy: policy.clone(),
                timeout_value: json!({"ok": false, "error": "timeout"}),
            },
            || {
                calls += 1;
                async move { json!({"ok": true, "items": [1, 2]}) }
            },
        ).await.unwrap();
        assert!(!run.outcome.cached);
        let run = cache.run(
            CacheRequest {
                key: "k".into(),
                fresh: false,
                policy,
                timeout_value: json!({"ok": false, "error": "timeout"}),
            },
            || async move {
                calls += 1;
                json!({"ok": true, "items": []})
            },
        ).await.unwrap();
        assert!(run.outcome.cached);
        assert_eq!(calls, 1);
    }

    #[test]
    fn remember_positive_result_for_shared_key() {
        let cache = ApiCache::new();
        let policy = CachePolicy::default();
        let body = json!({"ok": true, "items": [{"id": "1"}]});
        cache.remember("ark_match:code=TEST", &body, &policy);
        let hit = cache.get("ark_match:code=TEST").expect("shared match cache hit");
        assert!(hit.outcome.cached);
        assert_eq!(hit.body["items"][0]["id"], "1");
    }

    #[tokio::test]
    async fn fresh_bypasses_cache() {
        let cache = ApiCache::new();
        let policy = CachePolicy::default();
        let mut calls = 0;
        let _ = cache
            .run(
                CacheRequest {
                    key: "k".into(),
                    fresh: false,
                    policy: policy.clone(),
                    timeout_value: json!({"ok": false}),
                },
                || {
                    calls += 1;
                    async move { json!({"ok": true, "items": [1]}) }
                },
            )
            .await
            .unwrap();
        cache
            .run(
                CacheRequest {
                    key: "k".into(),
                    fresh: true,
                    policy,
                    timeout_value: json!({"ok": false}),
                },
                || {
                    calls += 1;
                    async move { json!({"ok": true, "items": [2]}) }
                },
            )
            .await
            .unwrap();
        assert_eq!(calls, 2);
    }
}
