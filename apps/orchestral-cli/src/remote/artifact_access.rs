//! Ephemeral display links shared by a router's session snapshots and SSE.
//! Submission and provider access always resolve through the original store.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::HeaderMap;
use chrono::Utc;
use futures_util::future::join_all;
use orchestral_core::agent_protocol::wire::ArtifactRefWithDigest;
use orchestral_core::io::{ArtifactResolver, ResolvedArtifact};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::{watch, Semaphore};
use tokio::time::{timeout, timeout_at, Instant};

const MAX_ENTRIES: usize = 256;
const MAX_AGE: Duration = Duration::from_secs(600);
const RESOLVE_TIMEOUT: Duration = Duration::from_secs(5);
const PARALLELISM: usize = 4;

type Key = (String, String);
type Preview = watch::Receiver<Option<Arc<ResolvedArtifact>>>;

#[derive(Clone)]
pub(super) struct PreviewCache(Option<Arc<Store>>);

struct Store {
    resolver: Arc<dyn ArtifactResolver>,
    entries: Mutex<BTreeMap<Key, Entry>>,
    slots: Arc<Semaphore>,
}

struct Entry {
    started: Instant,
    preview: Preview,
}

impl Entry {
    fn reusable(&self) -> bool {
        match self.preview.borrow().as_ref() {
            Some(result) => {
                self.started.elapsed() < MAX_AGE
                    && result
                        .expires_at
                        .is_none_or(|expires| expires > Utc::now() + chrono::Duration::seconds(30))
            }
            // A closed channel without a result means the lookup failed.
            None => self.preview.has_changed().is_ok(),
        }
    }
}

#[derive(Default)]
pub(super) struct PreviewStats {
    pub count: usize,
    pub hits: usize,
    pub fallback: usize,
}

pub(super) fn preview_budget(headers: &HeaderMap) -> Duration {
    // Only clients that can use authenticated same-origin downloads should
    // receive a short deadline. Direct-link clients keep the full lookup window.
    if headers
        .get("x-orchestral-attachment-fallback")
        .is_some_and(|v| v == "same-origin")
    {
        Duration::from_millis(250)
    } else {
        RESOLVE_TIMEOUT
    }
}

impl PreviewCache {
    pub(super) fn new(resolver: Option<Arc<dyn ArtifactResolver>>) -> Self {
        Self(resolver.map(|resolver| {
            Arc::new(Store {
                resolver,
                entries: Mutex::default(),
                slots: Arc::new(Semaphore::new(PARALLELISM)),
            })
        }))
    }

    pub(super) async fn enrich(&self, payload: &mut Value, budget: Duration) -> PreviewStats {
        let mut stats = PreviewStats::default();
        let Some(store) = &self.0 else {
            return stats;
        };
        // One deadline for the entire response, including time in the queue.
        let deadline = Instant::now() + budget;
        let mut targets = BTreeMap::new();
        collect_targets(payload, &mut targets);
        stats.count = targets.len();
        let pending = targets.into_iter().map(|(key, (artifact, objects))| {
            let preview = store.lookup(key, artifact, &mut stats);
            async move {
                let Some(mut preview) = preview else {
                    return false;
                };
                let Ok(Ok(value)) = timeout_at(deadline, preview.wait_for(Option::is_some)).await
                else {
                    return false;
                };
                let Some(resolved) = value.as_ref() else {
                    return false;
                };
                if resolved
                    .expires_at
                    .is_some_and(|expires| expires <= Utc::now())
                {
                    return false;
                }
                let access = json!({
                    "uri": resolved.uri,
                    "file_name": resolved.file_name,
                    "media_type": resolved.media_type,
                    "byte_size": resolved.byte_size,
                    "expires_at": resolved.expires_at,
                });
                for object in objects {
                    object.insert("access".to_owned(), access.clone());
                }
                true
            }
        });
        stats.fallback = join_all(pending).await.into_iter().filter(|ok| !ok).count();
        stats
    }
}

impl Store {
    fn lookup(
        &self,
        key: Key,
        artifact: ArtifactRefWithDigest,
        stats: &mut PreviewStats,
    ) -> Option<Preview> {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = entries.get(&key) {
            if entry.reusable() {
                stats.hits += 1;
                return Some(entry.preview.clone());
            }
            entries.remove(&key);
        }
        if entries.len() == MAX_ENTRIES {
            // Never evict work in flight. Bound queued tasks as well as links.
            let oldest = entries
                .iter()
                .filter(|(_, e)| e.preview.has_changed().is_err())
                .min_by_key(|(_, e)| e.started)
                .map(|(key, _)| key.clone())?;
            entries.remove(&oldest);
        }
        let (sender, preview) = watch::channel(None);
        entries.insert(
            key,
            Entry {
                started: Instant::now(),
                preview: preview.clone(),
            },
        );
        drop(entries);
        let slots = self.slots.clone();
        let resolver = self.resolver.clone();
        // A fast navigation or a short mobile deadline must not cancel another
        // reader's lookup or cause the next refresh to start it all over again.
        tokio::spawn(async move {
            let lookup = async {
                let _permit = slots.acquire().await.ok()?;
                let resolved = resolver.resolve(&artifact).await.ok()?;
                (resolved.artifact == artifact).then_some(resolved)
            };
            match timeout(RESOLVE_TIMEOUT, lookup).await {
                Ok(Some(resolved)) => {
                    sender.send_replace(Some(Arc::new(resolved)));
                }
                Ok(None) => tracing::warn!("session attachment lookup failed"),
                Err(_) => tracing::warn!("session attachment lookup timed out"),
            }
        });
        Some(preview)
    }
}

type Targets<'a> = BTreeMap<
    Key,
    (
        ArtifactRefWithDigest,
        Vec<&'a mut serde_json::Map<String, Value>>,
    ),
>;

// Collect only validated Artifact content objects. Holding the destinations
// lets us inject links in one traversal without matching unrelated JSON fields.
fn collect_targets<'a>(value: &'a mut Value, targets: &mut Targets<'a>) {
    match value {
        Value::Array(values) => {
            for value in values {
                collect_targets(value, targets);
            }
        }
        Value::Object(object) => {
            if let Some(body) = object
                .get("body")
                .filter(|b| b.get("kind").and_then(Value::as_str) == Some("artifact"))
            {
                if let Some(artifact) = body
                    .get("value")
                    .and_then(|v| ArtifactRefWithDigest::deserialize(v).ok())
                    .filter(|a| a.validate_integrity().is_ok())
                {
                    let key = (
                        artifact.artifact_ref.to_string(),
                        artifact.digest.to_string(),
                    );
                    targets
                        .entry(key)
                        .or_insert_with(|| (artifact, vec![]))
                        .1
                        .push(object);
                    return;
                }
            }
            for value in object.values_mut() {
                collect_targets(value, targets);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use orchestral_core::io::ArtifactResolveError;

    use super::*;

    #[derive(Default)]
    struct Resolver {
        calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl ArtifactResolver for Resolver {
        async fn resolve(
            &self,
            artifact: &ArtifactRefWithDigest,
        ) -> Result<ResolvedArtifact, ArtifactResolveError> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(350)).await;
            let mut identity = artifact.clone();
            let expires_at = match artifact.artifact_ref.as_str() {
                "unavailable" if call == 0 => {
                    return Err(ArtifactResolveError::Unavailable("offline".into()))
                }
                "expired" => Some(Utc::now() - chrono::Duration::seconds(1)),
                "short" => Some(Utc::now() + chrono::Duration::seconds(10)),
                "wrong" => {
                    identity.digest =
                        orchestral_core::agent_protocol::wire::Digest::sha256(b"wrong");
                    None
                }
                "stalled" => std::future::pending().await,
                _ => None,
            };
            Ok(ResolvedArtifact {
                artifact: identity,
                uri: format!("https://example.test/{call}"),
                file_name: None,
                media_type: "image/png".into(),
                byte_size: 42,
                expires_at,
            })
        }
    }

    fn content(reference: &str) -> Value {
        json!({"body": {"kind": "artifact", "value": {"artifact_ref": reference, "digest": "a".repeat(64)}}})
    }

    fn fixture() -> (Arc<Resolver>, PreviewCache) {
        let resolver = Arc::new(Resolver::default());
        (resolver.clone(), PreviewCache::new(Some(resolver)))
    }

    #[tokio::test(start_paused = true)]
    async fn coalesces_snapshot_and_stream_without_crossing_digests_or_content_kinds() {
        let (resolver, cache) = fixture();
        let a = content("one");
        let mut b = a.clone();
        b["body"]["value"]["digest"] = json!("b".repeat(64));
        let mut invalid = a.clone();
        invalid["body"]["value"]["digest"] = json!("invalid");
        let mut inline = a.clone();
        inline["body"]["kind"] = json!("inline");
        let mut snapshot = json!([a, a, b, invalid, inline]);
        let mut change = a.clone();
        let (snapshot_stats, _) = tokio::join!(
            cache.enrich(&mut snapshot, RESOLVE_TIMEOUT),
            cache.enrich(&mut change, RESOLVE_TIMEOUT)
        );
        assert_eq!(snapshot_stats.count, 2);
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 2);
        assert!(change["access"]["uri"].is_string());
        assert_eq!(change, snapshot[0]);
        assert_eq!(snapshot[0], snapshot[1]);
        assert_ne!(snapshot[1]["access"], snapshot[2]["access"]);
        assert_eq!(snapshot[3], invalid);
        assert_eq!(snapshot[4], inline);
        assert_eq!(snapshot[0]["body"], a["body"]);
    }

    #[tokio::test(start_paused = true)]
    async fn mobile_deadline_does_not_cancel_bounded_parallel_warmup() {
        let (resolver, cache) = fixture();
        let mut headers = HeaderMap::new();
        assert_eq!(preview_budget(&headers), RESOLVE_TIMEOUT);
        headers.insert(
            "x-orchestral-attachment-fallback",
            "same-origin".parse().unwrap(),
        );
        let mut items = Value::Array((0..5).map(|i| content(&i.to_string())).collect());
        let original = items.clone();
        let started = Instant::now();
        let stats = cache.enrich(&mut items, preview_budget(&headers)).await;
        assert!(started.elapsed() < Duration::from_millis(350));
        assert_eq!(stats.fallback, 5);
        assert_eq!(items, original);
        assert_eq!(resolver.calls.load(Ordering::SeqCst), PARALLELISM);
        let stats = cache.enrich(&mut items, RESOLVE_TIMEOUT).await;
        assert_eq!((stats.hits, stats.fallback), (5, 0));
        assert!(started.elapsed() < Duration::from_millis(750));
        let mut repeat = original;
        let stats = cache.enrich(&mut repeat, Duration::ZERO).await;
        assert_eq!(stats.hits, 5);
        assert_eq!(items, repeat);
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 5);
    }

    #[tokio::test(start_paused = true)]
    async fn stale_and_invalid_links_are_never_reused() {
        let (resolver, cache) = fixture();
        let mut items = json!([
            content("normal"),
            content("short"),
            content("expired"),
            content("wrong")
        ]);
        let mut repeat = items.clone();
        let stats = cache.enrich(&mut items, RESOLVE_TIMEOUT).await;
        assert_eq!(stats.fallback, 2);
        assert!(items[2].get("access").is_none() && items[3].get("access").is_none());
        let stats = cache.enrich(&mut repeat, RESOLVE_TIMEOUT).await;
        assert_eq!(stats.hits, 1);
        assert_eq!(items[0], repeat[0]);
        assert_ne!(items[1], repeat[1]);
        tokio::time::advance(MAX_AGE).await;
        let mut fresh = content("normal");
        cache.enrich(&mut fresh, RESOLVE_TIMEOUT).await;
        assert_ne!(items[0]["access"], fresh["access"]);
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 8);
    }

    #[tokio::test(start_paused = true)]
    async fn failed_or_timed_out_lookup_can_be_retried_and_plain_text_needs_no_lookup() {
        let (resolver, cache) = fixture();
        let mut text = json!({"body": {"kind": "inline", "value": "hello"}});
        assert_eq!(cache.enrich(&mut text, RESOLVE_TIMEOUT).await.count, 0);
        let mut item = content("unavailable");
        assert_eq!(cache.enrich(&mut item, RESOLVE_TIMEOUT).await.fallback, 1);
        assert_eq!(cache.enrich(&mut item, RESOLVE_TIMEOUT).await.fallback, 0);
        let mut slow = content("stalled");
        for _ in 0..2 {
            let stats = cache
                .enrich(&mut slow, RESOLVE_TIMEOUT + Duration::from_secs(1))
                .await;
            assert_eq!((stats.hits, stats.fallback), (0, 1));
        }
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 4);
    }
}
