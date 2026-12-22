//! Optional Web Push for Runs started by the authenticated subscriber.
//! Viewing a journal never arms notifications. Subscriptions survive restarts,
//! while in-flight delivery and Run interests are best effort.
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{ensure, Context};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use orchestral_core::agent_protocol::reference::AgentRunStatus;
use orchestral_core::agent_protocol::wire::{AgentRunView, PendingRequestPayload};
use serde::{Deserialize, Serialize};
use web_push_native::{
    jwt_simple::algorithms::{ECDSAP256PublicKeyLike, ES256KeyPair},
    p256::PublicKey,
    WebPushBuilder,
};

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Subscription {
    endpoint: String,
    keys: Keys,
}

#[derive(Clone, Deserialize, Serialize)]
struct Keys {
    p256dh: String,
    auth: String,
}

impl Subscription {
    fn builder(&self) -> anyhow::Result<WebPushBuilder> {
        ensure!(
            self.endpoint.len() <= 2048
                && self.keys.auth.len() <= 32
                && self.keys.p256dh.len() <= 100
        );
        let url = reqwest::Url::parse(&self.endpoint)?;
        ensure!(
            url.scheme() == "https"
                && url.username().is_empty()
                && url.password().is_none()
                && url.port().is_none()
                && url.fragment().is_none()
                && url.as_str() == self.endpoint
                && url.path().len() > 1
                && matches!(
                    url.host_str(),
                    Some(
                        "web.push.apple.com"
                            | "fcm.googleapis.com"
                            | "updates.push.services.mozilla.com"
                    )
                )
        );
        let auth: [u8; 16] = B64
            .decode(&self.keys.auth)?
            .try_into()
            .ok()
            .context("invalid auth length")?;
        Ok(WebPushBuilder::new(
            self.endpoint.parse()?,
            PublicKey::from_sec1_bytes(&B64.decode(&self.keys.p256dh)?)?,
            auth.into(),
        ))
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Saved {
    secret: String,
    subscribers: Vec<(String, Subscription)>,
}

#[derive(Default)]
struct Watch {
    owners: BTreeSet<String>,
    notified: BTreeSet<String>,
}

pub(super) struct PushHub {
    path: Option<PathBuf>,
    saved: Mutex<Saved>,
    watches: Mutex<BTreeMap<String, Watch>>,
}

impl PushHub {
    pub fn open(path: Option<PathBuf>) -> anyhow::Result<Self> {
        let saved = match path.as_deref() {
            Some(path) if path.try_exists()? => {
                serde_json::from_slice::<Saved>(&std::fs::read(path)?)?
            }
            _ => Saved {
                secret: B64.encode(ES256KeyPair::generate().to_bytes()),
                subscribers: Vec::new(),
            },
        };
        ES256KeyPair::from_bytes(&B64.decode(&saved.secret)?)?;
        Ok(Self {
            path,
            saved: Mutex::new(saved),
            watches: Mutex::default(),
        })
    }

    pub fn public_key(&self) -> anyhow::Result<String> {
        let secret = &self.saved.lock().unwrap().secret;
        let pair = ES256KeyPair::from_bytes(&B64.decode(secret)?)?;
        Ok(B64.encode(pair.public_key().public_key().to_bytes_uncompressed()))
    }

    pub fn update(
        &self,
        owner: &str,
        subscription: Option<Subscription>,
        remove: Option<&str>,
    ) -> anyhow::Result<()> {
        let mut saved = self.saved.lock().unwrap();
        let mut next = saved.clone();
        if let Some(sub) = subscription {
            sub.builder()?;
            next.subscribers.retain(|(_, s)| s.endpoint != sub.endpoint);
            ensure!(
                next.subscribers.len() < 128
                    && next
                        .subscribers
                        .iter()
                        .filter(|(id, _)| id == owner)
                        .count()
                        < 10
            );
            next.subscribers.push((owner.to_owned(), sub));
        } else {
            next.subscribers
                .retain(|(id, s)| id != owner || remove.is_some_and(|url| url != s.endpoint));
            if next.subscribers.len() == saved.subscribers.len() {
                return Ok(());
            }
        }
        if let Some(path) = &self.path {
            super::state::persist_private(path, &next)?;
        }
        *saved = next;
        Ok(())
    }

    pub fn watch(&self, run_key: String, owner: String) {
        if self
            .saved
            .lock()
            .unwrap()
            .subscribers
            .iter()
            .any(|(id, _)| id == &owner)
        {
            self.watches
                .lock()
                .unwrap()
                .entry(run_key)
                .or_default()
                .owners
                .insert(owner);
        }
    }

    pub fn forget(&self, key: &str) {
        self.watches.lock().unwrap().remove(key);
    }

    pub fn observe(self: &Arc<Self>, key: &str, connector: Option<&str>, view: &AgentRunView) {
        let mut watches = self.watches.lock().unwrap();
        let Some(watch) = watches.get_mut(key) else {
            return;
        };
        let kind = match view.state.status() {
            AgentRunStatus::Delivered => "done",
            AgentRunStatus::Failed | AgentRunStatus::Incomplete => "failed",
            AgentRunStatus::Waiting => {
                let mut approval = false;
                let mut fresh = false;
                for request in &view.pending_requests {
                    if request.blocking
                        && watch
                            .notified
                            .insert(request.request_id.as_str().to_owned())
                    {
                        approval |=
                            matches!(request.payload, PendingRequestPayload::Approval { .. });
                        fresh = true;
                    }
                }
                if !fresh {
                    return;
                }
                if approval {
                    "approval"
                } else {
                    "input"
                }
            }
            _ => return,
        };
        let owners = watch.owners.clone();
        if view.state.is_terminal() {
            watches.remove(key);
        }
        drop(watches);
        let session = view.execution.session_id.as_str();
        let session = connector.map_or_else(|| session.to_owned(), |c| format!("{c}\0{session}"));
        let body = serde_json::json!({"kind":kind,"session":session}).to_string();
        let hub = self.clone();
        tokio::spawn(async move {
            if let Err(_error) = hub.deliver(owners, body).await {
                tracing::warn!("could not prepare Web Push delivery");
            }
        });
    }

    async fn deliver(&self, owners: BTreeSet<String>, body: String) -> anyhow::Result<()> {
        let (secret, targets) = {
            let saved = self.saved.lock().unwrap();
            (
                saved.secret.clone(),
                saved
                    .subscribers
                    .iter()
                    .filter(|(id, _)| owners.contains(id))
                    .cloned()
                    .collect::<Vec<_>>(),
            )
        };
        if targets.is_empty() {
            return Ok(());
        }
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(10))
            .build()?;
        let pair = ES256KeyPair::from_bytes(&B64.decode(secret)?)?;
        for (owner, sub) in targets {
            let request = sub
                .builder()?
                .with_valid_duration(Duration::from_secs(900))
                .with_vapid(&pair, env!("CARGO_PKG_REPOSITORY"))
                .build(body.as_bytes())?;
            let (parts, bytes) = request.into_parts();
            let result = client
                .post(&sub.endpoint)
                .headers(parts.headers)
                .body(bytes)
                .send()
                .await;
            match result {
                Ok(response) if response.status().is_success() => {}
                Ok(response) if matches!(response.status().as_u16(), 404 | 410) => {
                    self.update(&owner, None, Some(&sub.endpoint))?;
                }
                Ok(response) => {
                    tracing::warn!(status = response.status().as_u16(), "Web Push rejected")
                }
                Err(_) => tracing::warn!("Web Push transport failed"),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> Subscription {
        let public = ES256KeyPair::generate()
            .public_key()
            .public_key()
            .to_bytes_uncompressed();
        Subscription {
            endpoint: "https://web.push.apple.com/test".into(),
            keys: Keys {
                p256dh: B64.encode(public),
                auth: B64.encode([1u8; 16]),
            },
        }
    }

    #[test]
    fn subscriptions_require_an_approved_https_origin_and_valid_keys() {
        let mut sub = fixture();
        for endpoint in [
            "http://web.push.apple.com/test",
            "https://127.0.0.1/test",
            "https://web.push.apple.com.attacker.invalid/test",
            "https://web.push.apple.com:444/test",
            "https://x@web.push.apple.com/test",
        ] {
            sub.endpoint = endpoint.into();
            assert!(sub.builder().is_err());
        }
        sub.endpoint = "https://web.push.apple.com/test".into();
        sub.keys.auth = B64.encode([1; 15]);
        assert!(sub.builder().is_err());
    }

    #[test]
    fn signed_delivery_can_be_prepared_locally_and_only_the_owner_can_unsubscribe() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let path = dir.join("push.json");
        let store = PushHub::open(Some(path.clone())).unwrap();
        let key = store.public_key().unwrap();
        assert_eq!(B64.decode(&key).unwrap().len(), 65);
        let sub = fixture();
        store.update("alice", Some(sub.clone()), None).unwrap();
        store.update("alice", Some(sub.clone()), None).unwrap();
        let store = PushHub::open(Some(path.clone())).unwrap();
        assert_eq!(store.public_key().unwrap(), key);
        store.update("bob", None, Some(&sub.endpoint)).unwrap();
        assert_eq!(store.saved.lock().unwrap().subscribers.len(), 1);
        store.watch("other".into(), "bob".into());
        store.watch("mine".into(), "alice".into());
        assert_eq!(store.watches.lock().unwrap().len(), 1);
        let secret = store.saved.lock().unwrap().secret.clone();
        let pair = ES256KeyPair::from_bytes(&B64.decode(secret).unwrap()).unwrap();
        let request = sub
            .builder()
            .unwrap()
            .with_vapid(&pair, env!("CARGO_PKG_REPOSITORY"))
            .build("fixture")
            .unwrap();
        assert!(request.headers()["authorization"]
            .to_str()
            .unwrap()
            .ends_with(&key));
        assert_eq!(request.headers()["content-encoding"], "aes128gcm");
        assert!(!request.body().windows(7).any(|part| part == b"fixture"));
        store.update("alice", None, Some(&sub.endpoint)).unwrap();
        assert!(store.saved.lock().unwrap().subscribers.is_empty());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(path).unwrap().permissions().mode() & 0o077,
                0
            );
        }
        std::fs::remove_dir_all(dir).unwrap();
    }
}
