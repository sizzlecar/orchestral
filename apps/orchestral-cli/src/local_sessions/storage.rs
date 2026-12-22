//! Each local conversation owns a writer lease. Browsing includes legacy Hosts
//! and all session directories without acquiring or bypassing their leases.
use super::*;
use sha2::{Digest, Sha256};

#[derive(Clone)]
pub enum LocalSessionHistory {
    Single(JournalSessionHistory),
    Directory(PathBuf),
}

fn roots(base: &Path) -> anyhow::Result<Vec<PathBuf>> {
    let mut roots = Vec::new();
    if base.is_dir() {
        roots.push(base.to_owned());
    }
    let sessions = base.join("sessions");
    if sessions.is_dir() {
        for entry in std::fs::read_dir(sessions)? {
            let entry = entry?;
            // Exactly one layout level; never follow directory symlinks.
            if entry.file_type()?.is_dir() {
                roots.push(entry.path());
            }
        }
    }
    roots.sort();
    Ok(roots)
}

fn shard_path(base: &Path, id: &AgentSessionId) -> PathBuf {
    base.join("sessions")
        .join(hex::encode(Sha256::digest(id.as_str().as_bytes())))
}

fn is_session_shard(base: &Path, root: &Path) -> bool {
    root.parent()
        .is_some_and(|parent| parent == base.join("sessions"))
        && root
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| {
                name.len() == 64
                    && name
                        .bytes()
                        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
            })
}

// Continue to check the legacy shared directory and nonstandard directories.
// An unrelated canonical shard must not prevent access to this Session.
async fn locate(
    base: &Path,
    id: &AgentSessionId,
) -> anyhow::Result<Option<(PathBuf, SessionHistory)>> {
    let shard = shard_path(base, id);
    let transcript = format!(
        "session-{}.json",
        orchestral_core::agent_protocol::wire::Digest::sha256(id.as_str()).as_str()
    );
    let mut found = None;
    for root in roots(base)? {
        if root != shard && is_session_shard(base, &root) {
            // A copied/misplaced transcript is still an identity conflict.
            if !root.join(&transcript).try_exists()? {
                continue;
            }
        }
        if let Some(session) = history(&root)?.read(id).await? {
            if found.replace((root, session)).is_some() {
                bail!("session {id} exists in multiple journal directories");
            }
        }
    }
    Ok(found)
}

fn history(root: &Path) -> anyhow::Result<JournalSessionHistory> {
    let store = Arc::new(FileAgentJournalStore::open_read_only(root)?);
    Ok(JournalSessionHistory::new(
        store.clone(),
        store,
        ProviderBindingRef::new(GENERIC_BINDING),
    ))
}

impl LocalSessionHistory {
    pub async fn list(
        &self,
        query: &SessionHistoryQuery,
    ) -> anyhow::Result<Vec<orchestral_core::session_history::SessionHistorySummary>> {
        let base = match self {
            Self::Directory(base) => base,
            Self::Single(history) => return Ok(history.list(query).await?),
        };
        let mut found = std::collections::BTreeMap::new();
        for root in roots(base)? {
            let summaries = match history(&root)?.list(query).await {
                Ok(summaries) => summaries,
                Err(error) if is_session_shard(base, &root) => {
                    tracing::warn!(directory = %root.display(), %error, "skipping unreadable session shard");
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            for summary in summaries {
                if found.insert(summary.session_id.clone(), summary).is_some() {
                    bail!("session identity exists in multiple journal directories");
                }
            }
        }
        let mut result: Vec<_> = found.into_values().collect();
        result.sort_by(|a, b| {
            b.updated_at_unix_ms
                .cmp(&a.updated_at_unix_ms)
                .then_with(|| a.session_id.cmp(&b.session_id))
        });
        Ok(result)
    }

    pub async fn read(&self, id: &AgentSessionId) -> anyhow::Result<Option<SessionHistory>> {
        match self {
            Self::Single(history) => Ok(history.read(id).await?),
            Self::Directory(base) => Ok(locate(base, id).await?.map(|(_, session)| session)),
        }
    }
}

pub(crate) async fn writer_root(base: &Path, id: &AgentSessionId) -> anyhow::Result<PathBuf> {
    if let Some((root, _)) = locate(base, id).await? {
        return Ok(root);
    }
    let shard = shard_path(base, id);
    if shard.is_symlink() {
        bail!("session {id} cannot use a symlink as its writer directory");
    }
    Ok(shard)
}
