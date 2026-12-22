//! The two live controllers are a cache for one reader and its shortcut.
//! Only opening a conversation changes recency. Stream updates never do.
use crate::model::SessionView;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadingHistory {
    pub current: Option<String>,
    pub previous: Option<String>,
    pub pinned: Option<String>,
    #[serde(default)]
    pub recent: Vec<String>,
    #[serde(default)]
    pub favorites: Vec<String>,
}

impl ReadingHistory {
    pub fn visit(&mut self, key: &str) {
        if self.recent.first().is_some_and(|last| last == key) {
            return;
        }
        self.recent.retain(|item| item != key);
        self.recent.insert(0, key.into());
        self.recent.truncate(6);
    }

    pub fn shortcuts(&self, sessions: &[SessionView]) -> Vec<String> {
        let mut keys = Vec::new();
        for key in self
            .pinned
            .iter()
            .chain(&self.favorites)
            .chain(&self.recent)
            .chain(&self.previous)
        {
            if Some(key) != self.current.as_ref()
                && !keys.contains(key)
                && sessions.iter().any(|s| s.key() == *key)
            {
                keys.push(key.clone());
                if keys.len() == 5 {
                    break;
                }
            }
        }
        keys
    }

    pub fn restore(&self, sessions: &[SessionView]) -> [Option<String>; 2] {
        let current = self
            .current
            .clone()
            .or_else(|| sessions.first().map(SessionView::key));
        let other = self
            .pinned
            .as_ref()
            .filter(|id| Some(*id) != current.as_ref())
            .or(self.previous.as_ref())
            .cloned();
        crate::workspace::assign_sessions(sessions, [current, other], false)
    }

    /// A controller selects newly created sessions in-place. Keep the old
    /// conversation one tap away, including when it was the pinned one.
    pub fn reconcile(
        &self,
        sessions: &[SessionView],
        mut slots: [Option<String>; 2],
        active: usize,
    ) -> [Option<String>; 2] {
        let other = 1 - active;
        if slots[active].is_some() && slots[active] != self.current {
            let shortcut = self
                .pinned
                .as_ref()
                .filter(|key| Some(*key) != slots[active].as_ref())
                .or(self.current.as_ref());
            if let Some(key) = shortcut.filter(|key| sessions.iter().any(|s| s.key() == **key)) {
                slots[other] = Some(key.clone());
            }
        }
        crate::workspace::assign_sessions(sessions, slots, false)
    }

    /// Load a third session over the inactive slot, except when it is pinned.
    pub fn replace_active(&self, standby: Option<&str>) -> bool {
        self.pinned.is_some() && self.pinned.as_deref() == standby
    }
}

/// Only message identities are persisted. Older pages prepended before the
/// read boundary do not count, nor do repeated deltas for the same reply.
#[derive(Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadMarks {
    edges: Vec<(String, Option<String>)>,
    #[serde(skip)]
    pub unread: std::collections::BTreeMap<String, usize>,
}

impl ReadMarks {
    pub fn observe(&mut self, session: &str, replies: &[String], reading: bool) -> bool {
        let seen = self.edges.iter().position(|(key, _)| key == session);
        let old = self.unread.get(session).copied().unwrap_or(0);
        let latest = replies.last();
        if reading || seen.is_none() {
            if seen.is_some_and(|index| self.edges[index].1.as_ref() == latest) && old == 0 {
                return false;
            }
            if let Some(index) = seen {
                self.edges.remove(index);
            }
            self.edges.push((session.into(), latest.cloned()));
            if self.edges.len() > 64 {
                let (evicted, _) = self.edges.remove(0);
                self.unread.remove(&evicted);
            }
            self.unread.remove(session);
            return true;
        }
        let Some(index) = seen else { return false };
        let count = match &self.edges[index].1 {
            Some(edge) => replies
                .iter()
                .rev()
                .position(|id| id == edge)
                .unwrap_or(old),
            None => replies.len(),
        };
        if count == old {
            return false;
        }
        self.unread.insert(session.into(), count);
        true
    }
}

pub fn project(session: &SessionView) -> Option<&str> {
    session
        .cwd
        .as_deref()?
        .rsplit(['/', '\\'])
        .find(|s| !s.is_empty())
}

/// Avoid using the latest message as the identity of a conversation.
pub fn title(session: &SessionView) -> String {
    let name = session
        .title
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .or_else(|| project(session));
    match name {
        Some(value) => value.split_whitespace().collect::<Vec<_>>().join(" "),
        None => format!("会话 {}", session.id.chars().take(8).collect::<String>()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn old_history_upgrades_and_quick_switch_is_bounded() {
        let mut history: ReadingHistory =
            serde_json::from_str(r#"{"current":"a","previous":"b","pinned":"b"}"#).unwrap();
        let sessions = ["a", "b", "c", "d", "e", "f", "g"].map(conversation);
        for session in &sessions {
            history.visit(&session.id);
        }
        history.visit("a");
        history.visit("g");
        history.visit("a");
        assert_eq!(history.shortcuts(&sessions), ["b", "g", "f", "e", "d"]);
    }
    #[test]
    fn replays_and_older_pages_never_inflate_unread() {
        let mut read = ReadMarks::default();
        read.observe("a", &["1".into()], true);
        let replies = ["old".into(), "1".into(), "2".into()];
        read.observe("a", &replies, false);
        assert!(!read.observe("a", &replies, false));
        assert_eq!(read.unread["a"], 1);
        read.observe("a", &replies, true);
        assert!(read.unread.is_empty());
    }
    fn conversation(id: &str) -> SessionView {
        serde_json::from_value(serde_json::json!({
            "id":id,"updated_at_unix_ms":2,"created_at_unix_ms":1,
            "cwd":"/a/b/", "preview":"继续"
        }))
        .unwrap()
    }
    #[test]
    fn restoring_keeps_pin_and_never_duplicates_the_active_conversation() {
        let list = [conversation("c"), conversation("a"), conversation("b")];
        let mut history = ReadingHistory {
            current: Some("b".into()),
            previous: Some("c".into()),
            pinned: Some("a".into()),
            ..Default::default()
        };
        assert_eq!(history.restore(&list), [Some("b".into()), Some("a".into())]);
        assert!(history.replace_active(Some("a")));
        history.current = Some("a".into());
        assert_eq!(history.restore(&list), [Some("a".into()), Some("c".into())]);
        assert!(!history.replace_active(Some("c")));
        assert_eq!(history.restore(&list[..1]), [None, Some("c".into())]);
    }

    #[test]
    fn creation_preserves_the_previous_or_pinned_conversation() {
        let list = [conversation("new"), conversation("a"), conversation("b")];
        let mut history = ReadingHistory {
            current: Some("a".into()),
            previous: Some("b".into()),
            ..Default::default()
        };
        let slots = [Some("new".into()), Some("b".into())];
        assert_eq!(
            history.reconcile(&list, slots.clone(), 0)[1].as_deref(),
            Some("a")
        );
        history.pinned = Some("b".into());
        assert_eq!(history.reconcile(&list, slots.clone(), 0), slots);
        history.pinned = Some("a".into());
        assert_eq!(history.reconcile(&list, slots, 0)[1].as_deref(), Some("a"));
    }

    #[test]
    fn a_followup_does_not_rename_the_session() {
        let mut session = conversation("a");
        assert_eq!(title(&session), "b");
        session.title = Some("整理文档".into());
        assert_eq!(title(&session), "整理文档");
        session.preview = Some("下一步".into());
        assert_eq!(title(&session), "整理文档");
    }
}
