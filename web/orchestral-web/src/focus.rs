//! The two live controllers are a cache for one reader and its shortcut.
//! Only opening a conversation changes recency. Stream updates never do.
use crate::model::SessionView;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadingHistory {
    pub current: Option<String>,
    pub previous: Option<String>,
    pub pinned: Option<String>,
}

impl ReadingHistory {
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
            pinned: None,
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
