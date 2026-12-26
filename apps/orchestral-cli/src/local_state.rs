//! Keep local Agent journals and blobs out of incidental Git adds. The
//! ignore files belong to the two default stores, never the project root.
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::Path;

const JOURNAL: &str = "/.gitignore
**/.writer.lock
**/run-*.json
**/session-*.json
**/effect-*.json
**/generic-checkpoint-*.json
**/.journal-*.tmp
**/.session-journal-*.tmp
**/.effect-journal-*.tmp
**/.generic-checkpoint-*.tmp
";
const BLOBS: &str = "/.gitignore
/blob-*.data
/blob-*.json
/.blob-data-*.tmp
/.blob-meta-*.tmp
";

/// Only called for a successfully opened writer. Leave existing rules (even
/// an empty file) intact and never follow a link in place of an ignore file.
pub(crate) fn exclude_from_git(store: &Path) {
    let rules = if store.ends_with(".orchestral/agent-journal") {
        JOURNAL
    } else if store.ends_with(".orchestral/artifacts") {
        BLOBS
    } else {
        return;
    };
    let Some(parent) = store.parent() else {
        return;
    };
    if [store, parent]
        .iter()
        .any(|p| !fs::symlink_metadata(p).is_ok_and(|m| m.is_dir()))
    {
        return;
    }
    let path = store.join(".gitignore");
    let result = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .and_then(|mut file| file.write_all(rules.as_bytes()));
    if let Err(error) = result {
        if error.kind() != io::ErrorKind::AlreadyExists {
            tracing::warn!(path = %path.display(), %error, "could not exclude local Agent state from Git");
        }
    }
}
