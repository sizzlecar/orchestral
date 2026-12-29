//! Bounded metadata receipts for test inputs. Paths are relative to a
//! capability root, never absolute Host paths supplied by a model.
use super::DirectTest;
use cap_std::fs::{Dir, OpenOptions};
use orchestral_core::agent_protocol::wire::Digest;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::Read;
use std::{
    collections::BTreeMap,
    path::{Component, Path, PathBuf},
    time::{Duration, Instant, UNIX_EPOCH},
};

const MAX_PATHS: usize = 16;
const MAX_ENTRIES: usize = 2048;
const MAX_BYTES: u64 = 2 * 1024 * 1024;
const MAX_LEAVES: usize = 64;
const MAX_DEPTH: usize = 24;
const MAX_PATH_BYTES: usize = 512;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckSnapshot {
    root: Digest,
    cwd: String,
    check_id: String,
    // Explicit inputs may include sibling fixtures and shared libraries.
    declared: bool,
    inputs: BTreeMap<String, Digest>,
    // An optional small index for reporting file-level changes. The full
    // tree digest, never a shortened diagnostic tag, decides invalidation.
    leaves: BTreeMap<String, String>,
    pub(crate) changed: Vec<String>,
    uncertain: bool,
}

fn root_id(root: &Path) -> Digest {
    Digest::sha256(root.as_os_str().as_encoded_bytes())
}

fn name(path: &Path) -> Option<String> {
    let path = path.to_str()?;
    (path.len() <= MAX_PATH_BYTES).then(|| {
        if path.is_empty() {
            ".".into()
        } else {
            path.to_owned()
        }
    })
}

fn relative(cwd: &Path, input: &str) -> Option<String> {
    let mut path = cwd.to_owned();
    for component in Path::new(input).components() {
        match component {
            Component::Normal(part) => path.push(part),
            Component::CurDir => {}
            Component::ParentDir if path.pop() => {}
            _ => return None,
        }
    }
    name(&path)
}

struct Scan {
    dir: Dir,
    left: usize,
    end: Instant,
    bytes: u64,
    leaves: BTreeMap<String, String>,
    inferred: bool,
}

impl Scan {
    fn new(root: &Path, inferred: bool) -> Option<Self> {
        // Re-open only the original, currently authorized Host root.
        if root.canonicalize().ok()? != root {
            return None;
        }
        Some(Self {
            dir: Dir::open_ambient_dir(root, cap_std::ambient_authority()).ok()?,
            left: MAX_ENTRIES,
            end: Instant::now() + Duration::from_millis(60),
            bytes: MAX_BYTES,
            leaves: BTreeMap::new(),
            inferred,
        })
    }

    fn fingerprint(&mut self, path: &Path, depth: usize) -> Option<Digest> {
        if depth > MAX_DEPTH || Instant::now() >= self.end {
            return None;
        }
        self.left = self.left.checked_sub(1)?;
        let meta = match self.dir.symlink_metadata(path) {
            Ok(meta) => meta,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Some(Digest::sha256("absent"))
            }
            Err(_) => return None,
        };
        if meta.is_file() {
            let modified = meta
                .modified()
                .ok()?
                .into_std()
                .duration_since(UNIX_EPOCH)
                .ok()?;
            let digest = if self.inferred {
                Digest::sha256(format!("file:{}:{}", meta.len(), modified.as_nanos()))
            } else {
                // Only explicitly declared inputs are read. Do not follow a
                // final symlink or block on a pipe substituted after stat.
                self.bytes = self.bytes.checked_sub(meta.len())?;
                let mut opts = OpenOptions::new();
                opts.read(true);
                #[cfg(unix)]
                {
                    use cap_std::fs::OpenOptionsExt;
                    opts.custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW);
                }
                let file = self.dir.open_with(path, &opts).ok()?;
                if !file.metadata().ok()?.is_file() {
                    return None;
                }
                let mut contents = Vec::new();
                let read = file.take(meta.len() + 1).read_to_end(&mut contents).ok()?;
                if read as u64 != meta.len() {
                    return None;
                }
                Digest::sha256(contents)
            };
            if let Some(label) = name(path).filter(|s| s.len() <= 128) {
                self.leaves.insert(label, digest.as_str()[..16].to_owned());
                if self.leaves.len() > MAX_LEAVES {
                    self.leaves.pop_last();
                }
            }
            return Some(digest);
        }
        if !meta.is_dir() {
            return None;
        }
        let mut children = BTreeMap::new();
        for entry in self.dir.read_dir(path).ok()? {
            let filename = entry.ok()?.file_name();
            let part = filename.to_str()?;
            // Internal journals are outputs. For an inferred scope, skip common
            // build caches; an explicit declaration can include build products.
            if part == ".orchestral"
                || (self.inferred
                    && matches!(
                        part,
                        ".git" | "target" | "node_modules" | "__pycache__" | ".pytest_cache"
                    ))
            {
                continue;
            }
            // Build root-relative keys without a platform-specific ./ prefix.
            let child_path = if path == Path::new(".") {
                PathBuf::from(part)
            } else {
                path.join(part)
            };
            let child = self.fingerprint(&child_path, depth + 1)?;
            children.insert(part.to_owned(), child);
        }
        Some(Digest::sha256(serde_json::to_vec(&children).ok()?))
    }
}

impl CheckSnapshot {
    pub(crate) async fn launch(
        cwd: &Path,
        roots: &[PathBuf],
        args: &Value,
        check_id: &str,
    ) -> Option<Self> {
        let cmd = args["cmd"].as_str()?;
        let paths = args["check_inputs"].as_array();
        if paths.is_none()
            && DirectTest::classify(cmd, false).is_none()
            && DirectTest::after_checks(cmd).is_none()
        {
            return None;
        }
        let root = roots
            .iter()
            .filter(|root| cwd.starts_with(root))
            .max_by_key(|root| root.components().count())?
            .clone();
        let cwd = cwd.strip_prefix(&root).ok()?;
        let mut scope = Self {
            root: root_id(&root),
            cwd: name(cwd)?,
            check_id: check_id.to_owned(),
            declared: paths.is_some(),
            inputs: BTreeMap::new(),
            leaves: BTreeMap::new(),
            changed: Vec::new(),
            uncertain: false,
        };
        if let Some(paths) = paths {
            if paths.is_empty() || paths.len() > MAX_PATHS {
                scope.uncertain = true;
                return Some(scope);
            }
            for path in paths {
                if let Some(item) = path.as_str().and_then(|v| relative(cwd, v)) {
                    scope.inputs.insert(item, Digest::sha256("absent"));
                } else {
                    scope.uncertain = true;
                }
            }
        } else {
            scope
                .inputs
                .insert(scope.cwd.clone(), Digest::sha256("absent"));
        }
        tokio::task::spawn_blocking(move || {
            let mut scan = Scan::new(&root, !scope.declared);
            for (path, digest) in &mut scope.inputs {
                if let Some(value) = scan
                    .as_mut()
                    .and_then(|s| s.fingerprint(Path::new(path), 0))
                {
                    *digest = value;
                } else {
                    scope.uncertain = true;
                }
            }
            if let Some(scan) = scan {
                scope.leaves = scan.leaves;
            }
            scope
        })
        .await
        .ok()
    }

    pub(crate) fn refresh(&mut self, roots: &[PathBuf]) {
        if self.uncertain || !self.changed.is_empty() {
            return;
        }
        let mut scan = roots
            .iter()
            .find(|r| root_id(r) == self.root)
            .and_then(|r| Scan::new(r, !self.declared));
        for (path, expected) in &self.inputs {
            match scan
                .as_mut()
                .and_then(|s| s.fingerprint(Path::new(path), 0))
            {
                Some(now) if &now != expected => self.changed.push(path.clone()),
                None => self.uncertain = true,
                _ => {}
            }
        }
        if let Some(scan) = scan.filter(|_| !self.changed.is_empty() && !self.uncertain) {
            let paths = self
                .leaves
                .keys()
                .chain(scan.leaves.keys())
                .filter(|path| self.leaves.get(*path) != scan.leaves.get(*path))
                .cloned()
                .collect::<std::collections::BTreeSet<_>>();
            if !paths.is_empty() {
                self.changed = paths.into_iter().take(MAX_PATHS).collect();
            }
        }
    }

    pub(crate) fn uncertain(&self) -> bool {
        self.uncertain
    }
    pub(crate) fn describe(&self) -> String {
        fn safe(s: &str) -> String {
            s.chars()
                .take(96)
                .map(|c| {
                    if c.is_alphanumeric() || "/._-".contains(c) {
                        c
                    } else {
                        '_'
                    }
                })
                .collect()
        }
        let fingerprint = Digest::sha256(serde_json::to_vec(&self.inputs).expect("string keys"));
        let targets = self
            .changed
            .iter()
            .take(4)
            .map(|p| safe(p))
            .collect::<Vec<_>>()
            .join(",");
        format!(
            "check={} workspace={} snapshot={} changed=[{}] scope={}",
            safe(&self.check_id),
            safe(&self.cwd),
            &fingerprint.as_str()[..12],
            targets,
            if self.uncertain {
                "unknown"
            } else if self.declared {
                "declared"
            } else {
                "workdir-only"
            }
        )
    }
}
