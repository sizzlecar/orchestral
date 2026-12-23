//! Optional Add File parent creation. Approval identities must remain stable
//! when the operation is replayed after those directories have been created.

use super::*;
use orchestral_core::tool_protocol::EffectiveToolPolicy;

pub(super) fn request(
    parsed: &ParsedPatch,
    workspace: &Path,
    policy: &EffectiveToolPolicy,
    request: &mut CapabilityRequest,
) -> Result<(), ToolOutcome> {
    let files: BTreeSet<_> = parsed
        .operations
        .iter()
        .map(|op| op.path().relative())
        .collect();
    let writable = &policy.bounds().filesystem.writable_roots;
    let mut parents = BTreeSet::new();
    for operation in &parsed.operations {
        let PatchOperation::Add { path, .. } = operation else {
            continue;
        };
        let relative = path.relative();
        if relative.as_os_str().len() > 4096 {
            return Err(rejected(
                "patch_path_invalid",
                "Add File path exceeds 4096 bytes",
            ));
        }
        for parent in relative
            .ancestors()
            .skip(1)
            .filter(|p| !p.as_os_str().is_empty())
        {
            if files.contains(parent) {
                return Err(rejected(
                    "patch_conflict",
                    "patch target also used as a directory",
                ));
            }
            if !parents.insert(parent) {
                break;
            }
            if parents.len() > super::super::patch_parser::MAX_PATCH_FILES {
                return Err(rejected(
                    "patch_path_invalid",
                    "too many distinct patch parents",
                ));
            }
            let full = workspace.join(parent);
            // Existing ancestors above the permitted root cannot be created.
            if writable
                .iter()
                .any(|root| full.starts_with(root) && full != Path::new(root))
            {
                request.insert_resource(
                    EffectScope::FilesystemWrite,
                    CapabilitySelector::Exact(full.to_string_lossy().into_owned()),
                );
            }
        }
    }
    Ok(())
}

pub(super) fn authorize(
    workspace: &Path,
    parent: &Path,
    missing: &Path,
    display: &str,
    roots: &EffectiveRoots,
    request: Option<&CapabilityRequest>,
) -> Result<(), MutationError> {
    let Some(request) = request else {
        return Err(MutationError::rejected(
            "patch_parent_missing",
            format!("parent directory for '{display}' does not exist"),
        ));
    };
    for path in parent.ancestors().take(missing.components().count()) {
        let full = workspace.join(path);
        roots.authorize(&full)?;
        if !request
            .resources_for(EffectScope::FilesystemWrite)
            .any(|s| matches!(s, CapabilitySelector::Exact(id) if Path::new(id) == full))
        {
            return Err(MutationError::rejected(
                "patch_workspace_denied",
                format!("unapproved parent for '{display}'"),
            ));
        }
    }
    Ok(())
}

pub(super) fn open(parent: &Dir, name: &Path) -> io::Result<Dir> {
    cap_primitives::fs::open_dir_nofollow(&parent.try_clone()?.into_std_file(), name)
        .map(Dir::from_std_file)
}

pub(super) fn require_still_missing(
    target: &CapabilityTarget,
    missing: &Path,
) -> Result<(), MutationError> {
    let first = missing
        .components()
        .next()
        .expect("nonempty missing parent")
        .as_os_str();
    match target.parent.symlink_metadata(first) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        _ => Err(MutationError::rejected(
            "patch_conflict",
            format!(
                "parent of '{}' changed during patch preparation",
                target.display
            ),
        )),
    }
}

/// The first mkdir is an effect. Never accept a concurrent creator, even
/// when it left an ordinary directory, and never re-open an earlier prefix.
pub(super) fn materialize(
    change: &mut PreparedChange,
    created: &mut BTreeMap<PathBuf, Dir>,
) -> Result<(), MutationError> {
    let PreparedChange::Add {
        path,
        target,
        missing,
        ..
    } = change
    else {
        return Ok(());
    };
    if missing.as_os_str().is_empty() {
        return Ok(());
    }
    let depth = missing.components().count();
    let mut prefix = path
        .relative()
        .ancestors()
        .nth(depth + 1)
        .expect("missing suffix of parent")
        .to_owned();
    for part in missing.components() {
        let name = Path::new(part.as_os_str());
        prefix.push(name);
        if let Some(dir) = created.get(&prefix) {
            target.parent = dir
                .try_clone()
                .map_err(|e| mutation_io("patch_parent_failed", path.display(), e))?;
            continue;
        }
        target
            .parent
            .create_dir(name)
            .map_err(|e| mutation_io("patch_parent_failed", path.display(), e))?;
        let unknown = |e: io::Error| {
            MutationError::unknown(format!(
                "created directory '{}' but could not retain it safely: {e}",
                prefix.display()
            ))
        };
        #[cfg(unix)]
        target
            .parent
            .open(".")
            .and_then(|dir| dir.sync_all())
            .map_err(unknown)?;
        target.parent = open(&target.parent, name).map_err(unknown)?;
        created.insert(prefix.clone(), target.parent.try_clone().map_err(unknown)?);
    }
    missing.clear();
    Ok(())
}
