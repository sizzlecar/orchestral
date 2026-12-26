//! CPython with a private pycache prefix normally recompiles even the standard
//! library in every child. Reuse only top-level modules from a read-only
//! interpreter installation. Never search the workspace or launch an interpreter.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use cap_std::fs::Dir;

fn python(name: &str) -> bool {
    matches!(name, "python" | "python3")
        || name
            .strip_prefix("python3.")
            .is_some_and(|minor| !minor.is_empty() && minor.bytes().all(|b| b.is_ascii_digit()))
}

pub(super) fn use_defaults(env: &BTreeMap<String, String>) -> bool {
    !env.contains_key("PYTHONPYCACHEPREFIX") && !env.contains_key("PYTHONDONTWRITEBYTECODE")
}

pub(super) fn library(
    cmd: &str,
    env: &BTreeMap<String, String>,
    runtime: &[PathBuf],
    reads: &[PathBuf],
    writes: &[PathBuf],
    temp_root: &Path,
) -> Option<PathBuf> {
    let path = env.get("PATH")?;
    let name = cmd.split_whitespace().next()?;
    if !python(name) || !use_defaults(env) {
        return None;
    }
    let permitted = |p: &Path| {
        runtime.iter().any(|root| p.starts_with(root))
            && !reads
                .iter()
                .chain(writes)
                .map(PathBuf::as_path)
                .chain([temp_root])
                .any(|root| p.starts_with(root) || root.starts_with(p))
    };
    for directory in std::env::split_paths(path) {
        if !directory.is_absolute()
            || directory
                .components()
                .any(|c| c == std::path::Component::ParentDir)
        {
            return None;
        }
        let candidate = directory.join(name);
        if !permitted(&candidate) {
            return None;
        }
        let binary = match candidate.canonicalize() {
            Ok(binary) => binary,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => return None,
        };
        let version = binary.file_name()?.to_str()?;
        let bin = binary.parent()?;
        if !permitted(&binary)
            || !binary.is_file()
            || !version.starts_with("python3.")
            || !python(version)
            || !bin.ends_with("bin")
        {
            return None;
        }
        let stdlib = bin.parent()?.join("lib").join(version);
        if !permitted(&stdlib) || stdlib.canonicalize().ok()? != stdlib {
            return None;
        }
        let cache = stdlib.join("__pycache__");
        return (cache.symlink_metadata().ok()?.is_dir()
            && stdlib.join("os.py").symlink_metadata().ok()?.is_file())
        .then_some(stdlib);
    }
    None
}

pub(super) fn reuse_stdlib(
    stdlib: &Path,
    env: &BTreeMap<String, String>,
    temp: &Path,
) -> Option<()> {
    let prefix = Path::new(env.get("PYTHONPYCACHEPREFIX")?)
        .strip_prefix(temp)
        .ok()?;
    let relative = stdlib.strip_prefix("/").ok()?;
    // Keep writes relative to the Run directory even if a concurrent process
    // manipulates its contents. Do not copy, compile or modify installed files.
    let run = Dir::open_ambient_dir(temp, cap_std::ambient_authority()).ok()?;
    run.create_dir(prefix).ok()?;
    let private = run.open_dir(prefix).ok()?;
    private.create_dir_all(relative.parent()?).ok()?;
    private
        .symlink_contents(stdlib.join("__pycache__"), relative)
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn only_a_disjoint_installed_library_can_supply_cache_entries() {
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path().canonicalize().unwrap();
        let bin = root.join("bin");
        let stdlib = root.join("lib/python3.12");
        let cache = stdlib.join("__pycache__");
        let temp = root.join("temp");
        std::fs::create_dir(&bin).unwrap();
        std::fs::create_dir_all(&cache).unwrap();
        std::fs::create_dir(&temp).unwrap();
        std::fs::write(bin.join("python3.12"), "").unwrap();
        std::fs::write(stdlib.join("os.py"), "").unwrap();
        symlink("python3.12", bin.join("python3")).unwrap();
        let mut env = BTreeMap::from([("PATH".to_owned(), bin.to_str().unwrap().to_owned())]);
        let roots = std::slice::from_ref(&root);
        let expected = Some(stdlib.clone());
        let command = "python3 -m unittest";
        assert_eq!(library(command, &env, roots, &[], &[], &temp), expected);
        for other in [
            "./python3",
            "python3-other",
            "python3.12x",
            "sh tests",
            "pytest",
            "",
        ] {
            assert!(library(other, &env, roots, &[], &[], &temp).is_none());
        }
        let overlap = std::slice::from_ref(&stdlib);
        assert!(library(command, &env, roots, overlap, &[], &temp).is_none());
        assert!(library(command, &env, roots, &[], overlap, &temp).is_none());
        assert!(library(command, &env, roots, &[], &[], &cache).is_none());
        assert!(library(command, &env, &[bin], &[], &[], &temp).is_none());
        for key in ["PYTHONPYCACHEPREFIX", "PYTHONDONTWRITEBYTECODE"] {
            env.insert(key.into(), String::new());
            assert!(library(command, &env, roots, &[], &[], &temp).is_none());
            env.remove(key);
        }
        super::super::default_python_cache(&mut env, &temp, false);
        reuse_stdlib(&stdlib, &env, &temp).unwrap();
        let prefix = Path::new(&env["PYTHONPYCACHEPREFIX"]);
        let target = prefix.join(stdlib.strip_prefix("/").unwrap());
        assert_eq!(std::fs::read_link(target).unwrap(), cache);
        assert!(reuse_stdlib(&stdlib, &env, &temp).is_none());
        assert!(!prefix.join("workspace").exists());
    }

    #[test]
    fn never_follow_an_existing_prefix_to_another_directory() {
        let fixture = tempfile::tempdir().unwrap();
        let temp = fixture.path();
        let prefix = temp.join("prefix");
        let dest = temp.join("other");
        std::fs::create_dir(&dest).unwrap();
        symlink(&dest, &prefix).unwrap();
        let env = BTreeMap::from([(
            "PYTHONPYCACHEPREFIX".to_owned(),
            prefix.to_str().unwrap().to_owned(),
        )]);
        assert!(reuse_stdlib(Path::new("/usr/lib/python3.12"), &env, temp).is_none());
        assert_eq!(std::fs::read_dir(dest).unwrap().count(), 0);
    }
}
