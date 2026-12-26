use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use orchestral_core::project_instructions::{ProjectInstructionSource, ProjectInstructionsConfig};
use orchestral_project_instructions_fs::FileProjectInstructionSource;

static NEXT: AtomicU64 = AtomicU64::new(0);

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!(
            "orchestral-instructions-{}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&root).unwrap();
        Self(root)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn gitfile_boundary_excludes_parent_rules_and_empty_override_falls_back() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("AGENTS.md"), "outside project").unwrap();
    let root = fixture.0.join("worktree");
    let child = root.join("service");
    fs::create_dir_all(&child).unwrap();
    fs::write(
        root.join(".git"),
        "gitdir: /some/shared/git/worktrees/service",
    )
    .unwrap();
    fs::write(root.join("AGENTS.override.md"), " \n").unwrap();
    fs::write(root.join("AGENTS.md"), "project").unwrap();
    fs::write(child.join("CLAUDE.md"), "service").unwrap();
    let source = FileProjectInstructionSource::new(Default::default()).unwrap();
    let documents = source
        .snapshot(&[child.to_str().unwrap().to_owned()])
        .unwrap();
    assert_eq!(
        documents
            .iter()
            .map(|document| document.content.as_str())
            .collect::<Vec<_>>(),
        ["project", "service"]
    );
}

#[test]
fn empty_override_does_not_consume_the_budget_for_nested_rules() {
    let fixture = Fixture::new();
    let child = fixture.0.join("nested");
    fs::create_dir(fixture.0.join(".git")).unwrap();
    fs::create_dir(&child).unwrap();
    fs::write(fixture.0.join("AGENTS.md"), "rules").unwrap();
    fs::write(child.join("AGENTS.override.md"), "\u{3000}\r\n").unwrap();
    fs::write(child.join("AGENTS.md"), "读").unwrap();
    let source = FileProjectInstructionSource::new(ProjectInstructionsConfig {
        max_bytes: 8,
        ..Default::default()
    })
    .unwrap();
    let roots = [child.to_str().unwrap().to_owned()];
    let documents = source.snapshot(&roots).unwrap();
    assert_eq!(documents.len(), 2);
    assert_eq!(documents[0].content, "rules");
    assert_eq!(documents[1].content, "读");

    // A nonempty override must fit in full, including its surrounding whitespace.
    fs::write(child.join("AGENTS.override.md"), " 读").unwrap();
    let error = source.snapshot(&roots).unwrap_err().to_string();
    assert!(error.contains("AGENTS.override.md") && error.contains("max_bytes"));

    // Reject an oversized candidate before treating a bounded prefix as empty.
    for content in [" ".repeat(9), format!("{}x", " ".repeat(9))] {
        fs::write(child.join("AGENTS.override.md"), content).unwrap();
        let error = source.snapshot(&roots).unwrap_err().to_string();
        assert!(error.contains("AGENTS.override.md") && error.contains("max_bytes"));
    }
}

#[test]
fn non_git_workspace_does_not_inherit_unrelated_parent_instructions() {
    let fixture = Fixture::new();
    let child = fixture.0.join("scratch");
    fs::create_dir(&child).unwrap();
    fs::write(fixture.0.join("AGENTS.md"), "outside").unwrap();
    fs::write(child.join("CLAUDE.md"), "local").unwrap();
    let source = FileProjectInstructionSource::new(Default::default()).unwrap();
    let documents = source
        .snapshot(&[child.to_str().unwrap().to_owned()])
        .unwrap();
    assert_eq!(documents.len(), 1);
    assert_eq!(documents[0].content, "local");
}

#[test]
fn fallback_names_cannot_escape_the_instruction_directory() {
    for filename in [
        "../secret",
        "/absolute",
        "nested/file",
        "nested\\file",
        "C:private",
        "..",
    ] {
        let config = ProjectInstructionsConfig {
            fallback_filenames: vec![filename.to_owned()],
            ..Default::default()
        };
        assert!(
            FileProjectInstructionSource::new(config).is_err(),
            "{filename}"
        );
    }
}

#[test]
#[cfg(unix)]
fn instruction_symlinks_cannot_read_outside_the_selected_directory() {
    let fixture = Fixture::new();
    let child = fixture.0.join("project");
    fs::create_dir(&child).unwrap();
    fs::write(fixture.0.join("private.md"), "outside").unwrap();
    std::os::unix::fs::symlink("../private.md", child.join("AGENTS.md")).unwrap();
    let source = FileProjectInstructionSource::new(Default::default()).unwrap();
    assert!(source
        .snapshot(&[child.to_str().unwrap().to_owned()])
        .is_err());
}

#[test]
#[cfg(unix)]
fn same_directory_instruction_aliases_are_supported() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("CLAUDE.md"), "shared conventions").unwrap();
    std::os::unix::fs::symlink("CLAUDE.md", fixture.0.join("AGENTS.md")).unwrap();
    let source = FileProjectInstructionSource::new(Default::default()).unwrap();
    let documents = source
        .snapshot(&[fixture.0.to_str().unwrap().to_owned()])
        .unwrap();
    assert_eq!(documents.len(), 1);
    assert_eq!(documents[0].content, "shared conventions");
    assert!(documents[0].source.ends_with("/AGENTS.md"));
}

#[test]
fn project_references_are_explicit_bounded_and_relative() {
    use orchestral_project_instructions_fs::reference_snapshot;
    let f = Fixture::new();
    fs::create_dir(f.0.join("guide")).unwrap();
    fs::write(f.0.join("guide/units.txt"), "Lengths are in mm.").unwrap();
    assert!(reference_snapshot(&f.0, &[]).unwrap().is_empty());
    let read = |name: &str| reference_snapshot(&f.0, &[name.into()]);
    let docs = read("guide/units.txt").unwrap();
    assert_eq!(docs[0].source, "guide/units.txt");
    assert_eq!(docs[0].content, "Lengths are in mm.");
    for path in [
        "../private",
        "/etc/hosts",
        "guide",
        "missing",
        "guide/../guide/units.txt",
        "C:/private",
    ] {
        assert!(read(path).is_err(), "{path}");
    }
    assert!(
        reference_snapshot(&f.0, &["guide/units.txt".into(), "guide/units.txt".into()]).is_err()
    );
    fs::write(f.0.join("binary"), b"bad\0text").unwrap();
    assert!(read("binary").is_err());
    fs::write(f.0.join("a"), vec![b'x'; 16 * 1024]).unwrap();
    assert!(read("a").is_ok());
    assert!(reference_snapshot(&f.0, &["guide/units.txt".into(), "a".into()]).is_err());
}

#[cfg(unix)]
#[test]
fn project_references_do_not_follow_linked_files_or_directories() {
    use orchestral_project_instructions_fs::reference_snapshot;
    use std::os::unix::fs::symlink;
    let f = Fixture::new();
    fs::create_dir(f.0.join("actual")).unwrap();
    fs::write(f.0.join("actual/a"), "data").unwrap();
    symlink("actual", f.0.join("linked")).unwrap();
    symlink("actual/a", f.0.join("alias")).unwrap();
    for path in ["linked/a", "alias"] {
        assert!(reference_snapshot(&f.0, &[path.into()]).is_err());
    }
}

#[test]
fn document_discovery_only_probes_nonempty_regular_files_in_the_selected_root() {
    use orchestral_project_instructions_fs::documentation_names;
    let fixture = Fixture::new();
    let root = fixture.0.join("child");
    fs::create_dir(&root).unwrap();
    fs::write(fixture.0.join("README.rst"), "outside").unwrap();
    fs::write(root.join("personal.md"), "private").unwrap();
    fs::write(root.join("CONTRIBUTING.md"), "").unwrap();
    fs::create_dir(root.join("ARCHITECTURE.md")).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink("../README.rst", root.join("README.md")).unwrap();
    assert!(documentation_names(&root).is_empty());
    fs::write(root.join("DEVELOPMENT.md"), [0xff]).unwrap();
    fs::write(root.join("API.md"), "help").unwrap();
    assert_eq!(documentation_names(&root), ["API.md", "DEVELOPMENT.md"]);
}
