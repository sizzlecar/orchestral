#[cfg(test)]
mod review_probe {
    use super::*;
    use serde_json::json;

    fn requirement(dir: &std::path::Path) -> CommandVerification {
        CommandVerification {
            command: "test -f ready".to_owned(),
            workdir: dir.display().to_string(),
            allow_default_workdir: false,
        }
    }

    fn run(req: &CommandVerification, dir: &std::path::Path) -> Evidence {
        let status = std::process::Command::new("/bin/sh")
            .args(["-c", &req.command])
            .current_dir(dir)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(0));
        if !req.matches(&json!({"cmd":req.command,"workdir":dir})) {
            return Evidence::Missing;
        }
        Evidence::observe(&ProcessObservation {
            alive: false,
            exit_code: Some(0),
            session_id: None,
        })
    }

    #[test]
    fn invalid_config_and_pending() {
        let mut req = requirement(std::path::Path::new("/workspace"));
        assert!(!req.matches(&json!({"cmd":req.command})));
        assert!(!req.matches(&json!({"cmd":req.command,"workdir":req.workdir,"tty":true})));
        req.workdir = ".".into();
        assert!(req
            .validate(None)
            .unwrap_err()
            .to_string()
            .contains("absolute workspace"));
        req.workdir = "/workspace".into();
        req.command = " ".into();
        assert!(req
            .validate(None)
            .unwrap_err()
            .to_string()
            .contains("absolute workspace"));
        let mut pending = Evidence::observe(&ProcessObservation {
            alive: true,
            exit_code: None,
            session_id: Some(7),
        });
        assert!(pending == Evidence::Pending(7));
        pending.invalidate();
        assert!(pending == Evidence::Stale);
    }

    #[test]
    fn edit_after_success() {
        let root = tempfile::tempdir().unwrap();
        let ready = root.path().join("ready");
        std::fs::write(&ready, b"").unwrap();
        let mut evidence = run(&requirement(root.path()), root.path());
        assert!(evidence == Evidence::Passed);
        std::fs::remove_file(ready).unwrap();
        evidence.invalidate();
        assert!(
            evidence
                .issue()
                .is_some_and(|msg| msg.starts_with("verification_stale:")),
            "completed check survived an edit"
        );
    }

    #[test]
    fn other_workdir() {
        let primary = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        std::fs::write(other.path().join("ready"), b"").unwrap();
        let evidence = run(&requirement(primary.path()), other.path());
        assert!(
            evidence
                .issue()
                .is_some_and(|msg| msg.starts_with("verification_missing:")),
            "accepted another directory's successful command"
        );
    }
}
