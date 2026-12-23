    #[test]
    fn interleaved_workspaces() {
        let a = "a".repeat(256);
        let b = "b".repeat(256);
        let first = read(1, "one", "v1", &a);
        let last = read(3, "one", "v1", &a);
        let full = omitted(vec![
            first.clone(),
            read(2, "two", "v2", &b),
            last.clone(),
        ]);
        let mut partial = read(2, "two", "v2", &b);
        result(&mut partial[1])["truncated"] = json!(true);
        let truncated = omitted(vec![first.clone(), partial, last]);
        let different_revision = omitted(vec![first, read(2, "two", "v2", &a)]);
        assert_eq!((full, truncated, different_revision), EXPECTED_EFFECTS);
    }
