#[cfg(test)]
mod review_probe {
    use super::*;
    use orchestral_core::model_protocol::ModelToolCallId;
    use serde_json::json;

    fn read(n: u8, workspace: &str, revision: &str, body: &str) -> [ModelMessage; 2] {
        let call_id = ModelToolCallId::new(format!("read-{n}"));
        [
            ModelMessage {
                role: ModelRole::Assistant,
                content: vec![ModelContent::ToolCall {
                    call_id: call_id.clone(),
                    name: "file_read".into(),
                    arguments: json!({"path":"src/lib.rs", "workspace":workspace}),
                    extensions: Default::default(),
                }],
            },
            ModelMessage {
                role: ModelRole::Tool,
                content: vec![ModelContent::ToolResult {
                    call_id,
                    result: json!({
                        "path":"src/lib.rs", "workspace":workspace, "revision":revision,
                        "start_line":1, "eof":true, "truncated":false, "content":body
                    }),
                    is_error: false,
                }],
            },
        ]
    }

    fn result(tool: &mut ModelMessage) -> &mut Value {
        let ModelContent::ToolResult { result, .. } = &mut tool.content[0] else {
            panic!("missing result")
        };
        result
    }

    fn omitted(mut reads: Vec<[ModelMessage; 2]>) -> bool {
        let [assistant, durable] = reads.last().unwrap().clone();
        let mut visible = VisibleReads::default();
        for [call, output] in &mut reads {
            visible.observe(call, output);
        }
        let mut view: Vec<_> = reads.into_iter().flatten().collect();
        assert!(ends_with_exchange(&view, &assistant, &durable));
        let fields = result(view.last_mut().unwrap());
        let referenced = fields["content_unchanged_since_full_read"] == true;
        assert_eq!(fields.get("content").is_none(), referenced);
        if referenced {
            assert!(!ends_with_exchange(
                &view[view.len() - 2..],
                &assistant,
                &durable
            ));
        } else {
            assert_eq!(view.last(), Some(&durable));
        }
        referenced
    }

    #[test]
    fn boundaries_and_recovery() {
        let text = "x".repeat(256);
        let first = read(1, "one", "v1", &text);
        let second = read(2, "one", "v1", &text);
        assert!(omitted(vec![first.clone(), second.clone()]));
        assert!(!omitted(vec![second.clone()]));
        let short = &text[..255];
        assert!(!omitted(vec![
            read(1, "one", "v1", short),
            read(2, "one", "v1", short)
        ]));
        for (key, value) in [
            ("start_line", json!(2)),
            ("eof", json!(false)),
            ("truncated", json!(true)),
        ] {
            let mut partial = read(3, "one", "v1", &text);
            result(&mut partial[1])[key] = value;
            assert!(!omitted(vec![first.clone(), partial.clone()]));
            assert!(!omitted(vec![first.clone(), partial, second.clone()]));
        }
    }

    #[test]
    fn separate_workspaces() {
        let text = "a".repeat(256);
        assert!(
            !omitted(vec![
                read(1, "one", "v1", &text),
                read(2, "two", "v1", &text)
            ]),
            "unexpected reference across workspaces"
        );
    }

    #[test]
    fn require_both_fields() {
        let text = "a".repeat(256);
        let first = read(1, "one", "v1", &text);
        let changed_revision = omitted(vec![first.clone(), read(2, "one", "v2", &text)]);
        let changed_body = omitted(vec![first, read(2, "one", "v1", &"b".repeat(256))]);
        assert_eq!(
            (changed_revision, changed_body),
            (false, false),
            "unexpected reference after one field changed"
        );
    }
}
