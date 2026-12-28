use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use orchestral_core::agent_protocol::wire::{Digest, RunId};
use orchestral_core::tool_protocol::{
    ApprovalPolicy, EffectScope, EnvironmentPolicy, FilesystemPolicy, HostApprovalVerifier,
    HostToolPolicy, InMemoryApprovalCapabilityStore, NetworkPolicy, ProcessPolicy, RunToolGrant,
    SandboxPolicy, ToolCallId, ToolId, ToolInvocation, ToolOutcome, ToolOutput, ToolPolicyBounds,
    ToolRestriction,
};
use orchestral_runtime::tools::{
    guarded_file_read_descriptor, guarded_file_search_descriptor, guarded_text_search_descriptor,
    GuardedFileReadExecutor, GuardedFileSearchExecutor, GuardedTextSearchExecutor,
};
use orchestral_runtime::{GuardedToolResult, GuardedToolRuntime};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

const SIGNING_KEY: &[u8] = b"guarded-inspection-test-signing-key";

#[path = "guarded_inspection/file_write_precondition.rs"]
mod file_write_precondition;

fn temp_workspace(label: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("orchestral-{label}-{}", uuid::Uuid::new_v4()));
    fs::create_dir_all(&path).unwrap();
    fs::canonicalize(path).unwrap()
}

fn bounds(workspace: &Path, max_output_bytes: u64) -> ToolPolicyBounds {
    ToolPolicyBounds {
        allowed_effects: BTreeSet::from([EffectScope::FilesystemRead]),
        approval: ApprovalPolicy::NotRequired,
        sandbox: SandboxPolicy {
            required: false,
            allowed_profiles: BTreeSet::from(["workspace_read".to_owned()]),
        },
        process: ProcessPolicy::default(),
        filesystem: FilesystemPolicy {
            readable_roots: BTreeSet::from([workspace.to_string_lossy().into_owned()]),
            writable_roots: BTreeSet::new(),
        },
        network: NetworkPolicy::default(),
        environment: EnvironmentPolicy::default(),
        allowed_credentials: BTreeSet::new(),
        max_timeout_ms: Some(5_000),
        max_output_bytes: Some(max_output_bytes),
    }
}

fn new_runtime(bounds: ToolPolicyBounds) -> GuardedToolRuntime<InMemoryApprovalCapabilityStore> {
    let verifier =
        HostApprovalVerifier::new(SIGNING_KEY, InMemoryApprovalCapabilityStore::default()).unwrap();
    GuardedToolRuntime::new(HostToolPolicy { bounds }, verifier).unwrap()
}

async fn invoke(
    runtime: &GuardedToolRuntime<InMemoryApprovalCapabilityStore>,
    bounds: ToolPolicyBounds,
    call: &str,
    tool_id: &str,
    arguments: Value,
) -> GuardedToolResult {
    runtime
        .invoke(
            ToolInvocation {
                run_id: RunId::new("inspection-run"),
                call_id: ToolCallId::new(call),
                tool_id: ToolId::new(tool_id),
                arguments,
            },
            RunToolGrant { bounds },
            None,
            CancellationToken::new(),
        )
        .await
}

fn completed(result: GuardedToolResult) -> Value {
    match result {
        GuardedToolResult::Outcome {
            outcome:
                ToolOutcome::Completed {
                    output: ToolOutput::Inline(output),
                },
            cached: false,
        } => output,
        other => panic!("expected completed inline Tool result, got {other:?}"),
    }
}

#[tokio::test]
async fn default_file_read_finishes_a_short_tail_without_changing_explicit_ranges() {
    let workspace = temp_workspace("short-tail");
    let policy = bounds(&workspace, 32 * 1024);
    let runtime = new_runtime(policy.clone());
    runtime
        .register(
            guarded_file_read_descriptor(ToolRestriction {
                bounds: policy.clone(),
            }),
            Arc::new(
                GuardedFileReadExecutor::new(&workspace)
                    .unwrap()
                    .with_default_page_budget(Some(16 * 1024)),
            ),
        )
        .unwrap();
    let body = "sample\r\n".repeat(400);
    for (index, tail) in ["}\n", "界\r\nβ", &"z".repeat(1024)]
        .into_iter()
        .enumerate()
    {
        let path = format!("sample-{index}");
        let source = format!("{body}{tail}");
        fs::write(workspace.join(&path), &source).unwrap();
        for explicit in [true, false] {
            let mut args = json!({"path":path});
            if explicit {
                args["limit"] = json!(400);
            }
            let result = completed(
                invoke(
                    &runtime,
                    policy.clone(),
                    &format!("tail-{index}-{explicit}"),
                    "orchestral/file_read/v3",
                    args,
                )
                .await,
            );
            let expected = if explicit { &body } else { &source };
            assert_eq!(result["eof"], !explicit);
            assert_eq!(result["truncated"], explicit);
            assert_eq!(result["content"], expected.as_str());
            assert_eq!(result["scanned_bytes"], expected.len());
            assert_eq!(result["next_offset"], expected.lines().count() + 1);
            assert_eq!(result["end_line"], expected.lines().count());
            assert_eq!(
                result["content_digest"],
                json!(Digest::sha256(expected.as_bytes()))
            );
        }
    }
    fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn default_file_read_keeps_partial_evidence_when_the_tail_cannot_fit() {
    let workspace = temp_workspace("long-tail");
    let body = "x\n".repeat(400);
    for (i, (suffix, cap, inline)) in [
        (vec![b'y'; 1025], 8192, 8192),
        (vec![0xff], 8192, 8192),
        (vec![b'y'; 1024], 3072, 8192),
        (vec![b'"'; 1024], 8192, 2048),
    ]
    .into_iter()
    .enumerate()
    {
        let path = format!("page-{i}");
        fs::write(workspace.join(&path), [body.as_bytes(), &suffix].concat()).unwrap();
        let policy = bounds(&workspace, cap);
        let runtime = new_runtime(policy.clone());
        runtime
            .register(
                guarded_file_read_descriptor(ToolRestriction {
                    bounds: policy.clone(),
                }),
                Arc::new(
                    GuardedFileReadExecutor::new(&workspace)
                        .unwrap()
                        .with_default_page_budget(Some(inline)),
                ),
            )
            .unwrap();
        let result = completed(
            invoke(
                &runtime,
                policy,
                &format!("page-{i}"),
                "orchestral/file_read/v3",
                json!({"path":path}),
            )
            .await,
        );
        assert_eq!(result["eof"], false);
        assert_eq!(result["truncated"], true);
        assert_eq!(result["content"], body);
        assert_eq!(result["next_offset"], 401);
        assert_eq!(result["end_line"], 400);
        assert_eq!(result["truncated_line_numbers"], json!([]));
    }
    fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn file_read_reports_only_clipped_lines_on_the_returned_page() {
    let workspace = temp_workspace("clip-page");
    let path = workspace.join("log.txt");
    let prefix = "header\n".repeat(3);
    let long = "字".repeat(25000);
    for (id, host, inline) in [("host", 8192, None), ("model", 262144, Some(2048))] {
        let policy = bounds(&workspace, host);
        let runtime = new_runtime(policy.clone());
        runtime
            .register(
                guarded_file_read_descriptor(ToolRestriction {
                    bounds: policy.clone(),
                }),
                Arc::new(
                    GuardedFileReadExecutor::new(&workspace)
                        .unwrap()
                        .with_default_page_budget(inline),
                ),
            )
            .unwrap();
        fs::write(&path, format!("{prefix}{long}\nlast\n")).unwrap();
        let page = completed(
            invoke(
                &runtime,
                policy.clone(),
                id,
                "orchestral/file_read/v3",
                json!({"path":"log.txt","offset":2,"limit":8}),
            )
            .await,
        );
        assert_eq!(page["content"].as_str().unwrap().len(), 14, "{id}");
        assert_eq!(page["content"], "header\nheader\n");
        assert_eq!(page["end_line"], 3);
        assert_eq!(page["next_offset"], 4);
        assert_eq!(page["truncated_line_numbers"], json!([]), "{id}");
        assert_eq!(page["truncation_reasons"], json!(["byte_limit"]));
        assert_eq!(page["eof"], false);
        let rest = completed(
            invoke(
                &runtime,
                policy.clone(),
                &format!("{id}-rest"),
                "orchestral/file_read/v3",
                json!({"path":"log.txt","offset":page["next_offset"],"limit":1}),
            )
            .await,
        );
        assert_eq!(rest["truncated_line_numbers"], json!([4]));
        assert_eq!(rest["next_offset"], 5);
    }
    fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn file_read_marks_a_host_clipped_first_line_even_below_the_line_limit() {
    let workspace = temp_workspace("host-clipped");
    fs::write(
        workspace.join("log.txt"),
        format!("{}\nnext\n", "界".repeat(3500)),
    )
    .unwrap();
    let policy = bounds(&workspace, 8192);
    let runtime = new_runtime(policy.clone());
    runtime
        .register(
            guarded_file_read_descriptor(ToolRestriction {
                bounds: policy.clone(),
            }),
            Arc::new(GuardedFileReadExecutor::new(&workspace).unwrap()),
        )
        .unwrap();
    let page = completed(
        invoke(
            &runtime,
            policy,
            "clipped",
            "orchestral/file_read/v3",
            json!({"path":"log.txt"}),
        )
        .await,
    );
    assert_eq!(page["truncation_reasons"], json!(["byte_limit"]));
    assert_eq!(page["truncated_line_numbers"], json!([1]));
    assert_eq!(page["next_offset"], 2);
    assert!(page["content"]
        .as_str()
        .unwrap()
        .ends_with("… [output truncated]\n"));
    fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn file_read_pages_lines_and_reports_long_line_truncation_without_looping() {
    let workspace = temp_workspace("read-lines");
    let long_line = "界".repeat(30_000);
    fs::write(
        workspace.join("source.rs"),
        format!("first\n{long_line}\nafter\n"),
    )
    .unwrap();
    let policy = bounds(&workspace, 8 * 1024);
    let runtime = new_runtime(policy.clone());
    let descriptor = guarded_file_read_descriptor(ToolRestriction {
        bounds: policy.clone(),
    });
    descriptor.validate().unwrap();
    for forbidden in ["approval", "sandbox", "readable_roots", "max_bytes"] {
        assert!(descriptor.model_schema.input_schema["properties"]
            .get(forbidden)
            .is_none());
    }
    runtime
        .register(
            descriptor,
            Arc::new(GuardedFileReadExecutor::new(&workspace).unwrap()),
        )
        .unwrap();

    let first = completed(
        invoke(
            &runtime,
            policy.clone(),
            "read-first",
            "orchestral/file_read/v3",
            json!({"path": "source.rs", "limit": 1}),
        )
        .await,
    );
    assert_eq!(first["content"], "first\n");
    assert_eq!(first["next_offset"], 2);
    assert_eq!(first["eof"], false);

    let long = completed(
        invoke(
            &runtime,
            policy.clone(),
            "read-long",
            "orchestral/file_read/v3",
            json!({"path": "source.rs", "offset": 2, "limit": 1}),
        )
        .await,
    );
    assert_eq!(long["end_line"], 2);
    assert_eq!(long["next_offset"], 3);
    assert!(long["content"].as_str().unwrap().len() < 8 * 1024);
    assert!(long["truncation_reasons"]
        .as_array()
        .unwrap()
        .contains(&json!("line_too_long")));
    assert!(long["truncation_reasons"]
        .as_array()
        .unwrap()
        .contains(&json!("byte_limit")));
    assert_eq!(long["truncated_line_numbers"], json!([2]));

    let after = completed(
        invoke(
            &runtime,
            policy.clone(),
            "read-after",
            "orchestral/file_read/v3",
            json!({"path": "source.rs", "offset": long["next_offset"], "limit": 10}),
        )
        .await,
    );
    assert_eq!(after["content"], "after\n");
    assert_eq!(after["eof"], true);
    assert_eq!(after["revision"], first["revision"]);

    let absolute = invoke(
        &runtime,
        policy.clone(),
        "read-absolute",
        "orchestral/file_read/v3",
        json!({"path": workspace.join("source.rs")}),
    )
    .await;
    assert!(matches!(
        absolute,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Rejected { ref code, .. },
            ..
        } if code == "workspace_path_absolute"
    ));

    let past_end = invoke(
        &runtime,
        policy,
        "read-past-end",
        "orchestral/file_read/v3",
        json!({"path": "source.rs", "offset": 99}),
    )
    .await;
    assert!(matches!(
        past_end,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Rejected { ref code, .. },
            ..
        } if code == "file_read_offset_out_of_range"
    ));
    fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn file_read_truncates_long_utf8_final_lines_at_scalar_boundaries() {
    let workspace = temp_workspace("read-utf8-final-line");
    // Each prefix reaches the 64 KiB line cap inside a 2-, 3-, or 4-byte scalar.
    let sources = [
        format!("a{}", "é".repeat(40_000)),
        "界".repeat(30_000),
        format!("a{}", "🦀".repeat(20_000)),
    ];
    for output_limit in [8 * 1024, 128 * 1024] {
        let policy = bounds(&workspace, output_limit);
        let runtime = new_runtime(policy.clone());
        runtime
            .register(
                guarded_file_read_descriptor(ToolRestriction {
                    bounds: policy.clone(),
                }),
                Arc::new(GuardedFileReadExecutor::new(&workspace).unwrap()),
            )
            .unwrap();
        for (source_index, source) in sources.iter().enumerate() {
            for (ending_index, ending) in ["", "\n", "\r\n"].into_iter().enumerate() {
                let original = format!("{source}{ending}");
                let path = format!("source-{source_index}-{ending_index}.rs");
                fs::write(workspace.join(&path), &original).unwrap();
                let output = completed(
                    invoke(
                        &runtime,
                        policy.clone(),
                        &format!("read-{source_index}-{ending_index}"),
                        "orchestral/file_read/v3",
                        json!({"path": path, "limit": 1}),
                    )
                    .await,
                );
                let content = output["content"].as_str().unwrap();
                let byte_limited = output_limit == 8 * 1024;
                let marker = if byte_limited {
                    "… [output truncated]\n"
                } else {
                    "… [line truncated]\n"
                };
                let prefix = content.strip_suffix(marker).unwrap();
                assert!(!prefix.is_empty());
                assert!(original.starts_with(prefix));
                assert!(content.len() < output_limit as usize);
                assert_eq!(output["start_line"], 1);
                assert_eq!(output["end_line"], 1);
                assert_eq!(output["next_offset"], 2);
                assert_eq!(output["eof"], true);
                assert_eq!(output["truncated"], true);
                assert_eq!(output["truncated_line_numbers"], json!([1]));
                assert_eq!(output["file_size_bytes"], original.len());
                assert_eq!(output["scanned_bytes"], original.len());
                let reasons = output["truncation_reasons"].as_array().unwrap();
                assert!(reasons.contains(&json!("line_too_long")));
                assert_eq!(reasons.contains(&json!("byte_limit")), byte_limited);
                assert!(!reasons.contains(&json!("line_limit")));
                assert_eq!(
                    output["content_digest"],
                    json!(Digest::sha256(content.as_bytes()))
                );
                assert_ne!(
                    output["content_digest"],
                    json!(Digest::sha256(original.as_bytes()))
                );
                assert!(output["revision"].as_str().is_some());
                assert_eq!(output["path"], path);
                assert_eq!(output["workspace"], workspace.to_string_lossy().as_ref());
            }
        }
    }
    fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn file_read_rejects_invalid_utf8_even_beyond_the_retained_prefix() {
    let workspace = temp_workspace("read-invalid-utf8-tail");
    let policy = bounds(&workspace, 8 * 1024);
    let runtime = new_runtime(policy.clone());
    runtime
        .register(
            guarded_file_read_descriptor(ToolRestriction {
                bounds: policy.clone(),
            }),
            Arc::new(GuardedFileReadExecutor::new(&workspace).unwrap()),
        )
        .unwrap();
    for (tail_index, tail) in [&[0xff][..], &[0xf0, 0x9f][..]].into_iter().enumerate() {
        for (ending_index, ending) in ["", "\n"].into_iter().enumerate() {
            let mut source = "界".repeat(30_000).into_bytes();
            source.extend_from_slice(tail);
            source.extend_from_slice(ending.as_bytes());
            let path = format!("invalid-{tail_index}-{ending_index}.rs");
            fs::write(workspace.join(&path), source).unwrap();
            let result = invoke(
                &runtime,
                policy.clone(),
                &format!("read-invalid-{tail_index}-{ending_index}"),
                "orchestral/file_read/v3",
                json!({"path": path}),
            )
            .await;
            assert!(matches!(
                result,
                GuardedToolResult::Outcome {
                    outcome: ToolOutcome::Failed { ref code, .. }, ..
                } if code == "file_not_utf8"
            ));
        }
    }
    fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn glob_directory_hits_are_distinct_and_reusable_as_search_roots() {
    let workspace = temp_workspace("directory-hits");
    fs::create_dir_all(workspace.join("a/Reports")).unwrap();
    fs::create_dir_all(workspace.join("b")).unwrap();
    fs::write(workspace.join("a/Reports/readme.txt"), "retained").unwrap();
    fs::write(workspace.join("b/reports"), "file").unwrap();
    let policy = bounds(&workspace, 64 * 1024);
    let runtime = new_runtime(policy.clone());
    runtime
        .register(
            guarded_file_search_descriptor(ToolRestriction {
                bounds: policy.clone(),
            }),
            Arc::new(GuardedFileSearchExecutor::new(&workspace).unwrap()),
        )
        .unwrap();

    let find = |id, args| {
        invoke(
            &runtime,
            policy.clone(),
            id,
            "orchestral/file_search/v1",
            args,
        )
    };
    let files = completed(find("files", json!({"pattern":"reports","case_sensitive":false})).await);
    assert_eq!(files["matches"], json!(["b/reports"]));

    let both = json!({"pattern":"reports","case_sensitive":false,"include_directories":true});
    let mixed = completed(find("both", both.clone()).await);
    assert_eq!(mixed["matches"], json!(["a/Reports/", "b/reports"]));
    let mut limited = both;
    limited["limit"] = json!(1);
    let page = completed(find("first", limited).await);
    assert_eq!(page["completeness"], "partial");
    assert_eq!(page["matches"], json!(["a/Reports/"]));

    let nested = completed(
        find(
            "nested",
            json!({"path":page["matches"][0],"pattern":"*.txt"}),
        )
        .await,
    );
    assert_eq!(nested["matches"], json!(["a/Reports/readme.txt"]));
    fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn file_search_is_gitignore_aware_stable_and_explicitly_partial_at_limits() {
    let workspace = temp_workspace("file-search");
    fs::create_dir_all(workspace.join("src/nested")).unwrap();
    fs::create_dir_all(workspace.join(".hidden")).unwrap();
    fs::create_dir_all(workspace.join("ignored")).unwrap();
    fs::create_dir_all(workspace.join("target")).unwrap();
    fs::write(workspace.join(".gitignore"), "ignored/\nsrc/ignored.rs\n").unwrap();
    fs::write(workspace.join("src/lib.rs"), "pub fn root() {}\n").unwrap();
    fs::write(workspace.join("src/ignored.rs"), "IGNORED\n").unwrap();
    fs::write(workspace.join("src/nested/mod.rs"), "pub fn nested() {}\n").unwrap();
    fs::write(
        workspace.join(".hidden/config.rs"),
        "const HIDDEN: bool = true;\n",
    )
    .unwrap();
    fs::write(workspace.join("ignored/secret.rs"), "SECRET\n").unwrap();
    fs::write(workspace.join("target/generated.rs"), "GENERATED\n").unwrap();
    let policy = bounds(&workspace, 64 * 1024);
    let runtime = new_runtime(policy.clone());
    let descriptor = guarded_file_search_descriptor(ToolRestriction {
        bounds: policy.clone(),
    });
    descriptor.validate().unwrap();
    runtime
        .register(
            descriptor,
            Arc::new(GuardedFileSearchExecutor::new(&workspace).unwrap()),
        )
        .unwrap();

    let all = completed(
        invoke(
            &runtime,
            policy.clone(),
            "find-all",
            "orchestral/file_search/v1",
            json!({"pattern": "**/*.rs"}),
        )
        .await,
    );
    assert_eq!(
        all["matches"],
        json!([".hidden/config.rs", "src/lib.rs", "src/nested/mod.rs"])
    );
    assert_eq!(all["completeness"], "complete");

    let limited = completed(
        invoke(
            &runtime,
            policy.clone(),
            "find-limited",
            "orchestral/file_search/v1",
            json!({"pattern": "**/*.rs", "limit": 1}),
        )
        .await,
    );
    assert_eq!(limited["matches"], json!([".hidden/config.rs"]));
    assert_eq!(limited["completeness"], "partial");
    assert!(limited["partial_reasons"]
        .as_array()
        .unwrap()
        .contains(&json!("result_limit")));
    assert!(!limited["refinement"].as_str().unwrap().is_empty());

    let scoped = completed(
        invoke(
            &runtime,
            policy.clone(),
            "find-scoped",
            "orchestral/file_search/v1",
            json!({"pattern": "**/*.rs", "path": "src"}),
        )
        .await,
    );
    assert_eq!(
        scoped["matches"],
        json!(["src/lib.rs", "src/nested/mod.rs"])
    );

    let escaped = invoke(
        &runtime,
        policy,
        "find-escape",
        "orchestral/file_search/v1",
        json!({"pattern": "*", "path": "../"}),
    )
    .await;
    assert!(matches!(
        escaped,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Rejected { ref code, .. },
            ..
        } if code == "workspace_path_escape"
    ));
    fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn partial_globs_show_different_branches_and_parents_inside_the_requested_directory() {
    let workspace = temp_workspace("glob-sample");
    let scope = workspace.join("packages");
    for dir in ["a/one", "a/two", "a/three", "b", "z", "ignored", "target"] {
        fs::create_dir_all(scope.join(dir)).unwrap();
        fs::write(scope.join(dir).join("first.rs"), "").unwrap();
    }
    fs::write(workspace.join(".gitignore"), "ignored/\n").unwrap();
    fs::write(workspace.join("outside.rs"), "").unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(workspace.join("outside.rs"), scope.join("alias.rs")).unwrap();
    for i in 0..16 {
        fs::write(
            scope.join(format!("a/one/other-{i:02}-long-filename.rs")),
            "",
        )
        .unwrap();
    }
    for (limit, bytes, reason) in [
        (3, 8192, "result_limit"),
        (5, 8192, "result_limit"),
        (21, 4608, "output_limit"),
        (21, 8192, ""),
    ] {
        let policy = bounds(&workspace, bytes);
        let runtime = new_runtime(policy.clone());
        runtime
            .register(
                guarded_file_search_descriptor(ToolRestriction {
                    bounds: policy.clone(),
                }),
                Arc::new(GuardedFileSearchExecutor::new(&workspace).unwrap()),
            )
            .unwrap();
        let mut previous = None;
        for call in ["sample", "repeat"] {
            let page = completed(
                invoke(
                    &runtime,
                    policy.clone(),
                    call,
                    "orchestral/file_search/v1",
                    json!({"pattern":"**/*.rs", "path":"packages", "limit":limit}),
                )
                .await,
            );
            let paths: Vec<_> = page["matches"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap())
                .collect();
            assert!(paths.windows(2).all(|p| p[0] < p[1]));
            assert!(
                paths.contains(&"packages/b/first.rs") && paths.contains(&"packages/z/first.rs"),
                "{paths:?}"
            );
            assert_eq!(
                paths
                    .iter()
                    .filter(|path| path.ends_with("/first.rs"))
                    .count(),
                limit.min(5)
            );
            assert_eq!(page["stats"]["scanned_bytes"], 0);
            assert!(serde_json::to_vec(&page).unwrap().len() <= bytes as usize);
            if reason.is_empty() {
                assert_eq!(page["completeness"], "complete");
                assert_eq!(paths.len(), limit);
            } else {
                assert_eq!(page["partial_reasons"], json!([reason]));
                if reason == "output_limit" {
                    assert!(paths.len() < limit);
                } else {
                    assert_eq!(paths.len(), limit);
                }
            }
            if let Some(last) = previous.replace(page.clone()) {
                assert_eq!(last, page);
            }
        }
    }
    fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn search_ignore_resolution_never_reads_rules_above_the_workspace() {
    let parent = temp_workspace("search-ignore-boundary");
    fs::write(parent.join(".gitignore"), "*\n").unwrap();
    let workspace = parent.join("workspace");
    fs::create_dir_all(workspace.join("src")).unwrap();
    fs::write(workspace.join("src/visible.rs"), "VISIBLE\n").unwrap();
    let workspace = fs::canonicalize(&workspace).unwrap();
    let policy = bounds(&workspace, 64 * 1024);
    let runtime = new_runtime(policy.clone());
    runtime
        .register(
            guarded_file_search_descriptor(ToolRestriction {
                bounds: policy.clone(),
            }),
            Arc::new(GuardedFileSearchExecutor::new(&workspace).unwrap()),
        )
        .unwrap();
    runtime
        .register(
            guarded_text_search_descriptor(ToolRestriction {
                bounds: policy.clone(),
            }),
            Arc::new(GuardedTextSearchExecutor::new(&workspace).unwrap()),
        )
        .unwrap();

    let paths = completed(
        invoke(
            &runtime,
            policy.clone(),
            "ignore-boundary-paths",
            "orchestral/file_search/v1",
            json!({"pattern": "**/*.rs"}),
        )
        .await,
    );
    assert_eq!(paths["matches"], json!(["src/visible.rs"]));

    let text = completed(
        invoke(
            &runtime,
            policy,
            "ignore-boundary-text",
            "orchestral/text_search/v1",
            json!({"pattern": "VISIBLE", "literal": true}),
        )
        .await,
    );
    assert_eq!(text["count"], 1);
    assert_eq!(text["matches"][0]["path"], "src/visible.rs");
    fs::remove_dir_all(parent).unwrap();
}

#[tokio::test]
#[ignore = "Requires a disposable local search snapshot and recorded arguments"]
async fn replay_text_search_projection() {
    replay_search_projection("orchestral/text_search/v1").await;
}

#[tokio::test]
#[ignore = "Requires a disposable local search snapshot and recorded arguments"]
async fn replay_file_search_projection() {
    replay_search_projection("orchestral/file_search/v1").await;
}

async fn replay_search_projection(tool_id: &str) {
    let workspace = fs::canonicalize(std::env::var_os("ORCH_SEARCH_SNAPSHOT").unwrap()).unwrap();
    let max_bytes = std::env::var("ORCH_SEARCH_REPLAY_MAX_BYTES")
        .map(|value| value.parse::<u64>().unwrap())
        .unwrap_or(512 * 1024);
    let policy = bounds(&workspace, max_bytes);
    let runtime = new_runtime(policy.clone());
    runtime
        .register(
            guarded_file_search_descriptor(ToolRestriction {
                bounds: policy.clone(),
            }),
            Arc::new(GuardedFileSearchExecutor::new(&workspace).unwrap()),
        )
        .unwrap();
    runtime
        .register(
            guarded_text_search_descriptor(ToolRestriction {
                bounds: policy.clone(),
            }),
            Arc::new(GuardedTextSearchExecutor::new(&workspace).unwrap()),
        )
        .unwrap();
    let queries: Vec<Value> =
        serde_json::from_str(&std::env::var("ORCH_SEARCH_QUERIES").unwrap()).unwrap();
    for (index, arguments) in queries.into_iter().enumerate() {
        let invocation = ToolInvocation {
            run_id: RunId::new("inspection-run"),
            call_id: ToolCallId::new(format!("replay-{index}")),
            tool_id: ToolId::new(tool_id),
            arguments,
        };
        let started = std::time::Instant::now();
        let output = completed(
            runtime
                .invoke(
                    invocation.clone(),
                    RunToolGrant {
                        bounds: policy.clone(),
                    },
                    None,
                    CancellationToken::new(),
                )
                .await,
        );
        let view = runtime.project_model_output(&invocation, &output).unwrap();
        println!("scan {} {}", started.elapsed().as_micros(), output["stats"]);
        println!("projection {view}");
    }
}

#[tokio::test]
async fn byte_limited_search_keeps_other_files_and_skips_unaffordable_hits() {
    let workspace = temp_workspace("search-byte-budget");
    fs::write(workspace.join("a.rs"), "needle\n".repeat(30)).unwrap();
    fs::write(workspace.join("b.rs"), "needle second\n").unwrap();
    fs::write(workspace.join("c.rs"), "needle third\n").unwrap();
    let policy = bounds(&workspace, 6 * 1024);
    let runtime = new_runtime(policy.clone());
    runtime
        .register(
            guarded_text_search_descriptor(ToolRestriction {
                bounds: policy.clone(),
            }),
            Arc::new(GuardedTextSearchExecutor::new(&workspace).unwrap()),
        )
        .unwrap();
    for (id, limit) in [("bytes", 50), ("long", 50), ("both", 10)] {
        if id == "long" {
            fs::write(
                workspace.join("a.rs"),
                format!("needle {}\n{}", "文".repeat(1400), "needle\n".repeat(25)),
            )
            .unwrap();
        }
        let page = completed(
            invoke(
                &runtime,
                policy.clone(),
                id,
                "orchestral/text_search/v1",
                json!({"pattern":"needle","limit":limit}),
            )
            .await,
        );
        let hits = page["matches"].as_array().unwrap();
        assert_eq!(page["completeness"], "partial");
        assert_eq!(
            page["partial_reasons"],
            if id == "both" {
                json!(["output_limit", "result_limit"])
            } else {
                json!(["output_limit"])
            }
        );
        assert!(serde_json::to_vec(&page).unwrap().len() <= 6 * 1024);
        let paths = hits
            .iter()
            .map(|h| h["path"].as_str().unwrap())
            .collect::<BTreeSet<_>>();
        assert_eq!(paths, BTreeSet::from(["a.rs", "b.rs", "c.rs"]), "{id}");
        assert_eq!(hits[0]["line_number"], if id == "bytes" { 1 } else { 2 });
        assert!(hits.windows(2).all(|p| p[0]["path"] != p[1]["path"]
            || p[0]["line_number"].as_u64() < p[1]["line_number"].as_u64()));
    }
    fs::remove_dir_all(workspace).unwrap();
}

fn text_search_runtime(
    workspace: &Path,
) -> (
    GuardedToolRuntime<InMemoryApprovalCapabilityStore>,
    ToolPolicyBounds,
) {
    let policy = bounds(workspace, 64 * 1024);
    let runtime = new_runtime(policy.clone());
    runtime
        .register(
            guarded_text_search_descriptor(ToolRestriction {
                bounds: policy.clone(),
            }),
            Arc::new(GuardedTextSearchExecutor::new(workspace).unwrap()),
        )
        .unwrap();
    (runtime, policy)
}

#[tokio::test]
async fn text_search_matches_whole_lines_across_mixed_line_endings() {
    let workspace = temp_workspace("mixed-lines");
    let contents = "before\r\n状态: ok\r\nnext\n状态: ok\n\r\n状态: ok";
    fs::write(workspace.join("log"), contents).unwrap();
    let (runtime, policy) = text_search_runtime(&workspace);
    for (id, pattern, expected) in [
        ("anchored", "^状态: ok$", vec![2, 4, 6]),
        ("absolute", r"\A状态: ok\z", vec![2, 4, 6]),
        ("multiline", r"(?m)^状态: ok$", vec![2, 4, 6]),
        ("optional-cr", r"ok\r?$", vec![2, 4, 6]),
        ("bare-cr", r"ok\r$", vec![]),
        ("blank", "^$", vec![5]),
        ("suffix", "ok$", vec![2, 4, 6]),
    ] {
        let result = completed(
            invoke(
                &runtime,
                policy.clone(),
                id,
                "orchestral/text_search/v1",
                json!({"pattern": pattern, "context": 1}),
            )
            .await,
        );
        assert_eq!(result["completeness"], "complete", "{id}: {result}");
        assert_eq!(result["stats"]["scanned_bytes"], contents.len());
        let hits = result["matches"].as_array().unwrap();
        let numbers: Vec<_> = hits
            .iter()
            .map(|h| h["line_number"].as_u64().unwrap())
            .collect();
        assert_eq!(numbers, expected, "{id}: {result}");
        if id == "suffix" {
            assert_eq!(hits[0]["column"], 5);
            assert_eq!(hits[0]["match_start_byte"], 8);
            assert_eq!(hits[0]["match_end_byte"], 10);
            assert_eq!(hits[0]["context_before"], json!(["before"]));
            assert_eq!(hits[0]["context_after"], json!(["next"]));
        }
    }
    fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn text_search_does_not_match_between_cr_and_lf() {
    let workspace = temp_workspace("empty-matches");
    fs::write(workspace.join("words"), "a\r\na\nab\r\nab\n").unwrap();
    let (runtime, policy) = text_search_runtime(&workspace);
    let result = completed(
        invoke(
            &runtime,
            policy,
            "non-boundary",
            "orchestral/text_search/v1",
            json!({"pattern": r"\B"}),
        )
        .await,
    );
    assert_eq!(result["completeness"], "complete", "{result}");
    assert_eq!(result["count"], 2, "{result}");
    for (hit, line) in result["matches"].as_array().unwrap().iter().zip([3, 4]) {
        assert_eq!(hit["line_number"], line);
        assert_eq!(hit["match_start_byte"], 1);
        assert_eq!(hit["match_end_byte"], 1);
    }
    fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn text_search_byte_patterns_keep_unicode_previews_valid() {
    let workspace = temp_workspace("byte-pattern");
    fs::write(
        workspace.join("sample"),
        format!("a中b\n{}中b\n", "a".repeat(2500)),
    )
    .unwrap();
    let (runtime, policy) = text_search_runtime(&workspace);
    for (id, pattern, offset) in [
        ("lead-byte", r"(?-u:\xE4)", 0),
        ("inner-byte", r"(?-u:\xB8)", 1),
    ] {
        let result = completed(
            invoke(
                &runtime,
                policy.clone(),
                id,
                "orchestral/text_search/v1",
                json!({"pattern": pattern}),
            )
            .await,
        );
        assert_eq!(result["count"], 2, "{result}");
        for (hit, prefix) in result["matches"].as_array().unwrap().iter().zip([1, 2500]) {
            assert_eq!(hit["column"], prefix + 1);
            assert_eq!(hit["match_start_byte"], prefix + offset);
            assert_eq!(hit["match_end_byte"], prefix + offset + 1);
            assert!(hit["preview"].as_str().unwrap().contains('中'));
        }
    }
    fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn text_search_explains_line_boundaries_without_converting_the_query() {
    let workspace = temp_workspace("line-boundary");
    fs::write(workspace.join("example"), "alpha\nbeta\nalpha\\nbeta\n").unwrap();
    let (runtime, policy) = text_search_runtime(&workspace);
    for (id, pattern, literal) in [
        ("escaped", r"alpha\nbeta", false),
        ("hex", r"alpha\x0Abeta", false),
        ("actual", "alpha\nbeta", false),
        ("fixed", "alpha\nbeta", true),
    ] {
        let result = invoke(
            &runtime,
            policy.clone(),
            id,
            "orchestral/text_search/v1",
            json!({"pattern": pattern, "literal": literal}),
        )
        .await;
        assert!(
            matches!(&result, GuardedToolResult::Outcome {
            outcome: ToolOutcome::Rejected {code, message, ..}, ..
        } if code == "text_search_pattern_invalid" && message.contains("one line")
            && message.contains("context") && !message.contains("literal=true")),
            "{id}: {result:?}"
        );
    }
    let literal = completed(
        invoke(
            &runtime,
            policy.clone(),
            "backslash",
            "orchestral/text_search/v1",
            json!({"pattern": r"alpha\nbeta", "literal":true}),
        )
        .await,
    );
    assert_eq!(literal["count"], 1);
    assert_eq!(literal["matches"][0]["line_number"], 3);
    let context = completed(
        invoke(
            &runtime,
            policy,
            "single",
            "orchestral/text_search/v1",
            json!({"pattern":"^alpha$", "context":1}),
        )
        .await,
    );
    assert_eq!(context["count"], 1);
    assert_eq!(context["matches"][0]["context_after"], json!(["beta"]));
    fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn partial_text_search_samples_nested_parents_within_each_branch() {
    let workspace = temp_workspace("nested-search");
    for dir in ["modules/a/core", "modules/a/io", "modules/b"] {
        fs::create_dir_all(workspace.join(dir)).unwrap();
        for leaf in ["one", "two", "zero"] {
            fs::write(workspace.join(dir).join(leaf), "found\n").unwrap();
        }
    }
    let policy = bounds(&workspace, 64 * 1024);
    let runtime = new_runtime(policy.clone());
    runtime
        .register(
            guarded_text_search_descriptor(ToolRestriction {
                bounds: policy.clone(),
            }),
            Arc::new(GuardedTextSearchExecutor::new(&workspace).unwrap()),
        )
        .unwrap();
    for (id, root, limit, parents) in [
        ("whole", ".", 3, 3),
        ("subtree", "modules", 2, 2),
        ("nested", "modules", 3, 3),
        ("full", "modules", 9, 3),
    ] {
        let page = completed(
            invoke(
                &runtime,
                policy.clone(),
                id,
                "orchestral/text_search/v1",
                json!({"pattern":"found","path":root,"limit":limit}),
            )
            .await,
        );
        let paths: Vec<_> = page["matches"]
            .as_array()
            .unwrap()
            .iter()
            .map(|hit| std::path::Path::new(hit["path"].as_str().unwrap()))
            .collect();
        assert_eq!(paths.len(), limit);
        let dirs: BTreeSet<_> = paths.iter().map(|path| path.parent().unwrap()).collect();
        assert_eq!(dirs.len(), parents, "{id}: {paths:?}");
        assert!(dirs.contains(std::path::Path::new("modules/b")));
        if limit == 9 {
            assert_eq!(page["completeness"], "complete");
            assert!(paths.is_sorted());
        } else {
            assert_eq!(page["partial_reasons"], json!(["result_limit"]));
        }
    }
    fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn broad_text_search_samples_files_across_subdirectories_before_repeating_lines() {
    let workspace = temp_workspace("broad-search");
    for dir in ["packages/alpha", "packages/zeta"] {
        fs::create_dir_all(workspace.join(dir)).unwrap();
    }
    for leaf in ["alpha/a", "alpha/b", "alpha/c", "alpha/d", "zeta/api"] {
        fs::write(
            workspace.join("packages").join(leaf),
            "before\nneedle\nafter\nneedle\n",
        )
        .unwrap();
    }
    let policy = bounds(&workspace, 64 * 1024);
    let runtime = new_runtime(policy.clone());
    runtime
        .register(
            guarded_text_search_descriptor(ToolRestriction {
                bounds: policy.clone(),
            }),
            Arc::new(GuardedTextSearchExecutor::new(&workspace).unwrap()),
        )
        .unwrap();
    for (id, limit) in [("limited", 3), ("extra", 6), ("exact", 10)] {
        let page = completed(
            invoke(
                &runtime,
                policy.clone(),
                id,
                "orchestral/text_search/v1",
                json!({"pattern":"needle","path":"packages","context":1,"limit":limit}),
            )
            .await,
        );
        let rows = page["matches"].as_array().unwrap();
        assert_eq!(rows.len(), limit);
        let paths = rows
            .iter()
            .map(|r| r["path"].as_str().unwrap())
            .collect::<BTreeSet<_>>();
        assert_eq!(paths.len(), limit.min(5));
        assert!(paths.contains("packages/zeta/api"));
        for hit in rows.iter().filter(|hit| hit["line_number"] == 2) {
            assert_eq!(hit["context_before"], json!(["before"]));
            assert_eq!(hit["context_after"], json!(["after"]));
        }
        if limit == 10 {
            assert_eq!(page["completeness"], "complete");
            assert_eq!(rows[0]["path"], "packages/alpha/a");
            assert_eq!(rows[1]["path"], "packages/alpha/a");
            assert_eq!(rows[9]["path"], "packages/zeta/api");
        } else {
            assert_eq!(page["partial_reasons"], json!(["result_limit"]));
        }
    }
    fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn text_search_locates_nearby_test_declarations_without_expanding_line_context() {
    let workspace = temp_workspace("test-locations");
    fs::write(
        workspace.join("adapter.rs"),
        "#[test]\nfn retains_expiry_on_import() {\n    let n = 3;\n    let x = decode_packet(n);\n    decode_packet(x);\n}\nfn helper() {\n    decode_packet(0);\n}\n",
    ).unwrap();
    fs::write(
        workspace.join("consumer.py"),
        "class Parse:\r\n    async def test_bad_unit(self):\r\n        n = 3\r\n        decode_packet(n)\r\n    def setup(self):\r\n        decode_packet(0)\r\n",
    ).unwrap();
    fs::write(
        workspace.join("notes.md"),
        "#[test]\nfn example() {\n    decode_packet(1);\n}\n",
    )
    .unwrap();
    fs::write(
        workspace.join("queue.rs"),
        "#[tokio::test(start_paused = true)]\nasync fn wakes_on_timer() {\n    decode_packet(2);\n}\n\
         #[test]\n#[cfg(unix)]\nfn local_socket() {\n    decode_packet(3);\n}\n",
    )
    .unwrap();
    let policy = bounds(&workspace, 64 * 1024);
    let runtime = new_runtime(policy.clone());
    runtime
        .register(
            guarded_text_search_descriptor(ToolRestriction {
                bounds: policy.clone(),
            }),
            Arc::new(GuardedTextSearchExecutor::new(&workspace).unwrap()),
        )
        .unwrap();
    let result = completed(
        invoke(
            &runtime,
            policy,
            "grep-declarations",
            "orchestral/text_search/v1",
            json!({"pattern":"decode_packet", "context":0}),
        )
        .await,
    );
    assert_eq!(result["count"], 8);
    let hits = result["matches"].as_array().unwrap();
    assert_eq!(
        hits[0]["nearby_test"],
        json!({"line_number":2,"name":"retains_expiry_on_import"})
    );
    assert_eq!(
        hits[3]["nearby_test"],
        json!({"line_number":2,"name":"test_bad_unit"})
    );
    for index in [1, 2, 4, 5] {
        assert!(hits[index].get("nearby_test").is_none());
    }
    assert_eq!(
        hits[6]["nearby_test"],
        json!({"line_number":2,"name":"wakes_on_timer"})
    );
    assert_eq!(
        hits[7]["nearby_test"],
        json!({"line_number":7,"name":"local_socket"})
    );
    for hit in hits {
        assert_eq!(hit["context_before"], json!([]));
        assert_eq!(hit["context_after"], json!([]));
    }
    fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn text_search_includes_short_test_excerpts_only_for_context_windows_missing_the_start() {
    let workspace = temp_workspace("test-prefix");
    fs::write(
        workspace.join("adapter.rs"),
        "#[test]\nfn imports() {\n    let n = 3;\n    let x = n;\n    decode_packet(x);\n}\n",
    )
    .unwrap();
    fs::write(
        workspace.join("consumer.py"),
        format!("def test_read():\r\n    val = '读'\r\n    x = val\r\n    decode_packet(x)\r\ndef test_long():\n    # {}\n    x = 1\n    decode_packet(x)\n", "读".repeat(250)),
    ).unwrap();
    let policy = bounds(&workspace, 64 * 1024);
    let runtime = new_runtime(policy.clone());
    runtime
        .register(
            guarded_text_search_descriptor(ToolRestriction {
                bounds: policy.clone(),
            }),
            Arc::new(GuardedTextSearchExecutor::new(&workspace).unwrap()),
        )
        .unwrap();
    for context in [0, 1, 3] {
        let result = completed(
            invoke(
                &runtime,
                policy.clone(),
                &format!("grep-prefix-{context}"),
                "orchestral/text_search/v1",
                json!({"pattern":"decode_packet", "context":context}),
            )
            .await,
        );
        let hits = result["matches"].as_array().unwrap();
        assert_eq!(hits.len(), 3);
        for hit in hits {
            assert_eq!(hit["context_before"].as_array().unwrap().len(), context);
            assert!(hit["nearby_test"]["name"].is_string());
        }
        if context == 1 {
            assert_eq!(
                hits[0]["nearby_test"]["source_excerpt"],
                json!("fn imports() {\n    let n = 3;\n    let x = n;\n    decode_packet(x);\n}")
            );
            assert_eq!(hits[0]["context_before"], json!(["    let x = n;"]));
            assert_eq!(
                hits[1]["nearby_test"]["source_excerpt"],
                json!("def test_read():\r\n    val = '读'\r\n    x = val\r\n    decode_packet(x)")
            );
        } else {
            assert!(hits
                .iter()
                .all(|h| h["nearby_test"].get("source_excerpt").is_none()));
        }
        assert!(hits[2]["nearby_test"].get("source_excerpt").is_none());
    }
    fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn text_search_preserves_pattern_whitespace_and_exact_spans() {
    let workspace = temp_workspace("search-spacing");
    fs::write(workspace.join("values"), "tagged\n标签 tag \n\t\tvalue\n").unwrap();
    let policy = bounds(&workspace, 64 * 1024);
    let runtime = new_runtime(policy.clone());
    runtime
        .register(
            guarded_text_search_descriptor(ToolRestriction {
                bounds: policy.clone(),
            }),
            Arc::new(GuardedTextSearchExecutor::new(&workspace).unwrap()),
        )
        .unwrap();

    for (id, pattern, literal, line, start, end) in [
        ("literal", " tag ", true, 2, 6, 11),
        ("regex", " t.g ", false, 2, 6, 11),
        ("indent", "\t\t", true, 3, 0, 2),
    ] {
        let result = completed(
            invoke(
                &runtime,
                policy.clone(),
                id,
                "orchestral/text_search/v1",
                json!({"pattern": pattern, "literal": literal}),
            )
            .await,
        );
        assert_eq!(result["count"], 1, "{id}");
        let hit = &result["matches"][0];
        assert_eq!(hit["line_number"], line);
        assert_eq!(hit["match_start_byte"], start);
        assert_eq!(hit["match_end_byte"], end);
    }
    fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn file_and_text_search_preserve_glob_whitespace() {
    let workspace = temp_workspace("search-glob");
    for name in [" visible.txt", "visible.txt"] {
        fs::write(workspace.join(name), "visible\n").unwrap();
    }
    let policy = bounds(&workspace, 64 * 1024);
    let runtime = new_runtime(policy.clone());
    let restriction = ToolRestriction {
        bounds: policy.clone(),
    };
    runtime
        .register(
            guarded_file_search_descriptor(restriction.clone()),
            Arc::new(GuardedFileSearchExecutor::new(&workspace).unwrap()),
        )
        .unwrap();
    runtime
        .register(
            guarded_text_search_descriptor(restriction),
            Arc::new(GuardedTextSearchExecutor::new(&workspace).unwrap()),
        )
        .unwrap();
    let files = completed(
        invoke(
            &runtime,
            policy.clone(),
            "filename",
            "orchestral/file_search/v1",
            json!({"pattern": " *.txt"}),
        )
        .await,
    );
    assert_eq!(files["matches"], json!([" visible.txt"]));
    let text = completed(
        invoke(
            &runtime,
            policy,
            "include",
            "orchestral/text_search/v1",
            json!({"pattern": "visible", "include": " *.txt"}),
        )
        .await,
    );
    assert_eq!(text["count"], 1);
    assert_eq!(text["matches"][0]["path"], " visible.txt");
    fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn text_search_preserves_requested_context_and_reports_the_cap() {
    let workspace = temp_workspace("search-context-cap");
    let lines = (0..21).map(|i| format!("line {i}")).collect::<Vec<_>>();
    fs::write(workspace.join("example"), lines.join("\n")).unwrap();
    let policy = bounds(&workspace, 64 * 1024);
    let runtime = new_runtime(policy.clone());
    runtime
        .register(
            guarded_text_search_descriptor(ToolRestriction {
                bounds: policy.clone(),
            }),
            Arc::new(GuardedTextSearchExecutor::new(&workspace).unwrap()),
        )
        .unwrap();
    for (context, returned) in [(0, 0), (5, 5), (8, 8), (25, 8)] {
        let result = completed(
            invoke(
                &runtime,
                policy.clone(),
                &format!("context-{context}"),
                "orchestral/text_search/v1",
                json!({"pattern": "^line 10$", "context": context}),
            )
            .await,
        );
        let hit = &result["matches"][0];
        assert_eq!(hit["context_before"], json!(&lines[10 - returned..10]));
        assert_eq!(hit["context_after"], json!(&lines[11..11 + returned]));
        if context == returned {
            assert_eq!(result["completeness"], "complete");
        } else {
            assert_eq!(result["completeness"], "partial");
            assert_eq!(result["partial_reasons"], json!(["context_limit"]));
            assert!(result["refinement"].as_str().unwrap().contains("file_read"));
        }
    }
    fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn text_search_retains_trailing_context_when_another_match_overflows_the_page() {
    let workspace = temp_workspace("search-context-overflow");
    fs::write(
        workspace.join("example"),
        "hit one\nhit two\n三\nhit four\nlast\n",
    )
    .unwrap();
    let policy = bounds(&workspace, 64 * 1024);
    let runtime = new_runtime(policy.clone());
    runtime
        .register(
            guarded_text_search_descriptor(ToolRestriction {
                bounds: policy.clone(),
            }),
            Arc::new(GuardedTextSearchExecutor::new(&workspace).unwrap()),
        )
        .unwrap();
    let result = completed(
        invoke(
            &runtime,
            policy,
            "limited",
            "orchestral/text_search/v1",
            json!({"pattern": "hit", "limit": 1, "context": 3}),
        )
        .await,
    );
    assert_eq!(result["count"], 1);
    assert_eq!(result["partial_reasons"], json!(["result_limit"]));
    assert_eq!(
        result["matches"][0]["context_after"],
        json!(["hit two", "三", "hit four"])
    );
    fs::remove_dir_all(workspace).unwrap();
}

#[tokio::test]
async fn text_search_supports_regex_literal_filters_context_and_binary_accounting() {
    let workspace = temp_workspace("text-search");
    fs::create_dir_all(workspace.join("src")).unwrap();
    fs::write(
        workspace.join("src/a.rs"),
        "before\n前缀 Needle   α\nafter\nneedle lower\n",
    )
    .unwrap();
    fs::write(workspace.join("src/b.txt"), "Needle   α\n").unwrap();
    fs::write(workspace.join("src/blob.bin"), b"Needle\0hidden").unwrap();
    let mut large_source = "let padding = 0;\n".repeat(180_000);
    large_source.push_str("const LARGE_NEEDLE: bool = true;\n");
    fs::write(workspace.join("src/large.rs"), large_source).unwrap();
    let policy = bounds(&workspace, 64 * 1024);
    let runtime = new_runtime(policy.clone());
    let descriptor = guarded_text_search_descriptor(ToolRestriction {
        bounds: policy.clone(),
    });
    descriptor.validate().unwrap();
    runtime
        .register(
            descriptor,
            Arc::new(GuardedTextSearchExecutor::new(&workspace).unwrap()),
        )
        .unwrap();

    let regex = completed(
        invoke(
            &runtime,
            policy.clone(),
            "grep-regex",
            "orchestral/text_search/v1",
            json!({
                "pattern": "Needle\\s+α",
                "path": "src",
                "include": "*.rs",
                "context": 1
            }),
        )
        .await,
    );
    assert_eq!(regex["count"], 1);
    assert_eq!(regex["matches"][0]["path"], "src/a.rs");
    assert_eq!(regex["matches"][0]["line_number"], 2);
    assert_eq!(regex["matches"][0]["column"], 4);
    assert_eq!(regex["matches"][0]["match_start_byte"], 7);
    assert_eq!(regex["matches"][0]["context_before"], json!(["before"]));
    assert_eq!(regex["matches"][0]["context_after"], json!(["after"]));
    assert_eq!(regex["completeness"], "complete");

    let literal = completed(
        invoke(
            &runtime,
            policy.clone(),
            "grep-literal",
            "orchestral/text_search/v1",
            json!({
                "pattern": "NEEDLE LOWER",
                "literal": true,
                "case_sensitive": false,
                "path": "src/a.rs"
            }),
        )
        .await,
    );
    assert_eq!(literal["count"], 1);
    assert_eq!(literal["matches"][0]["line_number"], 4);

    let large = completed(
        invoke(
            &runtime,
            policy.clone(),
            "grep-large-file",
            "orchestral/text_search/v1",
            json!({
                "pattern": "LARGE_NEEDLE",
                "literal": true,
                "path": "src/large.rs"
            }),
        )
        .await,
    );
    assert_eq!(large["count"], 1);
    assert_eq!(large["completeness"], "complete");
    assert!(large["stats"]["scanned_bytes"].as_u64().unwrap() > 2 * 1024 * 1024);

    let tight_policy = bounds(&workspace, 6 * 1024);
    let tight_runtime = new_runtime(tight_policy.clone());
    tight_runtime
        .register(
            guarded_text_search_descriptor(ToolRestriction {
                bounds: tight_policy.clone(),
            }),
            Arc::new(GuardedTextSearchExecutor::new(&workspace).unwrap()),
        )
        .unwrap();
    let output_limited = completed(
        invoke(
            &tight_runtime,
            tight_policy,
            "grep-output-limit",
            "orchestral/text_search/v1",
            json!({
                "pattern": "padding",
                "literal": true,
                "path": "src/large.rs",
                "limit": 50
            }),
        )
        .await,
    );
    assert_eq!(output_limited["completeness"], "partial");
    assert!(output_limited["partial_reasons"]
        .as_array()
        .unwrap()
        .contains(&json!("output_limit")));
    assert!(output_limited["count"].as_u64().unwrap() < 50);

    let invalid = invoke(
        &runtime,
        policy.clone(),
        "grep-invalid-regex",
        "orchestral/text_search/v1",
        json!({"pattern": "("}),
    )
    .await;
    assert!(matches!(
        invalid,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Rejected { ref code, ref message, .. },
            ..
        } if code == "text_search_pattern_invalid" && message.contains("literal=true")
    ));

    let with_binary = completed(
        invoke(
            &runtime,
            policy,
            "grep-binary",
            "orchestral/text_search/v1",
            json!({"pattern": "Needle", "path": "src", "limit": 10}),
        )
        .await,
    );
    assert_eq!(with_binary["stats"]["skipped_binary_files"], 1);
    assert_eq!(with_binary["completeness"], "complete");
    fs::remove_dir_all(workspace).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn search_tools_never_follow_workspace_symlinks() {
    let parent = temp_workspace("search-symlink");
    let workspace = parent.join("workspace");
    let outside = parent.join("outside");
    fs::create_dir_all(&workspace).unwrap();
    fs::create_dir_all(&outside).unwrap();
    fs::write(outside.join("secret.rs"), "OUTSIDE_SENTINEL\n").unwrap();
    std::os::unix::fs::symlink(&outside, workspace.join("linked")).unwrap();
    let workspace = fs::canonicalize(&workspace).unwrap();
    let policy = bounds(&workspace, 64 * 1024);
    let runtime = new_runtime(policy.clone());
    runtime
        .register(
            guarded_file_search_descriptor(ToolRestriction {
                bounds: policy.clone(),
            }),
            Arc::new(GuardedFileSearchExecutor::new(&workspace).unwrap()),
        )
        .unwrap();
    runtime
        .register(
            guarded_text_search_descriptor(ToolRestriction {
                bounds: policy.clone(),
            }),
            Arc::new(GuardedTextSearchExecutor::new(&workspace).unwrap()),
        )
        .unwrap();

    let paths = completed(
        invoke(
            &runtime,
            policy.clone(),
            "symlink-path",
            "orchestral/file_search/v1",
            json!({"pattern": "**/*.rs"}),
        )
        .await,
    );
    assert_eq!(paths["count"], 0);
    let text = completed(
        invoke(
            &runtime,
            policy,
            "symlink-text",
            "orchestral/text_search/v1",
            json!({"pattern": "OUTSIDE_SENTINEL"}),
        )
        .await,
    );
    assert_eq!(text["count"], 0);
    fs::remove_dir_all(parent).unwrap();
}

#[tokio::test]
async fn inspection_tools_select_an_exact_host_provided_workspace() {
    let primary = temp_workspace("workspace-set-primary");
    let additional = temp_workspace("workspace-set-additional");
    fs::write(
        primary.join("primary.rs"),
        "const PRIMARY: &str = \"one\";\n",
    )
    .unwrap();
    fs::write(
        additional.join("secondary.rs"),
        "const SECONDARY: &str = \"workspace-set-sentinel\";\n",
    )
    .unwrap();

    let mut policy = bounds(&primary, 64 * 1024);
    policy
        .filesystem
        .readable_roots
        .insert(additional.to_string_lossy().into_owned());
    let runtime = new_runtime(policy.clone());
    runtime
        .register(
            guarded_file_read_descriptor(ToolRestriction {
                bounds: policy.clone(),
            }),
            Arc::new(GuardedFileReadExecutor::new_with_roots(&primary, [&additional]).unwrap()),
        )
        .unwrap();
    runtime
        .register(
            guarded_file_search_descriptor(ToolRestriction {
                bounds: policy.clone(),
            }),
            Arc::new(GuardedFileSearchExecutor::new_with_roots(&primary, [&additional]).unwrap()),
        )
        .unwrap();
    runtime
        .register(
            guarded_text_search_descriptor(ToolRestriction {
                bounds: policy.clone(),
            }),
            Arc::new(GuardedTextSearchExecutor::new_with_roots(&primary, [&additional]).unwrap()),
        )
        .unwrap();

    let selector = additional.to_string_lossy();
    let read = completed(
        invoke(
            &runtime,
            policy.clone(),
            "workspace-set-read",
            "orchestral/file_read/v3",
            json!({"workspace": selector.as_ref(), "path": "secondary.rs"}),
        )
        .await,
    );
    assert_eq!(read["workspace"], additional.to_string_lossy().as_ref());
    assert!(read["content"]
        .as_str()
        .unwrap()
        .contains("workspace-set-sentinel"));

    let paths = completed(
        invoke(
            &runtime,
            policy.clone(),
            "workspace-set-files",
            "orchestral/file_search/v1",
            json!({"workspace": selector.as_ref(), "pattern": "*.rs"}),
        )
        .await,
    );
    assert_eq!(paths["matches"], json!(["secondary.rs"]));

    let text = completed(
        invoke(
            &runtime,
            policy.clone(),
            "workspace-set-text",
            "orchestral/text_search/v1",
            json!({
                "workspace": selector.as_ref(),
                "pattern": "workspace-set-sentinel",
                "literal": true
            }),
        )
        .await,
    );
    assert_eq!(text["count"], 1);

    let unknown = invoke(
        &runtime,
        policy,
        "workspace-set-unknown",
        "orchestral/file_read/v3",
        json!({"workspace": "/not/host/provided", "path": "secondary.rs"}),
    )
    .await;
    assert!(matches!(
        unknown,
        GuardedToolResult::Outcome {
            outcome: ToolOutcome::Rejected { ref code, .. },
            ..
        } if code == "workspace_unknown"
    ));

    fs::remove_dir_all(primary).unwrap();
    fs::remove_dir_all(additional).unwrap();
}

#[tokio::test]
async fn workspace_selection_is_part_of_the_execution_contract() {
    use orchestral_runtime::tools::{
        CommandEnvironmentSnapshot, GuardedApplyPatchExecutor, GuardedExecCommandExecutor,
        GuardedFileEditExecutor, GuardedFileWriteExecutor,
    };
    use orchestral_runtime::{GuardedToolExecutor, ProcessSupervisor};
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    let third = tempfile::tempdir().unwrap();
    let a = first.path().canonicalize().unwrap();
    let b = second.path().canonicalize().unwrap();
    let c = third.path().canonicalize().unwrap();
    let plans = |primary: &Path, extras: &[&Path]| {
        [
            GuardedFileReadExecutor::new_with_roots(primary, extras)
                .unwrap()
                .planning_contract(),
            GuardedFileSearchExecutor::new_with_roots(primary, extras)
                .unwrap()
                .planning_contract(),
            GuardedTextSearchExecutor::new_with_roots(primary, extras)
                .unwrap()
                .planning_contract(),
            GuardedFileEditExecutor::new_with_roots(primary, extras)
                .unwrap()
                .planning_contract(),
            GuardedFileWriteExecutor::new_with_roots(primary, extras)
                .unwrap()
                .planning_contract(),
            GuardedApplyPatchExecutor::new_with_roots(primary, extras)
                .unwrap()
                .planning_contract(),
        ]
    };
    let source = plans(&a, &[&b, &c]);
    assert_eq!(source, plans(&a, &[&c, &b, &a, &b]));
    for changed in [plans(&b, &[&a, &c]), plans(&a, &[&b])] {
        for (before, after) in source.iter().zip(changed) {
            assert_ne!(before, &after);
        }
    }
    let shell = GuardedExecCommandExecutor::new(
        Arc::new(ProcessSupervisor::new(1024).unwrap()),
        std::env::current_exe().unwrap(),
        [],
        [],
        CommandEnvironmentSnapshot::default(),
    )
    .unwrap();
    let first_shell = shell.clone().with_primary_workspace(a.clone());
    assert_ne!(first_shell.planning_contract(), shell.planning_contract());
    assert_ne!(
        first_shell.planning_contract(),
        shell.with_primary_workspace(b.clone()).planning_contract()
    );

    // The grant, model schema and selectors are identical. Only the implicit
    // target of a workspace-relative read differs.
    let mut policy = bounds(&a, 64 * 1024);
    policy
        .filesystem
        .readable_roots
        .insert(b.to_string_lossy().into_owned());
    let build = |primary: &Path, additional: &Path| {
        let runtime = new_runtime(policy.clone());
        runtime
            .register(
                guarded_file_read_descriptor(ToolRestriction {
                    bounds: policy.clone(),
                }),
                Arc::new(GuardedFileReadExecutor::new_with_roots(primary, [additional]).unwrap()),
            )
            .unwrap();
        runtime
    };
    let original = build(&a, &b);
    let swapped = build(&b, &a);
    assert_eq!(
        original.model_tool_schemas().unwrap(),
        swapped.model_tool_schemas().unwrap()
    );
    assert_ne!(
        original.execution_contract_digest().unwrap(),
        swapped.execution_contract_digest().unwrap()
    );
}
