import json
import unittest

from action_trace import Action, Execution
from catalog_callers import MODULES, PACKAGES, diagnostics
from catalog_impact import (
    DECL,
    MODEL,
    adds_model_field,
    exact_search_hit,
    initial_request,
    missing_field_observations,
)
from meter import digest
from search_lines import FIELDS


def artifact(m, fresh=False):
    return {
        "reason": "compiler-artifact",
        "profile": {"test": True},
        "fresh": fresh,
        "package_id": f"path+file:///seed/{m}#0.1.0",
        "manifest_path": f"/seed/{m}/Cargo.toml",
    }


def build(*rows, success=True):
    end = {"reason": "build-finished", "success": success}
    return "\n".join(map(json.dumps, (*rows, end)))


def error(path, code="E0063"):
    return {
        "reason": "compiler-message",
        "message": {
            "level": "error",
            "code": {"code": code},
            "message": "missing field `max_input_tokens` in initializer of `ModelCapabilities`",
            "spans": [{"file_name": path, "line_start": 17, "is_primary": True}],
        },
    }


class CatalogCallersTest(unittest.TestCase):
    def test_complete_chained_command_can_return_a_compiler_location(self):
        stderr = (
            "error[E0063]: missing field `max_input_tokens` in initializer of `Record`\n"
            "   --> plugins/demo/src/lib.rs:32:6\n"
        )
        run = Execution("pwd && cargo test", 4, 5, 101, stderr=stderr)
        self.assertEqual(
            missing_field_observations([run, run]), [(5, "plugins/demo/src/lib.rs", 32)]
        )
        run.complete_output = False
        self.assertFalse(missing_field_observations([run]))
        run.complete_output = True
        run.exit_code = 0
        self.assertFalse(missing_field_observations([run]))
        run.exit_code = 101
        run.stderr = stderr.replace("max_input_tokens", "other")
        self.assertFalse(missing_field_observations([run]))

    def test_field_addition_needs_the_correct_patch_section(self):
        header = f"*** Update File: {MODEL}"
        other = "*** Update File: src/other.rs"
        for key in ("patch", "patchText"):
            good = f"{header}\n@@\n+  {DECL}\n{other}"
            action = Action("apply_patch", {key: good}, 1, 2, error=False)
            self.assertTrue(adds_model_field(action))
            action.error = True
            self.assertFalse(adds_model_field(action))
            for bad in (f"{header}\n{other}\n+  {DECL}", f"{header}\n   {DECL}"):
                self.assertFalse(
                    adds_model_field(
                        Action("apply_patch", {key: bad}, 1, 2, error=False)
                    )
                )

    def test_pi_edit_must_add_exactly_one_new_declaration_in_the_model(self):
        insert = {"oldText": "before", "newText": f"before\n    {DECL}\n"}
        args = {"path": MODEL, "edits": [insert]}
        self.assertTrue(adds_model_field(Action("edit", args, 1, 2, error=False)))
        for error in (True, None):
            self.assertFalse(adds_model_field(Action("edit", args, 1, 2, error=error)))
        for changed in (
            {"path": "other/" + MODEL},
            {"edits": [insert, insert]},
            {"edits": [insert, {"oldText": DECL, "newText": ""}]},
            {"edits": [dict(insert, oldText=DECL)]},
            {"edits": [{"newText": DECL}]},
            {"edits": [dict(insert, newText=f"// {DECL}")]},
        ):
            self.assertFalse(
                adds_model_field(Action("edit", args | changed, 1, 2, error=False))
            )

    def test_equal_task_does_not_imply_equal_tool_inputs(self):
        first = {
            "requested_model": "m",
            "model": "m",
            "user_digests": [digest("task")],
            "current_prompt": True,
            "status": "completed",
            "usage": {"input_tokens": 100},
            "tool_bytes": 26,
            "calls": ["read"],
        }
        other = dict(first, user_digests=[digest('"task"')], tool_bytes=89)
        a = initial_request([first], "m", "task", "orch")
        b = initial_request([other], "m", "task", "opencode")
        self.assertEqual(a["prompt_sha256"], b["prompt_sha256"])
        self.assertNotEqual(a["tool_bytes"], b["tool_bytes"])
        for bad in ([other], [first, dict(first, model="different")], []):
            with self.assertRaises(ValueError):
                initial_request(bad, "m", "task", "orch")

    def test_search_observations_must_include_an_exact_original_line(self):
        line = "    Record {"
        hit = {
            "path": "src/lib.rs",
            "line_number": 7,
            "preview": line,
            "preview_truncated": False,
        }
        cases = [
            ("text_search", {"matches": [hit]}),
            (
                "text_search",
                {
                    "file_columns": ["path", "rows"],
                    "match_columns": FIELDS,
                    "matches": [["src/lib.rs", [[7, 5, 4, 10, line]]]],
                },
            ),
            ("exec_command", {"stdout": f"./src/lib.rs:7:{line}"}),
            ("grep", {"output": f"/run/workspace/src/lib.rs:\n  Line 7: {line}"}),
        ]
        for tool, page in cases:
            action = Action(tool, {}, 1, 2, page, False)
            self.assertTrue(exact_search_hit(action, "src/lib.rs", 7, line))
            self.assertFalse(exact_search_hit(action, "lib.rs", 7, line))
            self.assertFalse(exact_search_hit(action, "src/lib.rs", 8, line))
            self.assertFalse(exact_search_hit(action, "src/lib.rs", 7, line.strip()))
            action.error = True
            self.assertFalse(exact_search_hit(action, "src/lib.rs", 7, line))
        hit["preview_truncated"] = True
        for page in ({"matches": [hit]}, {"artifact_ref": "opaque"}):
            action = Action("text_search", {}, 1, 2, page, False)
            self.assertFalse(exact_search_hit(action, "src/lib.rs", 7, line))

    def test_requires_all_selected_test_targets_built_from_scratch(self):
        rows = [artifact(m) for m in MODULES]
        self.assertEqual(diagnostics(0, build(*rows))["packages"], sorted(PACKAGES))
        for bad in (
            rows[:-1],
            rows[:-1] + [artifact(MODULES[0])],
            rows[:-1] + [artifact(MODULES[-1], True)],
        ):
            with self.assertRaises(ValueError):
                diagnostics(0, build(*bad))

    def test_missing_field_requires_a_compiler_site_inside_the_workspace(self):
        message = error("core/orchestral-runtime/src/lib.rs")
        got = diagnostics(101, build(message, success=False))
        self.assertEqual(
            got["errors"],
            [
                {
                    "code": "E0063",
                    "input_field": True,
                    "sites": [["core/orchestral-runtime/src/lib.rs", 17]],
                }
            ],
        )
        for path in (
            "core/orchestral-core/../src/lib.rs",
            "/tmp/lib.rs",
            "unrelated/lib.rs",
        ):
            with self.assertRaises(ValueError):
                diagnostics(101, build(error(path), success=False))

    def test_do_not_blame_agent_for_a_missing_or_inconsistent_build(self):
        msg = error("plugins/orchestral-model-gemini/src/lib.rs")
        for rc, data in (
            (101, ""),
            (-9, build(msg, success=False)),
            (101, build(success=False)),
            (101, build(msg)),
            (0, build(msg, success=False)),
        ):
            with self.assertRaises(ValueError):
                diagnostics(rc, data)
