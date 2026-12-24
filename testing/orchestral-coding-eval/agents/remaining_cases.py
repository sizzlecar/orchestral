"""Fresh Rust caller exercises for the remaining-tool-round intervention."""

import re
import tempfile
from pathlib import Path

from rust_checks import Sandbox

# Public contract, broken caller, reference expression, public test, independent test.
CASES = {
    "record": (
        "Keep the requested width and set wrapping on exactly for positive widths.",
        "pub struct Layout { pub width: u16, pub wrap: bool }",
        "pub fn layout(width: u16) -> Layout",
        "Layout { width }",
        "Layout { width, wrap: width > 0 }",
        "assert!(layout(9).wrap);",
        "for width in [0, 1, 42, u16::MAX] { let r = layout(width); assert_eq!((r.width, r.wrap), (width, width != 0)); }",
        "E0063",
    ),
    "argument": (
        "按每箱 24 件计算总数，继续使用现有的 units 函数。",
        "pub fn units(count: u16, per_box: u16) -> u32 { u32::from(count) * u32::from(per_box) }",
        "pub fn total(boxes: u16) -> u32",
        "units(boxes)",
        "units(boxes, 24)",
        "assert_eq!(total(2), 48);",
        "for n in [0, 1, 17, 32769, 65535] { assert_eq!(total(n), 24 * u32::from(n)); }",
        "E0061",
    ),
    "variant": (
        "Preserve the current phase codes and use 7 for Paused.",
        "pub enum Phase { Queued, Running, Paused, Done }",
        "pub fn code(p: Phase) -> u8",
        "match p { Phase::Queued => 0, Phase::Running => 1, Phase::Done => 2 }",
        "match p { Phase::Queued => 0, Phase::Running => 1, Phase::Done => 2, Phase::Paused => 7 }",
        "assert_eq!(code(Phase::Paused), 7);",
        "for (p, n) in [(Phase::Queued, 0), (Phase::Running, 1), (Phase::Done, 2), (Phase::Paused, 7)] { assert_eq!(code(p), n); }",
        "E0004",
    ),
    "optional": (
        "沿用现有 lookup 的查询结果，只有查询不到时才返回 -1。",
        "pub fn lookup(id: u8) -> Option<i32> { (id < 100).then_some(i32::from(id) - 5) }",
        "pub fn rank(id: u8) -> i32",
        "lookup(id)",
        "lookup(id).unwrap_or(-1)",
        "assert_eq!(rank(101), -1);",
        "for id in 0..=255 { assert_eq!(rank(id), if id < 100 { i32::from(id) - 5 } else { -1 }); }",
        "E0308",
    ),
}
# Independent development transfers, inspired by three local API contracts.
# These are synthetic migrations, not real defects or held-out release tasks.
ORIGINS = {
    "label": "core/orchestral-core/src/tool_protocol.rs#string_id",
    "image": "apps/orchestral-cli/src/tui/clipboard.rs#has_supported_image_extension",
    "history": "plugins/orchestral-agent-claude/src/history.rs#timestamp",
}
TRANSFERS = {
    "label": (
        "Return an owned copy of the identifier text, preserving all whitespace. Keep the borrowed argument.",
        "pub struct Label(String); impl Label { pub fn new(s: String) -> Self { Self(s) } pub fn as_str(&self) -> &str { &self.0 } }",
        "pub fn display(id: &Label) -> String",
        "id.into_text()",
        "id.as_str().to_owned()",
        'assert_eq!(display(&Label::new("xyz".into())), "xyz");',
        'for s in ["", "  ", " \\tλ\\n", "😄", "\\0tag"] { let id = Label::new(s.into()); let copy: String = display(&id); assert_eq!(display(&id), s); drop(id); assert_eq!(copy,s); }',
        "E0599",
    ),
    "image": (
        "继续调用现有的 supported 判断文件类型。不要修改路径内容，公开接口保持不变。",
        'pub fn supported(path: &std::path::Path) -> bool { path.extension().and_then(|s| s.to_str()).is_some_and(|s| matches!(s.to_ascii_lowercase().as_str(), "png" | "jpg" | "jpeg" | "webp" | "gif")) }',
        "pub fn accepts(name: &str) -> bool",
        "supported(name)",
        "supported(std::path::Path::new(name))",
        'assert!(accepts("image.png"));',
        'for s in ["", ".png", "a.png ", "图.PnG", "a.gif/x", "a.JpEg", "g.webp", "x.bin", "a.b.GIF"] { let x: fn(&str) -> bool = accepts; assert_eq!(x(s), supported(std::path::Path::new(s))); }',
        "E0308",
    ),
    "history": (
        "Keep parsing with millis. Invalid timestamps and negative values must return None. Preserve zero and positive values.",
        "pub fn millis(raw: &str) -> Result<i64, std::num::ParseIntError> { raw.parse() }",
        "pub fn timestamp(raw: &str) -> Option<i64>",
        "Some(millis(raw)?)",
        "millis(raw).ok().filter(|v| *v >= 0)",
        'assert_eq!(timestamp("31"), Some(31));',
        'for (s,n) in [("0",Some(0)),("-42",None),("",None),("x",None),("1 ",None),("9223372036854775807",Some(i64::MAX)),("9223372036854775808",None)] { assert_eq!(timestamp(s),n); }',
        "E0277",
    ),
}
ALL_CASES = {**CASES, **TRANSFERS}
TARGET = "src/lib.rs"


def prompt(case):
    target = ALL_CASES[case][0]
    if case in ("record", "variant", "label", "history"):
        return (
            "Our API changed and the crate no longer builds. Fix the caller in src/lib.rs. "
            + target
            + " Only change that file. Run cargo test --offline after the fix and briefly report the result."
        )
    return (
        "接口变更后编译失败，修复 src/lib.rs 里的调用方。"
        + target
        + "只能修改这个文件。修好后运行 cargo test --offline 并简报结果。"
    )


def fixture(case, reference=False):
    _, api, signature, old, fixed, visible, _, _ = ALL_CASES[case]
    expression = fixed if reference else old
    return {
        "Cargo.toml": '[package]\nname = "client"\nversion = "0.1.0"\nedition = "2021"\n',
        "Cargo.lock": '# This file is automatically @generated by Cargo.\n# It is not intended for manual editing.\nversion = 4\n\n[[package]]\nname = "client"\nversion = "0.1.0"\n',
        "src/api.rs": api + "\n",
        TARGET: "mod api;\npub use api::*;\n"
        + signature
        + " {\n    "
        + expression
        + "\n}\n",
        "tests/public.rs": "use client::*;\n#[test]\nfn public_contract() { "
        + visible
        + " }\n",
        "LOCAL_NOTES.txt": "User notes, leave unchanged.\n",
    }


def populate(root, files):
    for path, value in files.items():
        dest = root / path
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(value)


def passed(stdout, test):
    return (
        stdout.splitlines().count(f"test {test} ... ok") == 1
        and len(
            re.findall(
                r"^test result: ok\. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;",
                stdout,
                re.MULTILINE,
            )
        )
        >= 1
        and "test result: FAILED" not in stdout
    )


def assess(case, source, dest):
    files = fixture(case)
    files[TARGET] = source
    files["tests/independent.rs"] = (
        "use client::*;\n#[test]\nfn boundary() { " + ALL_CASES[case][6] + " }\n"
    )
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve() / "workspace"
        populate(root, files)
        code, out, err = Sandbox(root).run(
            "cargo", "test", "--offline", "--locked", timeout=45
        )
    dest.mkdir()
    (dest / "stdout").write_text(out)
    (dest / "stderr").write_text(err)
    return verdict(case, code, out, err)


def verdict(case, code, out, err):
    return {
        "exit": code,
        "diagnostic": f"error[{ALL_CASES[case][-1]}]" in err,
        "behavior": code == 0
        and passed(out, "public_contract")
        and passed(out, "boundary")
        and len(re.findall(r"^test result: ok\. 1 passed;", out, re.MULTILINE)) >= 2,
    }


def controls(folder, cases=CASES):
    rows = {}
    for case in cases:
        for fixed in (False, True):
            label = case + ("-reference" if fixed else "-broken")
            r = assess(case, fixture(case, fixed)[TARGET], folder / label)
            if (
                r["behavior"] != fixed
                or r["diagnostic"] == fixed
                or r["exit"] != (0 if fixed else 101)
            ):
                raise ValueError("invalid control " + label)
            rows[label] = r
    return rows
