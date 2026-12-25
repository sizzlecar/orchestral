"""Three new synthetic transfers for a short repair, plus the prior iterator failure."""

from short_repair_cases import EXTRA

ORIGINS = {
    "inventory": "short_repair_cases.py#inventory",
    "assignment": "apps/orchestral-cli/src/envfile.rs#split_once",
    "cursor": "core/orchestral-runtime/src/session_context/inspection_receipts.rs#checked_add",
    "fallback": "plugins/orchestral-project-instructions-fs/src/lib.rs#fallback_filenames",
}

CASES = {
    "inventory": EXTRA["inventory"],
    "assignment": (
        "继续使用 parse_assignment，取出等号后面的原始值，空值也保留。解析失败返回 None。",
        """pub fn parse_assignment(s: &str) -> Result<(&str, &str), ()> {
    let (key, value) = s.split_once('=').ok_or(())?;
    if key.trim().is_empty() || key.starts_with('#') { return Err(()); }
    Ok((key.trim(), value))
}""",
        "pub fn value(s: &str) -> Option<&str>",
        "parse_assignment(s)",
        "parse_assignment(s).ok().map(|(_, v)| v)",
        'assert_eq!(value("color=blue"), Some("blue"));',
        """for (s,v) in [("x=",Some("")),("x= a=b ",Some(" a=b ")),("x=雪",Some("雪")),
        ("#off=x",None),("  =x",None),("absent",None)] { assert_eq!(value(s),v); }""",
        "E0308",
    ),
    "cursor": (
        "仍通过 advance 计算下一个位置。无法继续时停在原位，不允许回绕。",
        """pub fn advance(pos: u32) -> Option<u32> {
    if pos == 0 { return None; }
    pos.checked_add(1)
}""",
        "pub fn resume(pos: u32) -> u32",
        "advance(pos)",
        "advance(pos).unwrap_or(pos)",
        "assert_eq!(resume(8),9);",
        "for (p,n) in [(0,0),(1,2),(12345,12346),(u32::MAX-1,u32::MAX),(u32::MAX,u32::MAX)] { assert_eq!(resume(p),n); }",
        "E0308",
    ),
    "fallback": (
        "按 candidates 的顺序返回首个候选名。无候选时才返回 None，不要排序或修改文件名。",
        """pub fn candidates(names: &[String]) -> impl Iterator<Item = &str> {
    names.iter().map(String::as_str).filter(|s| !s.is_empty() && !s.contains('/'))
}""",
        "pub fn preferred(names: &[String]) -> Option<&str>",
        "candidates(names).first().copied()",
        "candidates(names).next()",
        'assert_eq!(preferred(&["guide".into(),"notes".into()]),Some("guide"));',
        """assert_eq!(preferred(&[]),None);
        for (xs,want) in [(["","a/b","指南"],Some("指南")), (["x","a","z"],Some("x")),
        (["","d/x",""],None), ([""," k ","z"],Some(" k "))] {
            assert_eq!(preferred(&xs.map(str::to_owned)),want);
        }""",
        "E0599",
    ),
}


def register(cases):
    for key, value in CASES.items():
        if cases.setdefault(key, value) != value:
            raise ValueError("conflicting migration " + key)
