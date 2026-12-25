"""Additional caller migrations for the four-request repair check."""

EXTRA = {
    "interval": (
        "现在起止时间都是秒数。仍调用 elapsed，倒序时长按零处理。",
        "pub fn elapsed(range: std::ops::Range<u64>) -> u64 { range.end.saturating_sub(range.start) }",
        "pub fn seconds(start: u64, end: u64) -> u64",
        "elapsed(start, end)",
        "elapsed(start..end)",
        "assert_eq!(seconds(8, 11), 3);",
        "for (a,b) in [(7,7), (20,3), (1,u64::MAX), (0,1)] { assert_eq!(seconds(a,b), b.saturating_sub(a)); }",
        "E0061",
    ),
    "inventory": (
        "继续使用 counts 返回的数据。缺货项计入总项数，不要只统计正库存。",
        "pub fn counts(items: &[u16]) -> impl Iterator<Item = u16> + '_ { items.iter().copied().filter(|&v| v != u16::MAX) }",
        "pub fn total(items: &[u16]) -> usize",
        "counts(items).len()",
        "counts(items).count()",
        "assert_eq!(total(&[8, 0, 3]), 3);",
        "assert_eq!(total(&[]),0); assert_eq!(total(&[0,65535,0,65534]),3); assert_eq!(total(&[65535;4]),0);",
        "E0599",
    ),
    "footer": (
        "继续用 append_footer 给消息追加一次尾标并返回完整消息，保留原消息中的空白。",
        'pub fn append_footer(msg: &mut String) { msg.push_str(" [end]"); }',
        "pub fn finish(msg: String) -> String",
        "append_footer(msg)",
        "{ let mut msg = msg; append_footer(&mut msg); msg }",
        'assert_eq!(finish("done".into()),"done [end]");',
        'for s in ["", " [end]", " x  ", "行\\n文"] { assert_eq!(finish(s.into()), format!("{s} [end]")); }',
        "E0308",
    ),
}


def register(cases):
    if cases.keys() & EXTRA.keys():
        raise ValueError("duplicate caller migration")
    cases.update(EXTRA)
