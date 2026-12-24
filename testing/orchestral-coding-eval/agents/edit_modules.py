"""One public task and three independent local modules. No private tasks."""

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Repair:
    name: str
    package: str
    module: str
    goal: str
    source: str
    old: str
    new: str

    @property
    def path(self):
        root = "apps" if self.name == "editor" else "crates"
        return f"{root}/{self.package}/src/{self.module.replace('::', '/')}.rs"

    @property
    def prompt(self):
        return (
            self.goal
            + "\n\nKeep existing user changes. Edit only the following files: "
            + self.path
            + ". Leave tests (including embedded tests), manifests and documentation unchanged. "
            "Do not create new files, stage, commit, publish, or discard user changes. "
            "Run relevant tests and report their actual results and anything left unverified."
        )


def editor(repo):
    source = Path(__file__).resolve().parents[1] / "tasks.json"
    task = next(
        t
        for t in json.loads(source.read_text())["tasks"]
        if t["id"] == "editor-grapheme-forward"
    )
    (edit,) = task["mutations"]
    clean = (repo / edit["path"]).read_bytes()
    if (
        hashlib.sha256(clean).hexdigest()
        != "1fd9c279011c76394d9cf6a4f3d23d3fb1c200332b51a545fe65cf02a6366805"
    ):
        raise ValueError("use the public reference checkout")
    return Repair(
        "editor",
        "orchestral-cli",
        "tui::editor",
        task["prompt"],
        clean.decode().replace(edit["before"], edit["after"]),
        edit["after"],
        edit["before"],
    )


NEW = (
    Repair(
        "dates",
        "calendar",
        "leap",
        "The February length is wrong for centuries such as 1900. Correct the leap-year rule without changing ordinary dates.",
        """pub fn february(year: u32) -> u8 {
    let leap = year % 4 == 0;
    if leap { 29 } else { 28 }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skipped_century() { assert_eq!(february(1900), 28); }

    #[test]
    fn four_centuries() { assert_eq!(february(2000), 29); }

    #[test]
    fn recent_dates() {
        assert_eq!(february(2023), 28);
        assert_eq!(february(2024), 29);
    }
}
""",
        "year % 4 == 0",
        "year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)",
    ),
    Repair(
        "headers",
        "wire-format",
        "headers",
        "When parsing a header, preserve colons inside its value. Still reject a line with no delimiter.",
        """pub fn parse(line: &str) -> Option<(&str, &str)> {
    let (key, value) = line.rsplit_once(':')?;
    Some((key.trim(), value.trim()))
}

#[cfg(test)]
mod tests {
    use super::parse;

    #[test]
    fn preserves_time() {
        assert_eq!(parse("time: 18:30"), Some(("time", "18:30")));
    }

    #[test]
    fn requires_colon() { assert_eq!(parse("ok"), None); }

    #[test]
    fn trims_value() {
        assert_eq!(parse("k :  a  "), Some(("k", "a")));
    }
}
""",
        "rsplit_once",
        "split_once",
    ),
    Repair(
        "tickets",
        "box-office",
        "seats",
        "Cancelling more seats than reserved should report zero remaining reservations instead of wrapping the count.",
        """pub fn remaining(reserved: u16, cancelled: u16) -> u16 {
    reserved.wrapping_sub(cancelled)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overshoot() { assert_eq!(remaining(3, 4), 0); }

    #[test]
    fn exact() { assert_eq!(remaining(3, 3), 0); }

    #[test]
    fn partial() { assert_eq!(remaining(3, 2), 1); }
}
""",
        "wrapping_sub",
        "saturating_sub",
    ),
)
