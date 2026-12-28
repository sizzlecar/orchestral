//! Identify direct test entry points without inferring a successful run.
//! Retry identity still includes the exact launch, directory and permissions.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DirectTest {
    Other,
    Node,
    Npm,
    OptionalNpm,
}

impl DirectTest {
    fn words(command: &str) -> Option<Vec<String>> {
        if command.contains(['(', ')']) {
            return None;
        }
        Self::list_segment(command)
    }

    fn list_segment(command: &str) -> Option<Vec<String>> {
        if command.contains(['\n', '\r', ';', '|', '&', '<', '>', '`', '$', '#']) {
            return None;
        }
        shell_words::split(command)
            .ok()
            .filter(|words| !words.is_empty())
    }

    // Restrict supplementary context to literal, nonempty AND lists.
    // Split sections must parse independently, excluding quoted delimiters.
    // This is not a shell evaluator or a source of verification credit.
    pub(crate) fn conjunction_head(command: &str) -> Option<&str> {
        let (first, rest) = command.split_once("&&")?;
        Self::words(first)?;
        for part in rest.split("&&") {
            // Later commands may contain parentheses in arguments such as
            // inline scripts. Test identification still uses stricter words.
            // Still reject shell groups, substitutions and empty operands.
            let words = Self::list_segment(part)?;
            if words[0].is_empty() || words[0].contains(['(', ')']) {
                return None;
            }
        }
        Some(first.trim())
    }

    // Identify a test at the head or after explicit checks only. Arbitrary
    // prefixes could print a saved report. A match does not establish that
    // the shell reached the test or that the test passed.
    pub(crate) fn after_checks(command: &str) -> Option<Self> {
        Self::test_list(command).map(|(kind, _)| kind)
    }

    // Quiet pytest and npm banners require a matching invocation. Only
    // bind a single final test after check-only prefixes. A second runner
    // or any tail could have produced the observed output instead.
    pub(crate) fn report_command(command: &str) -> &str {
        match Self::test_list(command) {
            Some((_, Some(only))) => only,
            _ => command,
        }
    }

    fn test_list(command: &str) -> Option<(Self, Option<&str>)> {
        Self::conjunction_head(command)?;
        let mut parts = command.split("&&");
        while let Some(part) = parts.next() {
            if let Some(test) = Self::classify(part, false) {
                return Some((test, parts.next().is_none().then_some(part.trim())));
            }
            let words = Self::words(part)?;
            let args: Vec<_> = words.iter().map(String::as_str).collect();
            if !Self::check_only(&args) {
                return None;
            }
        }
        None
    }

    fn check_only(args: &[&str]) -> bool {
        match args {
            ["git", "diff", "--check"] => true,
            ["cargo", "fmt", flags @ ..] => {
                flags.contains(&"--check")
                    && flags
                        .iter()
                        .all(|f| matches!(*f, "--all" | "--" | "--check"))
            }
            _ => false,
        }
    }

    // A formatter may write files and a status query prints paths. These
    // lists cannot identify a report or settle a test. Only return the
    // last invocation for comparison with an outstanding check. A generic
    // read-only prefix (e.g. cat) could reproduce arbitrary test output.
    pub(crate) fn context_retry(command: &str) -> Option<&str> {
        let (prefix, tail) = command.rsplit_once("&&")?;
        for part in prefix.split("&&") {
            let words = Self::words(part)?;
            let args: Vec<_> = words.iter().map(String::as_str).collect();
            match args.as_slice() {
                ["cargo", "fmt"] | ["cargo", "fmt", "--all"] if part == prefix => {}
                ["git", "status", "-s" | "--short" | "--porcelain" | "--porcelain=v1" | "--porcelain=v2"] =>
                    {}
                _ if Self::check_only(&args) => {}
                _ => return None,
            }
        }
        let retry = tail.trim();
        match Self::classify(retry, false)? {
            Self::OptionalNpm => None,
            _ => Some(retry),
        }
    }

    pub(crate) fn classify(command: &str, script_report: bool) -> Option<Self> {
        let words = Self::words(command)?;
        let mut args = words.iter().map(String::as_str).peekable();
        while args
            .next_if(|s| matches!(*s, "PYTEST_DISABLE_PLUGIN_AUTOLOAD=1" | "NO_COLOR=1"))
            .is_some()
        {}
        let program = args.next()?;
        if args.clone().any(|arg| {
            matches!(
                arg,
                "--list" | "--no-run" | "--collect-only" | "--co" | "--help" | "--version"
            )
        }) {
            return None;
        }
        let name = program.rsplit('/').next().unwrap_or_default();
        let test = match name {
            "npm" => return Self::npm(args),
            "cargo" => {
                args.next_if(|arg| arg.starts_with('+'));
                args.next() == Some("test")
            }
            "pytest" | "py.test" => true,
            "node" => return (args.next() == Some("--test")).then_some(Self::Node),
            // Package managers typically run tests through a child process.
            // Identify the direct test entry point, never an arbitrary script
            // or a package whose name happens to be "test". Keep the original
            // command (including suite selectors) as the retry identity.
            "pnpm" | "yarn" | "bun" => {
                args.next_if_eq(&"--silent");
                let test = match args.next() {
                    Some("test") => true,
                    Some("run") => args.next() == Some("test"),
                    _ => false,
                };
                test && !args
                    .any(|arg| matches!(arg, "-h" | "--if-present" | "--dry-run" | "--listTests"))
            }
            _ if matches!(name, "python" | "python3")
                || name
                    .strip_prefix("python3.")
                    .is_some_and(|v| !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit())) =>
            {
                args.next_if_eq(&"-B");
                match args.next() {
                    Some("-m") => matches!(args.next(), Some("unittest" | "pytest")),
                    Some(script) => script_report && !script.is_empty() && !script.starts_with('-'),
                    None => false,
                }
            }
            // A directly launched libtest binary can have any file name.
            _ => program.contains('/') && args.take_while(|s| *s != "--").any(|s| s == "--exact"),
        };
        test.then_some(Self::Other)
    }

    fn npm<'a>(args: impl Iterator<Item = &'a str>) -> Option<Self> {
        let mut entry = Self::Npm;
        let mut run = false;
        let mut test = false;
        let mut forwarded = false;
        for arg in args {
            match arg {
                "-h" | "--dry-run" | "--listTests" => return None,
                "--" if test => forwarded = true,
                "--if-present" if !forwarded => entry = Self::OptionalNpm,
                "--silent" => {}
                _ if test => {}
                "run" | "run-script" if !run => run = true,
                "test" => test = true,
                "t" if !run => test = true,
                _ => return None,
            }
        }
        test.then_some(entry)
    }
}
