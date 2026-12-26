"""Optional --verify entry point. Run python -B -m verify_pytest with pytest arguments."""

import sys

import pytest


class PassingTests:
    """Require a passing test body even when the terminal report is suppressed."""

    def __init__(self):
        self.seen = False

    def pytest_runtest_logreport(self, report):
        if report.when == "call" and report.passed and not hasattr(report, "wasxfail"):
            self.seen = True


def main():
    tests = PassingTests()
    status = pytest.main(sys.argv[1:], plugins=[tests])
    if status != pytest.ExitCode.OK:
        return int(status)
    if not tests.seen:
        print("Verification failed. No passing pytest test body.", file=sys.stderr)
        return 1
    print("Verification observed a passing pytest test body.", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
