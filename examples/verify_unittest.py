"""Optional --verify command. Copy to a project and run python3 -m verify_unittest."""

import sys
import unittest


class CheckedResult(unittest.TextTestResult):
    """Observe successful test events before unittest collapses subtest output."""

    has_pass = False

    def addSuccess(self, test):
        super().addSuccess(test)
        self.has_pass = True

    def addSubTest(self, test, subtest, err):
        super().addSubTest(test, subtest, err)
        if err is None:
            self.has_pass = True


class CheckedRunner(unittest.TextTestRunner):
    resultclass = CheckedResult


def main():
    result = unittest.main(module=None, testRunner=CheckedRunner, exit=False).result
    if not result.wasSuccessful():
        return 1
    if not result.has_pass:
        print("Verification failed. No passing test or subtest.", file=sys.stderr)
        return 1
    print("Verification observed a passing test or subtest.", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
