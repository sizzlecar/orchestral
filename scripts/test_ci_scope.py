import unittest

from ci_scope import FULL_SUITE, checks


class ScopeTests(unittest.TestCase):
    def test_pr_paths(self):
        for path, expected in [
            ('docs/guide/usage.md', set()),
            ('core/orchestral-runtime/src/generic_agent/context.rs', {'rust'}),
            ('core/orchestral-runtime/src/tools/shell_sandbox.rs', {'rust', 'native'}),
            ('apps/orchestral-cli/Cargo.toml', {'rust', 'native'}),
            ('testing/orchestral-harbor/tests/test_agent.py', {'harbor'}),
            ('deploy/cloudflare/orchestral-site/public/index.html', {'site'}),
            ('web/orchestral-web/src/lib.rs', {'rust', 'pwa'}),
            ('scripts/pwa_focus_smoke.cjs', {'pwa'}),
            ('scripts/package-lock.json', {'site', 'pwa'}),
            ('scripts/install.sh', {'rust', 'native', 'site'}),
            ('tools/orchestral-release/src/main.rs', {'rust', 'packages', 'pwa'}),
            ('.github/workflows/ci.yml', FULL_SUITE),
        ]:
            with self.subTest(path=path):
                self.assertEqual(checks([path]), expected)

    def test_mixed_changes_keep_all_relevant_checks(self):
        self.assertEqual(checks(['scripts/site_smoke.cjs', 'web/orchestral-web/index.html',
                                 'testing/orchestral-harbor/uv.lock']), {'rust', 'site', 'pwa', 'harbor'})
