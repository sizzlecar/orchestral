"""Select PR checks from the changes introduced by GitHub's test merge."""

import json
import os
import subprocess
from pathlib import PurePosixPath

FULL_SUITE = {'rust', 'native', 'harbor', 'site', 'pwa', 'packages'}


def checks(paths):
    jobs = set()
    for path in paths:
        if path.endswith('.md') or path.startswith('docs/'):
            continue
        if path.startswith(('.github/workflows/', 'scripts/ci_scope', 'scripts/test_ci_scope')):
            return FULL_SUITE
        if path.startswith('testing/orchestral-harbor/'):
            jobs.add('harbor')
            continue
        if path.startswith(('assets/brand/', 'deploy/cloudflare/orchestral-site/',
                            'scripts/build_site.', 'scripts/site_', 'scripts/export_brand.')):
            jobs.add('site')
            continue
        if path.startswith('scripts/package') and path.endswith('.json'):
            jobs.update(('site', 'pwa'))
            continue
        if path.startswith('scripts/pwa_'):
            jobs.add('pwa')
            continue
        if path.startswith(('web/', 'scripts/build_web.', 'apps/orchestral-cli/src/remote/')):
            jobs.add('pwa')
        if path.startswith(('tools/orchestral-release/', 'scripts/package_release.')):
            jobs.update(('packages', 'pwa'))
        if path in ('Cargo.toml', 'rust-toolchain.toml') or path.startswith('.cargo/'):
            jobs.update(('pwa', 'packages', 'native'))
        if path.startswith(('scripts/install.', 'scripts/installer_', 'scripts/onboarding_')):
            jobs.add('native')
            if path.startswith('scripts/install.'):
                jobs.add('site')
        # Native process, filesystem, terminal and installer behavior differs by OS.
        if PurePosixPath(path).name in ('Cargo.toml', 'Cargo.lock', 'build.rs') or path.startswith((
            'core/orchestral-runtime/src/exec_process', 'core/orchestral-runtime/src/pty_',
            'core/orchestral-runtime/src/windows_', 'core/orchestral-runtime/src/tools/shell_sandbox',
            'core/orchestral-runtime/src/tools/windows_', 'core/orchestral-runtime/src/tools/toolchain',
            'core/orchestral-runtime/src/tools/builtin/guarded.rs',
            'core/orchestral-runtime/src/tools/builtin/guarded_exec',
            'core/orchestral-runtime/src/tools/builtin/guarded_pty',
            'core/orchestral-runtime/src/tools/builtin/guarded_patch',
            'core/orchestral-runtime/src/tools/builtin/guarded_search',
            'core/orchestral-runtime/tests/', 'apps/orchestral-cli/src/doctor',
            'apps/orchestral-cli/src/tui/clipboard', 'apps/orchestral-cli/src/tui/terminal',
            'apps/orchestral-cli/src/tui/services', 'plugins/orchestral-agent-journal-fs/src/',
            'plugins/orchestral-blob-fs/src/',
        )):
            jobs.add('native')
        jobs.add('rust')
    return jobs


if __name__ == '__main__':
    if os.environ['GITHUB_EVENT_NAME'] == 'pull_request':
        # HEAD^1 is the exact base used for this merge. Include both sides of renames.
        diff = subprocess.check_output(['git', 'diff', '--no-renames', '--name-only', '-z', 'HEAD^1', 'HEAD'])
        selected = checks(os.fsdecode(p) for p in diff.split(b'\0') if p)
    else:
        # Integration branches, manual verification and release callers need all artifacts.
        selected = FULL_SUITE
    print('checks=' + json.dumps(sorted(selected)))
