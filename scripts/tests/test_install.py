#!/usr/bin/env python3
"""Stubbed end-to-end checks for deploy/install.sh (no Docker daemon/network)."""
import importlib.util
import os
import pathlib
import re
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
INSTALL = REPO_ROOT / 'deploy' / 'install.sh'


def write_exec(path, text):
    path.write_text(text)
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


class InstallScriptTest(unittest.TestCase):
    def run_install(self, missing_service='', existing_volumes='', existing_install=False):
        with tempfile.TemporaryDirectory(prefix='arcstream-install-test-') as td:
            root = pathlib.Path(td)
            bin_dir = root / 'bin'
            bin_dir.mkdir()
            docker_log = root / 'docker.log'
            write_exec(bin_dir / 'docker', '''#!/usr/bin/env bash
set -euo pipefail
printf '%s|%s\\n' "$PWD" "$*" >> "$DOCKER_LOG"
if [[ "${1:-}" == "compose" && "${2:-}" == "version" ]]; then
  echo "Docker Compose version v2.29.0"
  exit 0
fi
if [[ "${1:-}" == "info" ]]; then
  exit 0
fi
if [[ "${1:-}" == "volume" && "${2:-}" == "ls" ]]; then
  if [[ -n "${EXISTING_VOLUMES:-}" ]]; then
    printf '%s\n' "$EXISTING_VOLUMES"
  fi
  exit 0
fi
if [[ "$*" == *"ps --status running --services"* ]]; then
  for svc in kascada flaredb event-producer query-api dashboard gateway \\
             koral-identity koral-unified koral-merges koral-sessions koral-profiles; do
    if [[ -n "${MISSING_SERVICE:-}" && "$svc" == "$MISSING_SERVICE" ]]; then
      continue
    fi
    echo "$svc"
  done
  exit 0
fi
exit 0
''')
            write_exec(bin_dir / 'curl', '''#!/usr/bin/env bash
set -euo pipefail
out=""
url=""
args=("$@")
i=0
while [[ $i -lt ${#args[@]} ]]; do
  a="${args[$i]}"
  case "$a" in
    -o|--output)
      i=$((i + 1))
      out="${args[$i]:-}"
      ;;
    http://*|https://*)
      url="$a"
      ;;
  esac
  i=$((i + 1))
done
if [[ -n "$out" ]]; then
  mkdir -p "$(dirname "$out")"
  if [[ "$url" == */deploy/.env ]]; then
    cat > "$out" <<'ENV'
ARCSTREAM_VERSION=1.0.0
KASCADA_IMAGE=ghcr.io/jasadams/kascada:0.1.1@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
KORAL_IMAGE=ghcr.io/jasadams/koral:0.2.0@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
FLAREDB_IMAGE=ghcr.io/jasadams/flaredb:fla-282@sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc
ENV
  else
    printf 'stub downloaded file\\n' > "$out"
  fi
  exit 0
fi
case "$url" in
  *localhost:3000/health) exit 0 ;;
  *localhost:3000/)
    printf '<html>stub</html>\\n'
    exit 0
    ;;
  *localhost:3000/graphql)
    if printf '%s' "$*" | grep -q dashboardStats; then
      printf '{"data":{"dashboardStats":{"totalUsers":7,"totalEvents":42}}}'
    else
      printf '{"data":{"__typename":"Query"}}'
    fi
    exit 0
    ;;
esac
exit 0
''')
            if existing_install:
                install_dir = root / 'arcstream'
                install_dir.mkdir()
                (install_dir / 'docker-compose.yml').write_text('services: {}\n')
                if existing_install == 'current':
                    (install_dir / '.env').write_text('ARCSTREAM_VERSION=1.0.0\n')
                    (install_dir / 'docker-compose.koral.yml').write_text('services: {}\n')
            write_exec(bin_dir / 'sleep', '#!/usr/bin/env bash\nexit 0\n')
            write_exec(bin_dir / 'sysctl', '#!/usr/bin/env bash\necho 34359738368\n')
            env = os.environ.copy()
            env['PATH'] = f'{bin_dir}:{env.get("PATH", "")}'
            env['DOCKER_LOG'] = str(docker_log)
            env['MISSING_SERVICE'] = missing_service
            env['EXISTING_VOLUMES'] = existing_volumes
            result = subprocess.run(
                ['bash', str(INSTALL)], cwd=root, env=env,
                text=True, capture_output=True, timeout=120)
            return result, docker_log.read_text() if docker_log.exists() else ''

    def test_healthy_install_exits_zero_and_uses_remove_orphans(self):
        result, log = self.run_install()
        self.assertEqual(result.returncode, 0,
                         f'stdout:\n{result.stdout}\nstderr:\n{result.stderr}')
        self.assertIn('Arcstream is running!', result.stdout)
        up_lines = [line for line in log.splitlines() if ' up -d ' in line]
        self.assertEqual(len(up_lines), 1, log)
        self.assertIn('--remove-orphans', up_lines[0])
        self.assertNotIn('/arcstream/arcstream', log)
        self.assertIn('ps --status running --services', log)

    def test_one_missing_service_exits_nonzero(self):
        result, _log = self.run_install(missing_service='gateway')
        self.assertNotEqual(result.returncode, 0,
                            f'stdout:\n{result.stdout}\nstderr:\n{result.stderr}')
        self.assertIn('Timed out waiting', result.stdout + result.stderr)

    def test_existing_data_volume_refused_before_start(self):
        result, log = self.run_install(
            existing_volumes='arcstream_flaredb-data', existing_install='current')
        self.assertNotEqual(result.returncode, 0,
                            f'stdout:\n{result.stdout}\nstderr:\n{result.stderr}')
        self.assertIn('arcstream_flaredb-data', result.stderr)
        self.assertIn('fresh volumes', result.stderr)
        self.assertIn('cd arcstream && docker compose --env-file .env '
                      '-f docker-compose.yml -f docker-compose.koral.yml down -v',
                      result.stderr)
        self.assertNotIn(' up -d ', log)

    def test_koral_defaults_documented_and_wired_into_compose(self):
        env_text = (REPO_ROOT / 'deploy' / '.env').read_text()
        defaults = {
            'KORAL_CORES': '2',
            'KORAL_READ_BUFFER_SIZE': '8388608',
            'KORAL_STATE_MAX_MEMTABLE_SIZE': '16777216',
            'KORAL_STATE_MAX_JOURNAL_SIZE': '536870912',
            'KORAL_GROUP_CACHE': '1000000',
            'KORAL_STATE_CACHE_SIZE': '33554432',
            'KORAL_MINI_BATCH_ENABLED': 'true',
        }
        for key, value in defaults.items():
            self.assertIn(f'{key}={value}', env_text)
        compose = (REPO_ROOT / 'deploy' / 'docker-compose.koral.yml').read_text()
        services = ('koral-identity', 'koral-unified', 'koral-merges',
                    'koral-sessions', 'koral-profiles')
        all_jobs = ('KORAL_CORES', 'KORAL_READ_BUFFER_SIZE', 'KORAL_STATE_MAX_MEMTABLE_SIZE',
                    'KORAL_STATE_MAX_JOURNAL_SIZE')
        profile_only = ('KORAL_GROUP_CACHE', 'KORAL_STATE_CACHE_SIZE')
        for service in services:
            match = re.search(
                rf'^  {re.escape(service)}:\n(.*?)(?=^  \S|^\S|\Z)',
                compose, re.S | re.M)
            self.assertIsNotNone(match, service)
            block = match.group(1)
            for key in all_jobs:
                self.assertIn(f'{key}: "${{{key}:-{defaults[key]}}}"', block, service)
            for key in profile_only:
                if service == 'koral-profiles':
                    self.assertIn(f'{key}: "${{{key}:-{defaults[key]}}}"', block, service)
                else:
                    self.assertNotIn(key, block, service)
            key = 'KORAL_MINI_BATCH_ENABLED'
            if service == 'koral-profiles':
                self.assertIn(f'{key}: "${{{key}:-{defaults[key]}}}"', block, service)
            else:
                self.assertNotIn(key, block, service)
        readme = (REPO_ROOT / 'README.md').read_text()
        self.assertIn('about 10 GB', readme)
        self.assertIn('123 million events within 4 GB', readme)
        self.assertNotIn('PENDING', readme)
        self.assertNotIn('12 GB', readme)

    def test_verify_reference_runs_use_each_jobs_mini_batch_setting(self):
        spec = importlib.util.spec_from_file_location(
            'koral_verify', REPO_ROOT / 'deploy' / 'koral' / 'verify.py')
        for shell, expected in (({}, 'true'),
                                ({'KORAL_MINI_BATCH_ENABLED': 'false'}, 'false')):
            with mock.patch.dict(os.environ, shell), mock.patch.object(sys, 'argv', ['verify.py']):
                if not shell:
                    os.environ.pop('KORAL_MINI_BATCH_ENABLED', None)
                verify = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(verify)
                commands = []
                with mock.patch.object(verify.subprocess, 'run',
                                       lambda command, **kwargs: commands.append(command)), \
                        mock.patch.object(verify, 'read', lambda topic: []):
                    verify.reference('profiles.sql', 'profile-updates')
                    verify.reference('sessions.sql', 'session-events')
            self.assertIn(f'KORAL_MINI_BATCH_ENABLED={expected}', commands[0])
            self.assertEqual(commands[0][-1], verify.KORAL_IMAGE)
            self.assertNotIn('KORAL_MINI_BATCH_ENABLED', ' '.join(commands[1]))

    def test_existing_volume_hint_works_for_old_install_without_env(self):
        result, log = self.run_install(
            existing_volumes='arcstream_flaredb-data', existing_install='legacy')
        self.assertNotEqual(result.returncode, 0,
                            f'stdout:\n{result.stdout}\nstderr:\n{result.stderr}')
        self.assertIn('cd arcstream && docker compose -f docker-compose.yml down -v',
                      result.stderr)
        self.assertNotIn('--env-file', result.stderr)
        self.assertNotIn(' up -d ', log)


if __name__ == '__main__':
    unittest.main()
