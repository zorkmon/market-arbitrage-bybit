"""Readiness-gated Bybit operator controls. No exchange signing or order client."""
import argparse
import contextlib
import ctypes
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
import uuid
from datetime import datetime, timezone

AGENTS = ('executor-1', 'executor-2')
PORTS = {'executor-1': 8865, 'executor-2': 8866, 'dashboard': 8091}
START_ORDER = (*AGENTS, 'scanner', 'dashboard')
STOP_ORDER = ('dashboard', 'scanner', *reversed(AGENTS))
ENTRIES = {'scanner': 'src/bybit_ws_sanity_v0_2/bybit_scanner.py',
           'dashboard': 'src/arbitrage_dashboard_v0_1/bybit_dashboard.py',
           **{a: 'src/bybit_execution_agent_v0_2/execution_agent.py' for a in AGENTS}}
WS = 'runtime/bybit_public/bybit_ws_sanity_v0_2'
REST = 'runtime/bybit_public/bybit_rest_triangle_purchase_v0_1'


def load(path):
    return json.loads(Path(path).read_text(encoding='utf-8-sig'))


def save(path, value):
    path = Path(path); path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix('.tmp')
    tmp.write_text(json.dumps(value, indent=2), encoding='utf-8')
    os.replace(tmp, path)


def validate(root, mode):
    expected = 'demo' if mode == 'dev' else 'live'
    configs = [load(root / WS / 'config.json'), load(root / REST / 'config.json')]
    for config in configs:
        if config.get('environment') != expected:
            raise ValueError(f'Environment rejected: {mode} requires {expected}')
        if (config.get('exchange') != 'bybit' or config.get('execute') is not False or
                config.get('dry_run') is not True or config.get('scanner_only') is not True):
            raise ValueError('Safety rejected: Bybit execute=false, dry_run=true, scanner_only=true required')
    c = configs[0]
    if (c.get('execution_agent_ws_urls') != ['ws://127.0.0.1:8865', 'ws://127.0.0.1:8866'] or
            c.get('execution_transport_mode') != 'websocket' or c.get('paper_bridge_enabled') is not False):
        raise ValueError('Exactly two native loopback agents and no legacy bridge required')
    if c.get('dev_canary_until') or c['min_profit_percent'] <= 0:
        raise ValueError('Operator start refuses a canary or non-positive target')
    for entry in set(ENTRIES.values()):
        if not (root / entry).is_file():
            raise ValueError(f'Missing application file: {entry}')
    return c


def choose_python(root, explicit=None):
    candidates = [Path(explicit)] if explicit else []
    for parent in (root, *root.parents):
        candidates.append(parent / ('.venv/Scripts/python.exe' if os.name == 'nt' else '.venv/bin/python'))
        # A release in /opt/.../releases/VERSION uses BASE/.venv.
    for candidate in candidates:
        if candidate.is_file():
            result = subprocess.run([str(candidate), '-c', 'import sys,websockets,nicegui; assert sys.version_info >= (3,11)'],
                                    capture_output=True, timeout=30)
            if result.returncode == 0:
                # Resolve the location, not symlinks: Linux venv/bin/python usually
                # points to system Python; executing the target loses the venv.
                return os.path.abspath(candidate)
            if explicit:
                break
    raise ValueError('Missing or invalid Python runtime (Python 3.11+, websockets, nicegui required)')


def dashboard_environment(root, production=False):
    result = {k: v for k, v in os.environ.items() if k.startswith('ARBITRAGE_DASHBOARD_')}
    # Existing production EnvironmentFile; a local copy is optional, never printed.
    envfile = root / 'runtime/dashboard.env'
    if production:
        envfile = Path(os.environ.get('ARBITRAGE_DASHBOARD_ENV_FILE', root / 'runtime/dashboard.env'))
    if envfile.exists():
        for line in envfile.read_text(encoding='utf-8-sig').splitlines():
            if not line.strip() or line.lstrip().startswith('#'):
                continue
            key, sep, value = line.partition('=')
            if not sep or not key.startswith('ARBITRAGE_DASHBOARD_'):
                raise ValueError('Invalid dashboard environment file')
            result.setdefault(key, value.strip().strip('"').strip("'"))
    user = result.get('ARBITRAGE_DASHBOARD_USERNAME')
    password = result.get('ARBITRAGE_DASHBOARD_PASSWORD') or result.get('ARBITRAGE_DASHBOARD_PASSWORD_HASH')
    if bool(user) != bool(password) or (production and not (user and password)):
        raise ValueError('Dashboard authentication configuration incomplete')
    if result.get('ARBITRAGE_DASHBOARD_PORT', '8091') != '8091':
        raise ValueError('Bybit dashboard port must be 8091')
    result['ARBITRAGE_DASHBOARD_PORT'] = '8091'
    return result, 'AUTHENTICATED' if user else 'LOCAL_LOOPBACK_PREVIEW'


def port_open(port):
    """Inspect listeners without sending invalid handshakes to WebSocket servers."""
    if os.name != 'nt':
        for name in ('tcp', 'tcp6'):
            for line in Path('/proc/net/' + name).read_text().splitlines()[1:]:
                parts = line.split()
                if parts[3] == '0A' and int(parts[1].rsplit(':', 1)[1], 16) == port:
                    return True
        return False
    from ctypes import wintypes
    api = ctypes.WinDLL('iphlpapi').GetExtendedTcpTable
    api.argtypes = [ctypes.c_void_p, ctypes.POINTER(wintypes.DWORD), wintypes.BOOL, wintypes.ULONG, ctypes.c_int, wintypes.ULONG]
    for family, row_size, state_offset, port_offset in ((2, 24, 0, 8), (23, 56, 48, 20)):
        size = wintypes.DWORD(0)
        code = api(None, ctypes.byref(size), False, family, 5, 0)
        if code not in (0, 122):
            raise OSError(f'TCP table lookup failed: {code}')
        buffer = ctypes.create_string_buffer(size.value)
        if api(buffer, ctypes.byref(size), False, family, 5, 0):
            raise OSError('TCP table lookup failed')
        data = buffer.raw
        for offset in range(4, 4 + int.from_bytes(data[:4], 'little') * row_size, row_size):
            state = int.from_bytes(data[offset + state_offset:offset + state_offset + 4], 'little')
            actual_port = int.from_bytes(data[offset + port_offset:offset + port_offset + 2], 'big')
            if state == 2 and actual_port == port:
                return True
    return False


def process_identity(pid):
    """OS creation identity prevents PID reuse from authorizing a stop."""
    if os.name != 'nt':
        try:
            return Path(f'/proc/{int(pid)}/stat').read_text().rsplit(')', 1)[1].split()[19]
        except (OSError, IndexError):
            return None
    from ctypes import wintypes
    kernel = ctypes.WinDLL('kernel32', use_last_error=True)
    kernel.OpenProcess.restype = wintypes.HANDLE
    handle = kernel.OpenProcess(0x1000, False, int(pid))
    if not handle:
        return None
    try:
        creation, exit_time, system, user = (wintypes.FILETIME() for _ in range(4))
        kernel.GetProcessTimes.argtypes = [wintypes.HANDLE, *([ctypes.POINTER(wintypes.FILETIME)] * 4)]
        if not kernel.GetProcessTimes(handle, *map(ctypes.byref, (creation, exit_time, system, user))):
            return None
        code = wintypes.DWORD()
        kernel.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
        if not kernel.GetExitCodeProcess(handle, ctypes.byref(code)) or code.value != 259:
            return None
        return str((creation.dwHighDateTime << 32) | creation.dwLowDateTime)
    finally:
        kernel.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel.CloseHandle(handle)


def wait_for(check, seconds, description, tick=None):
    deadline = time.monotonic() + seconds
    last = ''
    while time.monotonic() < deadline:
        if tick:
            tick()
        try:
            if check():
                return
        except (OSError, ValueError, KeyError, TypeError) as error:
            last = str(error)
        time.sleep(.5)
    raise RuntimeError(f'Readiness timeout: {description}; {last}')


def scanner_ready(root, started, environment):
    s = load(root / WS / 'state/scanner_state.json')
    stamp = datetime.fromisoformat(s['updated_at_utc'].replace('Z', '+00:00')).timestamp()
    if not (started <= stamp <= time.time() + 2 and time.time() - stamp < 15):
        return False
    agents = s['execution_agents']['agents']
    expected = s['required_pair_count']
    return (s['environment'] == environment and s['orders_submitted'] == 0 and expected > 0 and
            s['ready_pair_count'] == expected and
            s['initialized_pair_count'] == expected and s['missing_required_symbols'] == [] and
            s['configured_triangle_count'] > 0 and
            s['unique_triangles_covered'] == s['configured_triangle_count'] and
            {a['agent_id'] for a in agents} == set(AGENTS) and len(agents) == 2 and
            all(a['state'] == 'READY' and a['heartbeat_age_ms'] < 15000 for a in agents))


def http_ready():
    with urllib.request.urlopen('http://127.0.0.1:8091/', timeout=3) as response:
        return response.status == 200 and b'Arbitrage Monitor' in response.read()


def current_errors(root, offsets):
    errors = []
    for folder in (root / WS / 'logs', root / 'runtime/bybit_public/bybit_execution_agent_v0_2/logs'):
        for path in folder.glob('*.log'):
            with path.open('rb') as stream:
                stream.seek(offsets.get(str(path), 0))
                for line in stream.read().decode('utf-8', errors='replace').splitlines():
                    if any(t in line for t in (' - ERROR - ', ' - CRITICAL - ', 'Traceback (most recent call last)', 'Task exception was never retrieved')):
                        errors.append({'file': path.name, 'line': line[:400]})
    return errors


class Operator:
    def __init__(self, root, mode, platform, timeout=180, python=None):
        self.root, self.mode, self.platform = Path(root).resolve(), mode, platform
        self.timeout, self.python = timeout, python
        self.control = self.root / 'runtime/operator_control'
        self.manifest = self.control / 'owner.json'
        self.started = []
        self.records = {}

    def unit(self, role):
        return f'bybit-execution-agent@{role}.service' if role in AGENTS else f'bybit-{role}.service'

    def active(self, role):
        if self.platform == 'linux':
            value = subprocess.run(['systemctl', 'show', self.unit(role), '--property=MainPID', '--value'],
                                   capture_output=True, text=True, check=True).stdout.strip()
            return int(value or 0) > 0
        record = self.records.get(role)
        if not record:
            return False
        try:
            status = load(record['status'])
            return status.get('token') == record['token'] and process_identity(status['pid']) == status['identity']
        except (OSError, ValueError, KeyError):
            return False

    def persist(self):
        save(self.manifest, {'root': str(self.root), 'mode': self.mode, 'records': self.records})

    def launch(self, role):
        print(f'START {role}', flush=True)
        # Mark before service start; even a failed systemctl transaction may have started a worker.
        self.started.append(role)
        if self.platform == 'linux':
            subprocess.run(['systemctl', 'start', self.unit(role)], check=True)
            return
        token = uuid.uuid4().hex
        directory = self.control / token; directory.mkdir(parents=True)
        record = {'token': token, 'status': str(directory / 'status.json'), 'stop': str(directory / 'stop')}
        self.records[role] = record; self.persist()
        environment = os.environ.copy()
        for key in list(environment):
            if key.startswith('BYBIT_') or key.startswith('ARBITRAGE_'):
                environment.pop(key)
        environment.update(self.dashboard_env)
        environment.update(BYBIT_LOCAL_READONLY='1', BYBIT_LOCAL_PROFILE=self.mode,
                           ARBITRAGE_DASHBOARD_ROOT_PATH='', PYTHONDONTWRITEBYTECODE='1', PYTHONUNBUFFERED='1')
        args = [self.python, str(self.root / 'deploy/operator_worker.py'), '--root', str(self.root),
                '--role', role, '--token', token, '--directory', str(directory),
                '--entry', str(self.root / ENTRIES[role])]
        with (directory / 'stdout.log').open('wb') as out, (directory / 'stderr.log').open('wb') as err:
            process = subprocess.Popen(args, cwd=self.root, env=environment, stdout=out, stderr=err,
                                       creationflags=subprocess.CREATE_NO_WINDOW if os.name == 'nt' else 0)
        record['launcher_pid'] = process.pid
        self.persist()

    def stop_one(self, role):
        print(f'STOP {role}', flush=True)
        if self.platform == 'linux':
            subprocess.run(['systemctl', 'stop', self.unit(role)], check=True)
        elif self.active(role):
            Path(self.records[role]['stop']).write_text(self.records[role]['token'], encoding='utf-8')
        wait_for(lambda: not self.active(role), 30, f'{role} clean shutdown')
        if role in PORTS:
            wait_for(lambda: not port_open(PORTS[role]), 10, f'{role} port closed')

    def ensure_alive(self):
        for role in self.started:
            # Status file may not yet exist immediately after Popen.
            if self.platform == 'windows' and not Path(self.records[role]['status']).exists():
                continue
            if not self.active(role):
                raise RuntimeError(f'{role} exited during startup; see component stderr log')

    def start(self):
        if self.platform == 'linux':
            if self.mode != 'prod' or socket.gethostname() != 'portfolio-host':
                raise ValueError('Linux control is restricted to Singapore production')
            for role in START_ORDER:
                working = subprocess.check_output(['systemctl', 'show', self.unit(role), '-p', 'WorkingDirectory', '--value'], text=True).strip()
                if Path(working).resolve() != self.root:
                    raise ValueError(f'{self.unit(role)} does not point to this release')
                if self.active(role):
                    raise ValueError(f'{self.unit(role)} already active; stop the application first')
                # Prevent implicit systemd SIGKILL on normal timeout.
                settings = subprocess.check_output(['systemctl', 'show', self.unit(role), '-p', 'SendSIGKILL', '--value'], text=True).strip()
                if settings != 'no':
                    raise ValueError(f'{self.unit(role)} requires SendSIGKILL=no')
        c = validate(self.root, self.mode)
        self.python = choose_python(self.root, self.python)
        self.dashboard_env, auth = dashboard_environment(self.root, self.platform == 'linux')
        self.python_validation(c)
        print(f'CONFIG PASS mode={self.mode} environment={c["environment"]} execute=false dry_run=true agents=2 auth={auth}', flush=True)
        if self.manifest.exists() and self.platform == 'windows':
            old = load(self.manifest)
            if old.get('root') != str(self.root) or old.get('mode') != self.mode:
                raise ValueError('Ownership manifest mismatch')
            self.records = old['records']
            if any(self.active(role) for role in self.records):
                raise ValueError('Deployment already owns active processes; stop it first')
            self.records = {}
        occupied = [p for p in PORTS.values() if port_open(p)]
        if occupied:
            raise ValueError(f'Occupied ports {occupied}; no unrelated process will be stopped')
        started = time.time()
        folders = (self.root / WS / 'logs', self.root / 'runtime/bybit_public/bybit_execution_agent_v0_2/logs')
        offsets = {str(p): p.stat().st_size for d in folders for p in d.glob('*.log')}
        try:
            for role in AGENTS:
                self.launch(role)
                wait_for(lambda: self.active(role) and port_open(PORTS[role]), 45, role, self.ensure_alive)
                print(f'PASS {role} process and port ready', flush=True)
            self.launch('scanner')
            wait_for(lambda: scanner_ready(self.root, started, c['environment']), self.timeout,
                     'fresh scanner state, all required books initialized and agents READY', self.ensure_alive)
            print('PASS scanner fresh; complete market-data coverage; two agents READY', flush=True)
            self.launch('dashboard')
            wait_for(lambda: self.active('dashboard') and port_open(8091) and http_ready(), 45,
                     'dashboard HTTP 200', self.ensure_alive)
            errors = current_errors(self.root, offsets)
            if errors:
                raise RuntimeError('Current-run log errors: ' + json.dumps(errors))
            result = dict(result='PASS', mode=self.mode, environment=c['environment'], started=started,
                          root=str(self.root), coverage=load(self.root / WS / 'state/scanner_state.json'),
                          current_run_errors=errors, orders_submitted=0, authentication=auth)
            save(self.control / 'start_result.json', result)
            print('PASS dashboard HTTP 200; current-run logs clean; real orders blocked', flush=True)
            print('START RESULT: PASS', flush=True)
        except BaseException:
            print('Partial startup failed: cleaning up only components started by this attempt', flush=True)
            for role in STOP_ORDER:
                if role in self.started:
                    try:
                        self.stop_one(role)
                    except Exception as error:
                        print(f'CLEANUP FAIL {role}: {error}', flush=True)
            raise

    def python_validation(self, config):
        code = ('import sys,json;sys.path.insert(0,"src/bybit_ws_sanity_v0_2");'
                'import bybit_public as api,ws_price_qty_sanity as core;'
                'c=json.load(open("' + WS + '/config.json",encoding="utf-8-sig"));core.validate_config(c,api)')
        checked = subprocess.run([self.python, '-c', code], cwd=self.root, capture_output=True, text=True)
        if checked.returncode:
            raise ValueError('Native configuration rejected: ' + checked.stderr[-1000:])

    def stop(self):
        if self.platform == 'linux':
            if socket.gethostname() != 'portfolio-host':
                raise ValueError('Wrong host')
        elif self.manifest.exists():
            owner = load(self.manifest)
            if owner.get('root') != str(self.root) or owner.get('mode') != self.mode:
                raise ValueError('Ownership manifest mismatch; no process stopped')
            self.records = owner['records']
        failures = []
        for role in STOP_ORDER:
            try:
                self.stop_one(role)
            except Exception as error:
                failures.append(f'{role}: {error}')
        if any(port_open(p) for p in PORTS.values()):
            failures.append('Required port still occupied; unrelated process left untouched')
        if failures:
            save(self.control / 'stop_result.json', {'result': 'FAIL', 'mode': self.mode, 'errors': failures})
            raise RuntimeError('; '.join(failures))
        save(self.control / 'stop_result.json', {'result': 'PASS', 'mode': self.mode, 'ports_closed': True})
        print('STOP RESULT: PASS', flush=True)


@contextlib.contextmanager
def operator_lock():
    path = Path(tempfile.gettempdir()) / 'bybit-arbitrage-operator.lock'
    # Persistent inode; unlinking a lock file permits races with waiting operators.
    with path.open('a+b') as stream:
        stream.seek(0); stream.write(b'0'); stream.flush(); stream.seek(0)
        if os.name == 'nt':
            import msvcrt
            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            yield
        finally:
            stream.seek(0)
            if os.name == 'nt':
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(stream, fcntl.LOCK_UN)


class Tee:
    def __init__(self, console, file): self.console, self.file = console, file
    def write(self, value): self.console.write(value); self.file.write(value); self.flush()
    def flush(self): self.console.flush(); self.file.flush()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('start', 'stop'))
    parser.add_argument('--mode', choices=('dev', 'prod'), required=True)
    parser.add_argument('--platform', choices=('windows', 'linux'), required=True)
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--python')
    parser.add_argument('--timeout', type=int, default=180)
    args = parser.parse_args()
    root = args.root.resolve()
    directory = root / 'runtime/operator_control'; directory.mkdir(parents=True, exist_ok=True)
    with (directory / 'operator.log').open('a', encoding='utf-8') as log, contextlib.redirect_stdout(Tee(sys.stdout, log)), contextlib.redirect_stderr(Tee(sys.stderr, log)):
        print(f'BYBIT {args.action.upper()} UTC={datetime.now(timezone.utc).isoformat()} root={root}', flush=True)
        try:
            with operator_lock():
                operator = Operator(root, args.mode, args.platform, args.timeout, args.python)
                getattr(operator, args.action)()
            return 0
        except Exception as error:
            print(f'{args.action.upper()} RESULT: FAIL: {error}', flush=True)
            return 1


if __name__ == '__main__':
    raise SystemExit(main())
