"""Operator safety, lifecycle fault injection, platform parser and native demo contract."""
import contextlib
import io
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'deploy'))
sys.path.insert(0, str(ROOT / 'src/bybit_ws_sanity_v0_2'))
import operator_control as op
import bybit_public as api
import ws_price_qty_sanity as core

FILES = ('START_STOP_README.txt', 'start_application.sh', 'stop_application.sh',
         'start_application_windows.ps1', 'stop_application_windows.ps1',
         'start_dev_windows.ps1', 'stop_dev_windows.ps1', 'start_prod_windows.ps1', 'stop_prod_windows.ps1')


class OperatorTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.config = json.loads((ROOT / 'src/bybit_ws_sanity_v0_2/config.example.json').read_text(encoding='utf-8'))
        self.write_configs('demo')
        for entry in set(op.ENTRIES.values()):
            p = self.root / entry; p.parent.mkdir(parents=True, exist_ok=True); p.touch()
        self.addCleanup(api.configure_environment, 'live')

    def write_configs(self, env, **flags):
        self.config.update(environment=env, **flags)
        for relative in (op.WS, op.REST):
            op.save(self.root / relative / 'config.json', self.config)

    def test_required_payload_files_and_no_binance_services(self):
        for name in FILES:
            self.assertTrue((ROOT / name).is_file(), name)
        body = (ROOT / 'deploy/operator_control.py').read_text(encoding='utf-8')
        self.assertNotIn('binance-', body)
        self.assertNotIn('kill -9', body)
        for name in ('bybit-scanner.service', 'bybit-dashboard.service', 'bybit-execution-agent@.service'):
            self.assertIn('SendSIGKILL=no', (ROOT / 'deploy/example_deployment' / name).read_text())

    def test_dev_rejects_live_and_prod_rejects_demo(self):
        with self.assertRaises(ValueError): op.validate(self.root, 'prod')
        self.write_configs('live')
        with self.assertRaises(ValueError): op.validate(self.root, 'dev')

    def test_prod_rejects_unsafe_flags_in_either_config(self):
        for relative in (op.WS, op.REST):
            for flag, value in [('execute', True), ('dry_run', False), ('scanner_only', False), ('execute', 0), ('dry_run', 1)]:
                self.write_configs('live')
                config = dict(self.config, **{flag: value}); op.save(self.root / relative / 'config.json', config)
                with self.assertRaises(ValueError, msg=(relative, flag, value)): op.validate(self.root, 'prod')

    def test_rejects_agent_count_canary_and_legacy_bridge(self):
        for delta in ({'execution_agent_ws_urls': ['ws://127.0.0.1:8865']}, {'paper_bridge_enabled': True},
                      {'min_profit_percent': -.75}, {'dev_canary_until': 1}):
            self.config = json.loads((ROOT / 'src/bybit_ws_sanity_v0_2/config.example.json').read_text())
            self.write_configs('live', **delta)
            with self.assertRaises(ValueError): op.validate(self.root, 'prod')

    def test_native_demo_config_and_endpoints(self):
        core.validate_config(self.config, api)
        api.configure_environment('demo')
        self.assertEqual(api.REST_ROOT, 'https://api-demo.bybit.com')
        self.assertEqual(api.WS_ROOT, 'wss://stream.bybit.com/v5/public/spot')
        with self.assertRaises(ValueError): api.public_get('order/create')
        with self.assertRaises(ValueError): api.configure_environment('testnet')

    def test_native_policy_keeps_demo_transport_identity(self):
        from bybit_paper_bridge import policy_from_config
        import bybit_bridge
        policy = policy_from_config(self.config)
        self.assertEqual(policy['environment'], 'demo')
        # Environment mismatch fails before any leg/order handling.
        with self.assertRaisesRegex(ValueError, 'WRONG_EXCHANGE_OR_BASE'):
            bybit_bridge.validate_payload(dict(exchange='bybit', environment='live', base_currency='USDT'), {}, policy, 0)

    def test_worker_command_reports_native_entrypoint_to_dashboard(self):
        sys.path.insert(0, str(ROOT / 'src/arbitrage_dashboard_v0_1'))
        from dashboard_data import command_in_project, command_runs_script
        for role, entry in op.ENTRIES.items():
            command = f'python "{self.root / "deploy/operator_worker.py"}" --root "{self.root}" --role {role} --entry "{self.root / entry}"'
            self.assertTrue(command_in_project(command, self.root))
            self.assertTrue(command_runs_script(command, Path(entry).name))

    def test_demo_labels_never_claim_production(self):
        sys.path.insert(0, str(ROOT / 'src/arbitrage_dashboard_v0_1'))
        from dashboard import runtime_mode_labels
        connection, mode = runtime_mode_labels('demo', True, False)
        self.assertIn('DEMO', connection)
        self.assertIn('BLOCKED', mode)
        self.assertNotIn('PRODUCTION', connection)

    def test_credentials_and_preview_resolution(self):
        with patch.dict(os.environ, {}, clear=True):
            env, mode = op.dashboard_environment(self.root)
            self.assertEqual(mode, 'LOCAL_LOOPBACK_PREVIEW')
            self.assertEqual(env['ARBITRAGE_DASHBOARD_PORT'], '8091')
            with patch.dict(os.environ, {'ARBITRAGE_DASHBOARD_USERNAME': 'operator'}):
                with self.assertRaises(ValueError): op.dashboard_environment(self.root)
            (self.root / 'runtime/dashboard.env').write_text('ARBITRAGE_DASHBOARD_USERNAME=operator\nARBITRAGE_DASHBOARD_PASSWORD_HASH=hash\n')
            env, mode = op.dashboard_environment(self.root)
            self.assertEqual(mode, 'AUTHENTICATED')
            self.assertEqual(env['ARBITRAGE_DASHBOARD_PASSWORD_HASH'], 'hash')

    def test_python_runtime_resolves_and_validates(self):
        self.assertEqual(op.choose_python(self.root, sys.executable), os.path.abspath(sys.executable))
        with self.assertRaises(ValueError): op.choose_python(self.root, str(self.root / 'missing.exe'))

    def test_python_selection_preserves_virtual_environment_symlink(self):
        alias = self.root / 'venv-python'
        try: alias.symlink_to(sys.executable)
        except OSError: self.skipTest('Host does not permit executable symlink creation')
        with patch.object(op.subprocess, 'run') as run:
            run.return_value.returncode = 0
            self.assertEqual(op.choose_python(self.root, str(alias)), str(alias.absolute()))

    def run_fake_start(self, fail=None, occupied=False):
        controller = op.Operator(self.root, 'dev', 'windows', timeout=1)
        actions = []
        original = op.load
        def launch(role):
            actions.append(('start', role)); controller.started.append(role)
            if fail == role: raise RuntimeError('injected launch failure')
        def wait(check, seconds, desc, tick=None):
            if fail == 'scanner_ready' and 'fresh scanner' in desc:
                raise RuntimeError('injected readiness failure')
        with patch.object(op, 'choose_python', return_value=sys.executable), patch.object(controller, 'python_validation'), \
             patch.object(op, 'port_open', return_value=occupied), patch.object(op, 'wait_for', side_effect=wait), \
             patch.object(controller, 'launch', side_effect=launch), \
             patch.object(controller, 'stop_one', side_effect=lambda r: actions.append(('stop', r))), \
             patch.object(op, 'current_errors', return_value=[]), patch.object(op, 'load', wraps=op.load) as read:
            read.side_effect = lambda p: {} if str(p).endswith('scanner_state.json') else original(p)
            with contextlib.redirect_stdout(io.StringIO()):
                if fail or occupied:
                    with self.assertRaises((ValueError, RuntimeError)): controller.start()
                else:
                    controller.start()
        return actions

    def test_start_order_is_agents_scanner_dashboard(self):
        self.assertEqual(self.run_fake_start(), [('start', r) for r in op.START_ORDER])

    def test_partial_failure_cleans_only_started_components_in_reverse_business_order(self):
        for failure in ('executor-2', 'scanner_ready', 'dashboard'):
            actions = self.run_fake_start(fail=failure)
            started = [r for a, r in actions if a == 'start']
            self.assertEqual([r for a, r in actions if a == 'stop'], [r for r in op.STOP_ORDER if r in started])

    def test_occupied_port_refuses_before_launch_or_cleanup(self):
        self.assertEqual(self.run_fake_start(occupied=True), [])

    def test_stop_order(self):
        controller = op.Operator(self.root, 'dev', 'windows')
        actions = []
        with patch.object(controller, 'stop_one', side_effect=actions.append), patch.object(op, 'port_open', return_value=False), contextlib.redirect_stdout(io.StringIO()):
            controller.stop()
        self.assertEqual(actions, list(op.STOP_ORDER))

    def test_failed_stop_still_attempts_every_owned_component(self):
        controller = op.Operator(self.root, 'dev', 'windows')
        actions = []
        def stop(role):
            actions.append(role)
            if role == 'dashboard': raise RuntimeError('injected timeout')
        with patch.object(controller, 'stop_one', side_effect=stop), patch.object(op, 'port_open', return_value=False), contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(RuntimeError): controller.stop()
        self.assertEqual(actions, list(op.STOP_ORDER))

    def test_pid_reuse_never_authorizes_stop(self):
        controller = op.Operator(self.root, 'dev', 'windows')
        status = self.root / 'status.json'; stop = self.root / 'stop'
        op.save(status, dict(pid=123, identity='old', token='owned'))
        controller.records['scanner'] = dict(status=str(status), token='owned', stop=str(stop))
        with patch.object(op, 'process_identity', return_value='new'):
            controller.stop_one('scanner')
        self.assertFalse(stop.exists())

    def test_fresh_state_complete_coverage_and_two_ready_agents_required(self):
        start = time.time() - 2
        state = dict(updated_at_utc=op.datetime.now(op.timezone.utc).isoformat(), environment='demo', orders_submitted=0,
                     required_pair_count=190, ready_pair_count=190, initialized_pair_count=190, missing_required_symbols=[],
                     configured_triangle_count=204, unique_triangles_covered=204,
                     execution_agents={'agents': [dict(agent_id=a, state='READY', heartbeat_age_ms=1) for a in op.AGENTS]})
        path = self.root / op.WS / 'state/scanner_state.json'; op.save(path, state)
        self.assertTrue(op.scanner_ready(self.root, start, 'demo'))
        for change in ({'missing_required_symbols': ['BTCUSDT']}, {'ready_pair_count': 189}, {'initialized_pair_count': 189},
                       {'orders_submitted': 1}, {'environment': 'live'}, {'updated_at_utc': '2000-01-01T00:00:00+00:00'}):
            op.save(path, dict(state, **change)); self.assertFalse(op.scanner_ready(self.root, start, 'demo'))

    def test_log_scan_excludes_prior_run_errors(self):
        log = self.root / op.WS / 'logs/test.log'; log.parent.mkdir(parents=True)
        log.write_text('old - ERROR - prior run\n')
        offsets = {str(log): log.stat().st_size}
        with log.open('a') as stream: stream.write('new - INFO - healthy\n')
        self.assertEqual(op.current_errors(self.root, offsets), [])
        with log.open('a') as stream: stream.write('new - ERROR - real error\n')
        self.assertEqual(len(op.current_errors(self.root, offsets)), 1)

    def test_operator_log_duplicates_console(self):
        console, log = io.StringIO(), io.StringIO()
        op.Tee(console, log).write('START RESULT: PASS\n')
        self.assertEqual(console.getvalue(), log.getvalue())

    def test_process_identity_current_and_nonexistent(self):
        self.assertIsNotNone(op.process_identity(os.getpid()))
        self.assertIsNone(op.process_identity(99999999))

    def test_listening_port_lookup_does_not_connect_to_server(self):
        with socket.socket() as server:
            server.bind(('127.0.0.1', 0)); server.listen(); server.settimeout(.1)
            port = server.getsockname()[1]
            self.assertTrue(op.port_open(port))
            with self.assertRaises(socket.timeout): server.accept()
        self.assertFalse(op.port_open(port))

    def test_windows_scripts_parser(self):
        shell = shutil.which('powershell.exe') or shutil.which('pwsh')
        if not shell: self.skipTest('PowerShell parser unavailable on this host; required Windows acceptance is separate')
        for file in ROOT.glob('*.ps1'):
            if file.name not in FILES: continue
            command = "$t=$null; $e=$null; [System.Management.Automation.Language.Parser]::ParseFile('" + str(file).replace("'", "''") + "',[ref]$t,[ref]$e) > $null; if($e.Count){$e;exit 1}"
            result = subprocess.run([shell, '-NoProfile', '-Command', command], capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_linux_shell_syntax(self):
        bash = shutil.which('bash')
        git = shutil.which('git')
        if not bash and git:
            candidate = Path(git).resolve().parents[1] / 'usr/bin/bash.exe'
            if candidate.is_file(): bash = str(candidate)
        if not bash: self.skipTest('Bash unavailable locally; Debian artifact acceptance must run bash -n')
        for name in ('start_application.sh', 'stop_application.sh'):
            self.assertEqual(subprocess.run([bash, '-n', str(ROOT / name)], capture_output=True).returncode, 0)


if __name__ == '__main__': unittest.main()
