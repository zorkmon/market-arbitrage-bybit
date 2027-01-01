"""Isolated loopback dashboard."""
import os
import runpy
from pathlib import Path

if __name__ == '__main__':
    project = Path(__file__).resolve().parents[2]
    runtime = project / 'runtime/bybit_public'
    port = int(os.environ.get('ARBITRAGE_DASHBOARD_PORT', '8091'))
    # Public deployments require an authenticated reverse proxy; bind only loopback.
    os.environ.update(ARBITRAGE_APP_ROOT=str(runtime), ARBITRAGE_DASHBOARD_PORT=str(port), BYBIT_LOCAL_READONLY='1')
    os.environ.setdefault('ARBITRAGE_DASHBOARD_ROOT_PATH', '')
    os.environ.pop('ARBITRAGE_ACTIVE_BRIDGE_CONFIG', None)
    os.chdir(runtime)
    runpy.run_path(str(Path(__file__).with_name('dashboard.py')), run_name='__main__')
