"""Dedicated Bybit scanner; no bridge, keys, private API or execution."""

import asyncio

import json

import os

from pathlib import Path

import ws_price_qty_sanity as core

import bybit_public

import async_audit_writer



if __name__ == '__main__':

    import signal

    def terminate(signum,frame):raise KeyboardInterrupt

    signal.signal(signal.SIGTERM,terminate)

    root = Path(__file__).resolve().parents[2]

    config_path = root / 'runtime/bybit_public/bybit_ws_sanity_v0_2/config.json'

    config = json.loads(config_path.read_text(encoding='utf-8'))

    bybit_public.validate_config(config)

    bybit_public.configure_environment(config['environment'])

    pid = config_path.parent / 'bybit_scanner.pid'

    pid.write_text(str(os.getpid()))

    async_audit_writer.start()

    try:

        raise SystemExit(asyncio.run(core.run(config_path, market_data=bybit_public)))

    finally:

        async_audit_writer.close()

        if pid.exists() and pid.read_text().strip() == str(os.getpid()):

            pid.unlink()

