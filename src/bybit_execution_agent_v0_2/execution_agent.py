"""Two loopback Bybit agents; final REST/preflight only, orders prohibited."""

import argparse

import asyncio

import json

import logging

from logging.handlers import TimedRotatingFileHandler

import time

from pathlib import Path

import websockets

from business_engine import BybitExecutionEngine

from rules_cache import REFRESH_AFTER_SECONDS

from service import ExecutionAgentService

import async_audit_writer

from ws_price_qty_sanity import write_scanner_state



ROOT = Path(__file__).resolve().parents[2]



async def run(agent_id):

    if agent_id not in ('executor-1', 'executor-2'):

        raise ValueError('Only two configured Bybit execution agents are permitted')

    scanner_config = ROOT/'runtime/bybit_public/bybit_ws_sanity_v0_2/config.json'

    directory = ROOT/'runtime/bybit_public/bybit_execution_agent_v0_2'

    directory.mkdir(parents=True,exist_ok=True)

    log_path=directory/'logs'/f'{agent_id}.log'

    log_path.parent.mkdir(parents=True,exist_ok=True)

    handler=TimedRotatingFileHandler(log_path,when='midnight',backupCount=14,encoding='utf-8')

    formatter=logging.Formatter('%(asctime)sZ - %(levelname)s - %(message)s')

    formatter.converter=time.gmtime

    handler.setFormatter(formatter)

    logging.basicConfig(level=logging.INFO,handlers=[handler,logging.StreamHandler()])

    async_audit_writer.start()

    engine = await asyncio.to_thread(BybitExecutionEngine, scanner_config, agent_id)

    service = ExecutionAgentService(environment=engine.config['environment'],agent_id=agent_id,processor=engine.process,

        journal_path=directory/'state'/(agent_id+'_accepted_ids.txt'),

        audit_dir=directory/'audit'/agent_id,

        state_path=directory/'state'/(agent_id+'_state.json'),

        heartbeat_log_interval_seconds=300)

    async def refresh():

        def pool_idle():

            if service.in_flight_id is not None:

                return False

            for peer in ('executor-1', 'executor-2'):

                if peer == agent_id:

                    continue

                try:

                    state = json.loads((directory/'state'/f'{peer}_state.json').read_text())

                    if state.get('busy'):

                        return False

                except (OSError, ValueError):

                    return False

            return True

        while True:

            write_scanner_state(directory/'state'/(agent_id+'_rest.json'),

                dict(engine.monitor.snapshot(),updated_at_ms=int(time.time()*1000),

                     agent_id=agent_id,rules_age_seconds=time.monotonic()-engine.rules_at))

            await asyncio.sleep(3)

            if time.monotonic()-engine.rules_at < REFRESH_AFTER_SECONDS:

                continue

            try:

                await asyncio.to_thread(engine.refresh_rules, pool_idle)

            except Exception:

                logging.exception('Instrument refresh failed; retaining last valid rules without blocking opportunities')

                await asyncio.sleep(60)

    refresh_task = asyncio.create_task(refresh())

    try:

        port = 8865 if agent_id == 'executor-1' else 8866

        async with websockets.serve(service.handler,'127.0.0.1',port,ping_interval=None,max_size=2*1024*1024):

            await asyncio.Future()

    finally:

        refresh_task.cancel()

        await asyncio.gather(refresh_task,return_exceptions=True)

        await asyncio.to_thread(async_audit_writer.close)



if __name__ == '__main__':

    import signal

    def terminate(signum,frame):raise KeyboardInterrupt

    signal.signal(signal.SIGTERM,terminate)

    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument('--agent-id', required=True, choices=('executor-1','executor-2'))

    asyncio.run(run(parser.parse_args().agent_id))

