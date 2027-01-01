"""Shared Bybit instrument snapshots; network refresh never runs in process()."""
import json
import math
import os
import time
from pathlib import Path
import bybit_public as api

REFRESH_AFTER_SECONDS = 55 * 60


class RulesCache:
    def __init__(self, path, fetcher):
        self.path = Path(path)
        self.fetcher = fetcher
        self.snapshot = None
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.load()

    @staticmethod
    def decode(payload):
        if payload.get('exchange') != 'bybit':
            raise ValueError('Wrong instrument cache exchange')
        rows = payload['rows']
        markets = {m.symbol: m for m in api.normalize_instruments(rows)}
        rules = {r['symbol']: r for r in rows if r['symbol'] in markets}
        if not markets:
            raise ValueError('Empty instrument cache')
        for symbol, market in markets.items():
            row = rules[symbol]
            for value in (market.quantity_step, row['priceFilter']['tickSize'],
                          row['lotSizeFilter']['minOrderAmt'], row['lotSizeFilter']['maxLimitOrderQty']):
                if not math.isfinite(float(value)) or float(value) <= 0:
                    raise ValueError('Invalid instrument filter')
        stamp = float(payload['fetched_at'])
        if not math.isfinite(stamp) or stamp > time.time() + 5:
            raise ValueError('Invalid instrument timestamp')
        return markets, rules, stamp

    def load(self):
        try:
            candidate = self.decode(json.loads(self.path.read_text(encoding='utf-8')))
            if self.snapshot is None or candidate[2] > self.snapshot[2]:
                self.snapshot = candidate
        except (OSError, ValueError, KeyError, TypeError):
            pass  # A failed reload cannot destroy the last valid snapshot.

    def refresh(self, allowed=lambda: True, force=False):
        self.load()
        if not force and self.snapshot and time.time() - self.snapshot[2] < REFRESH_AFTER_SECONDS:
            return False
        if not allowed():
            return False
        lock = self.path.with_suffix('.refresh.lock')
        try:
            lock.mkdir()
        except FileExistsError:
            try:
                if time.time() - lock.stat().st_mtime > 120:
                    lock.rmdir()
            except OSError:
                pass
            return False
        temporary = self.path.with_name(f'.{self.path.name}.{os.getpid()}.tmp')
        try:
            self.load()
            if not force and self.snapshot and time.time() - self.snapshot[2] < REFRESH_AFTER_SECONDS:
                return False
            if not allowed():
                return False
            payload = dict(exchange='bybit', fetched_at=time.time(), rows=self.fetcher())
            candidate = self.decode(payload)
            temporary.write_text(json.dumps(payload), encoding='utf-8')
            temporary.replace(self.path)
            self.snapshot = candidate
            return True
        finally:
            temporary.unlink(missing_ok=True)
            lock.rmdir()

    def ensure(self, timeout_seconds=10.0):
        # Warm startup and opportunity readers never wait for cache renewal.
        if self.snapshot is not None:
            return self.snapshot
        deadline = time.monotonic() + max(0.0, timeout_seconds)
        last_error = None
        while True:
            self.load()
            if self.snapshot is not None:
                return self.snapshot
            try:
                # refresh() already owns the cross-process filesystem lock and
                # double-checks a snapshot published by another initializer.
                # Retry when its owner exits without publishing, or when a
                # stale lock has just been removed. Never bypass that lock.
                self.refresh()
            except (OSError, ValueError, KeyError, TypeError) as exc:
                last_error = exc
            if self.snapshot is not None:
                return self.snapshot
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ValueError('Bybit instrument cache unavailable') from last_error
            time.sleep(min(.05, remaining))
