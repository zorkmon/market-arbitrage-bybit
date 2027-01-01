"""Create fresh public-only Bybit config and adapt dashboard presentation paths."""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent
config = json.loads((ROOT / 'src/bybit_ws_sanity_v0_2/config.example.json').read_text())
config.update(exchange='bybit', execute=False, dry_run=True, scanner_only=True,
              fee_percent=0.1, websocket_depth_levels=1000,
              rest_depth_fallback_stages=[1000],
              fee_assumption='User-confirmed regular crypto spot taker 0.10% per leg; no MNT discount; fiat and special zones excluded',
              audit_log_file='logs/scanner_audit.log', audit_triangle_sample_count=5,
              test_duration_seconds=604800)
config['asset_class_priority'] = ['commodity', 'stablecoin']
config['asset_classes'].pop('fiat', None)
config['trade_limits'].pop('fiat', None)
config['symbol_trade_limit_overrides'] = {}
runtime = ROOT / 'runtime/bybit_public'
ws = runtime / 'bybit_ws_sanity_v0_2'
ws.mkdir(parents=True, exist_ok=True)
if not (ws / 'config.json').exists():
    (ws / 'config.json').write_text(json.dumps(config, indent=2))
rest = runtime / 'bybit_rest_triangle_purchase_v0_1'
rest.mkdir(parents=True, exist_ok=True)
if not (rest / 'config.json').exists():
    (rest / 'config.json').write_text(json.dumps({'exchange': 'bybit', 'environment': 'live', 'execute': False, 'dry_run': True, 'scanner_only': True, 'rest_lineage_retry_limit': 1}))
print('Fresh Bybit public runtime created.')
