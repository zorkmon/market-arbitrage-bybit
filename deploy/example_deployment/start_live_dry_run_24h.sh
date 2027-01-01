#!/usr/bin/env bash
set -euo pipefail
systemctl start bybit-execution-agent@executor-1 bybit-execution-agent@executor-2
systemctl start bybit-scanner.service bybit-dashboard.service
echo 'Bybit scanner and two execution agents started; real orders blocked.'
