# Market Arbitrage — Bybit public validation

A Python application for observing triangular routes in Bybit public spot markets.
The scanner maintains local order books, evaluates three-leg conversions and
sends eligible candidates to two persistent validation agents. The dashboard
shows service health, gate evidence and measured opportunity timings.

**Read-only portfolio edition: genuine Bybit public data, real orders blocked.**
This edition is derived from a working installed release, with confidential
deployment material excluded. Read [release status](docs/RELEASE_STATUS.md) before
running it. No profitability, private trading or production-equivalence claim is made.

## Safety and scope

- Genuine unsigned Bybit public data; no account credentials needed for monitoring.
- Required safety flags: `execute=false`, `dry_run=true`, `scanner_only=true`.
  The native validation path rejects unsafe flags. Changing a flag does not add trading support.
- Dashboard and agent listeners bind to loopback. No remote/public hosting is configured.
- No original runtime, keys, account balances, transactions or server backups included.
- Two agents perform validation, not live purchases. Private order submission,
  fill reconciliation and exchange backout are not implemented in this baseline.
- Synthetic records are used only by labelled automated tests. They are never
  injected into the live dashboard to manufacture opportunities.
- Binance live integration and cross-exchange arbitrage are not verified features.

## Architecture

```mermaid
flowchart LR
    B[Bybit public instrument and order-book APIs] --> S[Scanner and local books]
    S --> G1[Gate 1 indicative evaluation]
    G1 --> G2[Gate 2 depth validation]
    G2 --> T[Loopback WebSocket transport]
    T --> A1[Validation agent 1]
    T --> A2[Validation agent 2]
    B --> R[Shared instrument rules cache]
    R --> A1
    R --> A2
    A1 --> G3[On-demand public REST validation]
    A2 --> G3
    G3 --> E[Local audit and timing evidence]
    S --> E
    E --> D[Read-only dashboard and performance page]
```

Source layout:

```text
src/bybit_ws_sanity_v0_2/       scanner, books, maths, request monitor, transport
src/bybit_execution_agent_v0_2/ two validation services and rules cache
src/arbitrage_dashboard_v0_1/   full dashboard, authentication and audit joins
deploy/                       existing readiness/ownership-aware operator controls
deploy/example_deployment/    generic examples, not a deployment destination
tests/                        preserved regressions and explicitly synthetic fixtures
docs/                         limitations, roadmap and acceptance status
```

## Operating history and observed scale

This application was operated on a private Singapore server for several weeks
(owner-reported). Saved release archives span 29 September–28 October 2026.
Those archive dates are not a measurement of uninterrupted uptime. The last
installed release identity used for the baseline is 28 October 2026.

The genuine local baseline observed **444 eligible spot markets,
151 subscribed pairs and 166 directed triangles**.
Listings change; an earlier saved deployment snapshot had 476 eligible markets,
190 subscribed pairs and 204 directed triangles. Neither count is a fixed limit.

Over a sampled 1155.0-second log interval, the unchanged local baseline
completed **750,652 additional triangle evaluations**, averaging **649.9/second**.
At that sampled rate, equivalents are approximately **2.34 million/hour**,
**56.2 million/day** and **393.1 million/week**.
The hourly equivalent and daily/weekly figures are extrapolations, not measured
full-period totals, production throughput guarantees or completed trades.

Route classes at observation: 140 stablecoin-classified,
26 default crypto and 0 commodity-classified.
Commodity-backed assets have configuration support, but no commodity-classified
triangle was observed in this sample. No qualified profitable opportunity or real
order is claimed. Machine hardware was not benchmarked. See [aggregate evidence](docs/OBSERVATIONS.json).

## Related projects

- **Binance:** implementation completed, as confirmed by the project owner.
  It is a separate project; this repository does not verify its current operation.
- **Bybit:** operational public-data scanner/validation application represented here.
- **Crypto.com:** implementation in progress, as confirmed by the project owner.

These project statuses do not imply cross-exchange arbitrage support in this code.

## Genuine screenshots

Captured from the unchanged local baseline using genuine public data. Empty
performance rows reflect no qualified opportunities at capture, not missing
fabricated records. No private account balances or actual trades are shown.

![Genuine baseline dashboard](docs/assets/dashboard-baseline.png)
![Genuine baseline performance page](docs/assets/performance-baseline.png)

### Route evaluation and diagnostic logs

Additional genuine screenshots supplied by the project owner show the live
route table and the scanner's diagnostic view. Negative percentages are projected
route calculations, not executed trading losses. `TP NOT MET` records a rejected
profit threshold; REST stages that were not called are shown explicitly.

![Live Bybit route evaluations and selected evaluation detail](docs/assets/route-evaluations.png)

The technical-log view exposes feed-message counts, cumulative evaluations and
below-target decisions for diagnosis. It is a point-in-time observation, not a
claim that every order book was available or that an order was executed.

![Scanner diagnostic logs and evaluation counters](docs/assets/scanner-technical-logs.png)

## Installation and configuration

Python 3.11+ is required. The original application uses `websockets` and `nicegui`;
no new runtime framework has been added. A clean installation is still an
acceptance item: the verified baseline used an existing environment.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-lock.txt
.\.venv\Scripts\python.exe setup_bybit.py
.\start_prod_windows.ps1
# Stop this local copy:
.\stop_prod_windows.ps1
```

The existing scanner configuration template is
`src/bybit_ws_sanity_v0_2/config.example.json`. It documents the calculation and
transport settings, public-data safety flags, timeouts and request budgets.
Public endpoints are `https://api.bybit.com` and
`wss://stream.bybit.com/v5/public/spot`; these are exchange data services, not
the application's former production infrastructure.

`.env.example` lists optional dashboard environment variables. It is a template,
**not an automatically loaded file**. Do not put credentials in JSON or source.
The existing setup script creates fresh public runtime JSON and does not replace
an existing configuration. Existing native safety validation and readiness checks
remain. The local prod wrapper uses live PUBLIC data, never live orders. Dashboard:
http://127.0.0.1:8091/ and /performance; agent ports: 8865/8866. Stop other local
copies first; the operator refuses port collisions. This candidate has not been
clean-installed or started independently; the unchanged baseline was verified.

Existing Windows start/stop wrappers and readiness-gated operator controls are
retained for verification. The original dev profile selects Bybit demo REST;
the read-only local prod profile selects live PUBLIC data. Neither enables orders.
Linux service examples are generic and unverified in this edition; do not install
them on an existing server or assume they are production instructions.

## Tests and evidence

The application includes quantity/fee/depth, public adapter, transport,
idempotency, cache, audit/UI and operator regression tests. Tests containing fake
keys use clearly synthetic test literals. The captured operational rejected-leg
fixture has been replaced by a minimal synthetic fixture preserving that assertion.

Current measured results, exclusions and verification status belong in
[release status](docs/RELEASE_STATUS.md). Do not substitute earlier release counts
for tests run on this candidate. No benchmark or successful trade is claimed.

## Roadmap

Existing capabilities include book maintenance/reconnection, request budgets,
shared-cache refresh, audit evidence, timing views and owned process control.
Improvements should extend those features rather than claim they are absent.

Outstanding portfolio work:

- Further centralise configuration and safe errors as a separately approved improvement.
- Complete clean-install/candidate verification when separately requested; no additional tests in this documentation-only pass.
- Review historical calculation findings and add any approved fixes as isolated changes.
- Extend dependency vulnerability/provenance review and security automation.
- Confirm ownership, dependency licences and the intended distribution licence.

Potential future enhancements, not implemented claims:

- Additional exchange adapters, verified independently before advertising support.
- Historical market replay and strategy backtesting.
- Reproducible CPU/memory/latency profiling and performance baselines.
- Structured metrics export and alerting beyond existing health/audit widgets.
- Docker packaging and automated CI/security pipelines.
- Extended reconnect, cache and storage fault-injection coverage.
- Historical analytics and additional visualisations.

## Licensing and security

No open-source licence has been selected. Owner/IP and third-party attribution
review is required before distribution. Retained shared/frozen reference code
also requires provenance review. See [security policy](SECURITY.md).

Publication was authorised by the project owner. Operational credentials and
private deployment material are excluded. This does not grant rights in third-party
dependencies or certify the application for real-money trading.
