# Evidence and scope

This portfolio edition preserves a privately operated public-market scanner and
validation dashboard. It is not a live-trading product. The project owner reports
several weeks of private server operation; archived releases span September–October
2026. That history is not an independently measured uptime percentage.

## Verified baseline

An unchanged installed-source copy was started locally with genuine Bybit public
data. Both validation agents were READY, scanner coverage reached 166/166 routes,
and dashboard/performance pages returned HTTP 200. Genuine screenshots and aggregate
observations are included. No real orders or qualified profitable opportunities
were observed. Daily/weekly figures are projections from the recorded interval.

## Publication changes

Private deployment identifiers replaced with generic examples; no historical
runtime, credentials, logs or original Git history copied. One captured regression
fixture was replaced with a minimal synthetic structural equivalent. The implicit
system production environment-file fallback was removed; use project-local
configuration or an explicit environment-file path. Trading calculations and
agent protocol were not redesigned for this publication.

## Test disclosure

The owner requested no additional application testing for the publication pass.
Checks completed beforehand: the adapted reporting group passed 5/5 and agents
passed 13/13. Application discovery ran 285 methods with one missing-generated-
runtime-config error and one skipped demo test. Scanner discovery ran 224 methods
with three missing runtime/launcher packaging errors; the referenced generic
launcher has since been retained, without a test rerun. No clean all-pass result
is claimed. Run the existing setup script before configuration-dependent tests.

This publication candidate was not independently clean-installed or started;
the unchanged operational baseline was. Original production and private source
remain unchanged. No full-day/week throughput benchmark is claimed.

## Known limitations and roadmap

- Private order execution, actual fill reconciliation and backout are unavailable
  in this installed baseline; two agents validate rather than buy.
- Historical calculation findings are not silently fixed by sanitisation.
- A new clean-install and configuration failure-path review remains outstanding.
- Further configuration centralisation, redaction hardening and replay/backtesting
  are future work, not represented as already completed.
- Binance is a separate owner-reported completed project; its current operation
  is not verified here. Crypto.com is owner-reported work in progress.
- Dependency licence metadata is inventoried; full vulnerability/legal review
  is not claimed. No permissive open-source licence is automatically granted.

See SECURITY_REVIEW.md for the exact publication scan scope and its limits.
