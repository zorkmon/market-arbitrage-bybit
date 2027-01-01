import os

import secrets

import math

from datetime import datetime, timezone

from pathlib import Path



from nicegui import app, ui



from dashboard_data import collect, market_data_divergence_rows, time_status, read_json

from dashboard_auth import verify_password

from validation_audit import gate2_refresh_evidence, gate2_inconclusive_evidence





def measured_durations(values):

    """Missing display values are not measured durations."""

    result = {}

    for name, value in values.items():

        try:

            duration = float(value)

        except (TypeError, ValueError):

            continue

        if math.isfinite(duration) and duration >= 0:

            result[name] = duration

    return result





ROOT = Path(os.environ.get("ARBITRAGE_APP_ROOT", Path(__file__).resolve().parents[1]))

USERNAME = os.environ.get("ARBITRAGE_DASHBOARD_USERNAME", "")

PASSWORD = os.environ.get("ARBITRAGE_DASHBOARD_PASSWORD", "")

PASSWORD_HASH = os.environ.get("ARBITRAGE_DASHBOARD_PASSWORD_HASH", "")

ROOT_PATH = os.environ.get("ARBITRAGE_DASHBOARD_ROOT_PATH", "").rstrip("/")

LOCAL_TIMEZONE = os.environ.get("ARBITRAGE_LOCAL_TIMEZONE", "Australia/Perth")

APP_STARTED_UTC = datetime.now(timezone.utc)

PERFORMANCE_LIMITS_MS = {

    "queue": 1000,

    "bridge_preparation": 100,

    "process_startup": 500,

    "executor_setup": 250,

    "rest_depth": 2000,

    "rules_cache": 50,

    "local_calculation": 50,

    "scanner_to_gate": 3000,

    "order_round_trip": 1000,

}





def market_price_unit(asset_in: str, asset_out: str, side: str) -> str:

    """Return the quote/base meaning of a route price without parsing symbols."""

    asset_in = str(asset_in or "").strip()

    asset_out = str(asset_out or "").strip()

    side = str(side or "").upper()

    if not asset_in or not asset_out:

        return ""

    if side == "BUY":

        return f"{asset_in} per {asset_out}"

    if side == "SELL":

        return f"{asset_out} per {asset_in}"

    return f"{asset_out} per {asset_in}"





def comparison_market_price_unit(final_leg, ws_leg, rest_leg):

    """Incomplete WS evidence must not reverse a native REST BUY price unit."""

    legs = (final_leg, ws_leg, rest_leg)

    asset_in = next((leg.get('asset_in') for leg in legs if leg.get('asset_in')), '')

    asset_out = next((leg.get('asset_out') for leg in legs if leg.get('asset_out')), '')

    side = next((str(leg.get('side')).upper() for leg in legs

                 if str(leg.get('side')).upper() in ('BUY', 'SELL')), '')

    return market_price_unit(asset_in, asset_out, side) if str(side).upper() in ('BUY', 'SELL') else ''





def format_market_value(value, unit: str = "", places: int = 8) -> str:

    """Render an audit number with its asset or price unit."""

    if value is None:

        return "N/A"

    try:

        rendered = f"{float(value):.{places}f}"

    except (TypeError, ValueError):

        return "N/A"

    return f"{rendered} {unit}".strip()





def format_profit_percent(value) -> str:

    """Incomplete gate calculations have no projected percentage."""

    try:

        numeric = float(value)

    except (TypeError, ValueError):

        return "N/A"

    return f"{numeric:+.6f}%" if math.isfinite(numeric) else "N/A"





def rest_leg_display_flows(legs: list[dict], starting_amount) -> list[dict]:

    """Show rejected-leg evidence without propagating it to skipped legs."""

    rows = []

    next_input = starting_amount

    for leg in legs:

        status = str(leg.get("result") or "").upper()

        skipped = status.startswith("NOT_EVALUATED")

        explicit_input = (leg.get("input") or {}).get(

            "quantity", leg.get("input_qty")

        )

        input_qty = (

            None if skipped

            else explicit_input if explicit_input is not None

            else next_input

        )

        output_qty = (

            None if skipped

            else leg.get("output_after_fee", (leg.get("net_output") or {}).get("quantity"))

        )

        required = leg.get("required_input_qty")

        if skipped:

            required = None

        elif required is None:

            required = input_qty

        rows.append({"input": input_qty, "output": output_qty, "required": required})

        next_input = output_qty if status in ("", "PASS") else None

    return rows





def nonnegative_timing_values(values: dict) -> dict[str, float]:

    """Return measured numeric timings and ignore explicit N/A sentinels."""

    measured: dict[str, float] = {}

    for name, value in values.items():

        if value is None:

            continue

        try:

            numeric = float(value)

        except (TypeError, ValueError):

            continue

        if numeric >= 0:

            measured[name] = numeric

    return measured





def calculation_integrity_errors(item: dict, starting_amount) -> list[str]:

    """Reject mixed-snapshot financial rows instead of displaying contradictions."""

    final_amount = item.get("final_amount")

    net_profit = item.get("net_profit")

    profit_percent = item.get("profit_percent")

    values = (final_amount, net_profit, profit_percent)

    if all(value is None for value in values):

        return []

    if starting_amount in (None, 0) or any(value is None for value in values):

        return ["PARTIAL_FINANCIAL_RESULT"]

    expected_net = float(final_amount) - float(starting_amount)

    expected_percent = expected_net / float(starting_amount) * 100.0

    errors = []

    if abs(float(net_profit) - expected_net) > 1e-8:

        errors.append("NET_PROFIT_MISMATCH")

    if abs(float(profit_percent) - expected_percent) > 1e-8:

        errors.append("PROFIT_PERCENT_MISMATCH")

    return errors





def utc_from_milliseconds(milliseconds) -> str:

    if milliseconds is None:

        return "N/A"

    return datetime.fromtimestamp(

        float(milliseconds) / 1000.0, timezone.utc

    ).isoformat(timespec="milliseconds").replace("+00:00", "Z")





def format_order_book_health(data: dict) -> str:

    """Compact current-state view; never performs market-data calls."""

    health = (data.get("scanner_state", {}) or {}).get("order_book_health", {}) or {}

    gate3 = data.get("gate3_order_book_health", {}) or {}

    ticker = health.get("book_ticker", {}) or {}

    depth = health.get("depth20", {}) or {}

    management = health.get("management", {}) or {}



    def number(value, decimals=1, suffix=""):

        if value is None:

            return "N/A"

        return f"{float(value):.{decimals}f}{suffix}"



    def affected(value, row: dict) -> str:

        expected = row.get("expected_books")

        if value is None or expected in (None, 0):

            return "N/A"

        percent = float(value) / float(expected) * 100.0

        return f"{value}/{expected} = {percent:.2f}%"



    def source_block(label: str, row: dict, include_recovery: bool = False) -> str:

        gate_threshold = row.get("stale_age_threshold_ms", "N/A")

        maintenance_threshold = management.get("bulk_stale_age_threshold_ms", "N/A")

        lines = [

            f"{label:<12} {row.get('connection_state') or 'N/A':<12} "

            f"{row.get('healthy_books', 'N/A')}/{row.get('expected_books', 'N/A')} healthy",

            f"  Initialized            {number(row.get('initialized_percent'),1,'%')} · max age {number(row.get('max_current_age_ms'),0,' ms')}\n"

            f"  Gate stale             {affected(row.get('stale_books'), row)} "

            f"(>{gate_threshold} ms)",

            f"  Maintenance affected   {affected(row.get('management_stale_books'), row)} "

            f"(>{maintenance_threshold} ms)",

        ]

        if include_recovery:

            lines.append(

                f"  Recovery               {management.get('depth20_recovery_mode') or 'NONE'} "

                f"{management.get('depth20_recovery_state') or 'IDLE'} · "

                f"pending {management.get('depth20_recovery_pending', 0)} · "

                f"last {management.get('last_depth20_recovery_result') or 'N/A'}"

            )

            lines.append(

                f"  Selection affected     {number(management.get('depth20_maintenance_affected_percent'),2,'%')}\n"

                f"  Recovery cause         {management.get('depth20_recovery_cause') or 'N/A'} · "

                f"backoff {management.get('depth20_recovery_backoff_symbols', 0)}; bulk retry {management.get('depth20_bulk_retry_attempts',0)} in {number(management.get('depth20_bulk_retry_seconds'),0,' s')}"

            )

            lines.append(

                f"  Control ACKs           pending "

                f"{management.get('depth20_control_ack_pending', 0)} · failed "

                f"{management.get('depth20_control_ack_failed', 0)}"

            )

        return "\n".join(lines)



    duration = management.get("last_bulk_refresh_duration_ms")

    duration_text = "N/A" if duration is None else f"{float(duration) / 1000.0:.2f} s"

    last_refresh = management.get("last_bulk_refresh_at_utc") or "N/A"

    refresh_result = management.get("last_bulk_refresh_result") or "N/A"

    refresh_source = management.get("source") or "N/A"

    gate3_time = utc_from_milliseconds(gate3.get("last_gate3_at_ms"))

    return (

        "WebSocket\n"

        f"{source_block('Top of book', ticker)}\n\n"

        f"{source_block('depth1000', depth, include_recovery=True)}\n\n"

        f"Last recovery            {management.get('last_depth20_recovery_at_utc') or 'N/A'} · {number(management.get('last_depth20_recovery_duration_ms'),0,' ms')}\n"

        f"Generation               {management.get('connection_generation', 'N/A')}\n"

        f"Disconnects unexpected {management.get('unexpected_disconnect_count',0)}; controlled {management.get('controlled_reconnect_count',0)}\n"

        f"Last disconnect {management.get('last_disconnect_at_utc') or 'N/A'}; {management.get('last_disconnect_reason') or 'N/A'}; lifetime {number(management.get('last_connection_lifetime_ms'),0,' ms')}\n"

        f"Bulk refresh trigger     {number(management.get('bulk_refresh_trigger_percent'), 1, '%')}\n"

        f"Last bulk refresh        {last_refresh} · {duration_text} · {refresh_result} · {refresh_source}\n"

        f"Hourly preventive        every {number(management.get('preventive_interval_seconds'), 0, ' s')} · "

        f"trigger ≥ {number(management.get('preventive_trigger_percent'), 1, '%')}\n"

        f"Last hourly check        {management.get('last_preventive_check_at_utc') or 'N/A'} · "

        f"bookTicker {number(management.get('last_preventive_book_ticker_stale_percent'), 2, '%')} · "

        f"depth1000 {number(management.get('last_preventive_depth20_stale_percent'), 2, '%')} · "

        f"{management.get('last_preventive_actions') or 'N/A'}\n"

        "Gate stale age decides whether data may be used; 40% immediate recovery and 10% hourly prevention are separate maintenance triggers.\n\n"

        f"Audit writer {(data.get('scanner_state',{}).get('audit_writer') or {}).get('state','N/A')}; queue {(data.get('scanner_state',{}).get('audit_writer') or {}).get('queued','N/A')}; overflow {(data.get('scanner_state',{}).get('audit_writer') or {}).get('overflows','N/A')}; write failures {(data.get('scanner_state',{}).get('audit_writer') or {}).get('write_failures','N/A')}\n\n"

        "REST Gate 3\n"

        f"Mode            {gate3.get('mode') or 'ON DEMAND'}\n"

        f"State           {gate3.get('state') or 'IDLE'}\n"

        f"Last Gate 3     {gate3_time}\n"

        f"Triangle        {gate3.get('last_gate3_triangle') or 'N/A'}\n"

        f"Depth           {gate3.get('last_depth') if gate3.get('last_depth') is not None else 'N/A'}\n"

        f"Freshness       {gate3.get('freshness') or 'N/A'}\n"

        f"RTT             {number(gate3.get('last_rest_rtt_ms'), 0, ' ms')}\n"

        f"Result          {gate3.get('last_result') or 'N/A'}"

    )





def format_order_book_configuration(data: dict) -> str:

    config = data.get("ws_config", {}) or {}

    rest_config = data.get("rest_config", {}) or {}

    health = (data.get("scanner_state", {}) or {}).get("order_book_health", {}) or {}

    ticker = health.get("book_ticker", {}) or {}

    depth = health.get("depth20", {}) or {}

    stages = rest_config.get("rest_fallback_depth_stages") or config.get(

        "rest_depth_fallback_stages", []

    )

    stages_text = " → ".join(str(value) for value in stages) or "N/A"

    trigger = config.get("stale_book_ratio_for_refresh")

    trigger_text = "N/A" if trigger is None else f"{float(trigger) * 100:.1f}%"

    enabled = bool(config.get("advanced_rest_depth_fallback_enabled", False))

    preventive_interval = float(config.get(

        "websocket_preventive_maintenance_interval_seconds", 3600

    ))

    preventive_ratio = float(config.get(

        "websocket_preventive_stale_ratio_for_full_recovery", 0.10

    ))

    gate1_max_age = config.get(

        "gate1_max_book_age_ms", config.get("handoff_max_book_age_ms")

    )

    gate1_max_skew = config.get(

        "gate1_max_book_skew_ms", config.get("handoff_max_book_skew_ms")

    )

    return (

        "ORDER BOOK / GATE CONFIGURATION\n\n"

        f"Gate 1 source            {ticker.get('source') or 'Bybit orderbook.1 top of book WS'}\n"

        f"Gate 1 max age           {gate1_max_age if gate1_max_age is not None else 'N/A'} ms\n"

        f"Gate 1 max skew          {gate1_max_skew if gate1_max_skew is not None else 'N/A'} ms\n"

        "Gate 1 stale handling    indicative calculation; Gate 2 or Gate 3 verifies fresh data\n\n"

        f"Gate 2 source            {depth.get('source') or 'Bybit depth1000@200ms WS'}\n"

        f"Gate 2 max age           {config.get('gate2_depth_max_age_ms', 'N/A')} ms\n"

        f"Gate 2 max skew          {config.get('gate2_depth_max_skew_ms', 500)} ms\n"

        f"Gate 2 levels            {config.get('websocket_depth_levels', 'N/A')}\n"

        "Gate 2 stale handling    immediate Gate 3 REST fallback\n\n"

        f"WS maintenance age       {float(config.get('max_data_age_seconds', 0)) * 1000:.0f} ms\n"

        f"depth1000 individual       stale/missing books at or below {trigger_text}\n"

        "depth1000 control batch   max 10 topics/message (Bybit protocol)\n"

        "depth1000 recovery        affected symbols only; global rules above threshold\n"

        f"depth1000 update proof     ACK + new update within "

        f"{config.get('depth20_recovery_update_timeout_seconds', 'N/A')} s\n"

        f"depth1000 retry backoff    {config.get('depth20_recovery_retry_initial_seconds', 'N/A')} → "

        f"{config.get('depth20_recovery_retry_max_seconds', 'N/A')} s\n"

        f"WS bulk stale trigger    above {trigger_text}\n\n"

        f"Hourly preventive        every {preventive_interval:.0f} s\n"

        f"Hourly full recovery     stale/missing ≥ {preventive_ratio * 100.0:.1f}% per source\n\n"

        f"Gate 3 enabled           {str(enabled).lower()}\n"

        f"Gate 3 REST depths       {stages_text}\n"

        f"Gate 3 retries           {rest_config.get('rest_lineage_retry_limit', 'N/A')}\n"

        "Gate 3 freshness rule    compare REST >= Gate 2 when Gate 2 lineage exists; "

        "otherwise fresh REST is authoritative"

    )





def market_data_lineage_rows(record: dict) -> list[dict]:

    """Expose the exact market-data snapshots consumed by Gates 1, 2 and 3."""

    timeline = record.get("timeline", {}) or {}

    rows = []

    gate_labels = {

        "WS_BOOK_TICKER": "Gate 1 — book ticker",

        "WS_DEPTH20": "Gate 2 — WS depth 1000",

    }

    evaluation_times = {

        "WS_BOOK_TICKER": timeline.get("book_ticker_completed_at_utc"),

        "WS_DEPTH20": timeline.get("ws_depth_completed_at_utc"),

    }

    for snapshot in sorted(

        record.get("source_snapshots", []) or [],

        key=lambda row: (str(row.get("source")), int(row.get("leg") or 0)),

    ):

        source = str(snapshot.get("source") or "")

        if source not in gate_labels:

            continue

        rows.append({

            "gate": gate_labels[source],

            "leg": snapshot.get("leg") or "N/A",

            "symbol": snapshot.get("symbol") or "N/A",

            "source": "WS_DEPTH1000" if source == "WS_DEPTH20" else source,

            "exchange_event": snapshot.get("exchange_event_at_utc") or "N/A — not supplied",

            "request": "N/A — streaming",

            "received": snapshot.get("local_received_at_utc") or "N/A",

            "evaluated": evaluation_times[source] or "N/A",

            "update_id": snapshot.get("source_update_id") if snapshot.get("source_update_id") is not None else "N/A",

            "gate2_update_id": snapshot.get("source_update_id") if source == "WS_DEPTH20" and not gate2_inconclusive_evidence(record)[0] else "N/A",

            "age_ms": snapshot.get("book_age_ms_at_candidate") if snapshot.get("book_age_ms_at_candidate") is not None else "N/A",

            "lineage": ("FROZEN FOR GATE 3" if not gate2_inconclusive_evidence(record)[0] else "INFORMATIONAL — NO REST DEPENDENCY") if source == "WS_DEPTH20" else "INFORMATIONAL",

        })



    gate = record.get("rest_execution_gate", {}) or {}

    latest_lineage = {}

    for attempt in gate.get("progressive_attempts", []) or []:

        depth = attempt.get("depth")

        for item in attempt.get("lineage", []) or []:

            latest_lineage[item.get("symbol")] = (depth, item)

    ages = gate.get("book_ages_ms", []) or []

    for snapshot in sorted(gate.get("book_snapshots", []) or [], key=lambda row: row.get("leg", 0)):

        leg = int(snapshot.get("leg") or 0)

        symbol = snapshot.get("symbol")

        depth, lineage = latest_lineage.get(symbol, (gate.get("depth"), {}))

        rows.append({

            "gate": "Gate 3 — execution-agent REST",

            "leg": leg or "N/A",

            "symbol": symbol or "N/A",

            "source": snapshot.get("source") or f"REST_DEPTH{depth or '?'}",

            "exchange_event": utc_from_milliseconds(snapshot.get("exchange_event_at_ms")),

            "request": utc_from_milliseconds(snapshot.get("request_started_at_ms")),

            "received": snapshot.get("received_at_utc") or utc_from_milliseconds(snapshot.get("received_at_ms")),

            "evaluated": utc_from_milliseconds(gate.get("decision_at_ms")),

            "update_id": snapshot.get("last_update_id", snapshot.get("source_update_id")) or "N/A",

            "gate2_update_id": lineage.get("gate2_update_id", "N/A"),

            "age_ms": ages[leg - 1] if leg and leg <= len(ages) else "N/A",

            "lineage": lineage.get("result") or "N/A",

        })

    return rows





def gate2_gate3_comparison_rows(record: dict) -> list[dict]:

    """Pair frozen Gate-2 WS books with Gate-3 REST books per route leg."""

    gate2 = {

        row.get("symbol"): row for row in record.get("source_snapshots", []) or []

        if row.get("source") == "WS_DEPTH20"

    }

    gate = record.get("rest_execution_gate", {}) or {}

    lineage_by_symbol = {}

    for attempt in gate.get("progressive_attempts", []) or []:

        for item in attempt.get("lineage", []) or []:

            lineage_by_symbol[item.get("symbol")] = item



    def iso_delta_ms(start, end):

        try:

            start_dt = datetime.fromisoformat(str(start).replace("Z", "+00:00"))

            end_dt = datetime.fromisoformat(str(end).replace("Z", "+00:00"))

            return round((end_dt - start_dt).total_seconds() * 1000.0, 1)

        except (TypeError, ValueError):

            return "N/A"



    rows = []

    for rest in sorted(gate.get("book_snapshots", []) or [], key=lambda row: row.get("leg", 0)):

        symbol = rest.get("symbol")

        ws = gate2.get(symbol, {})

        lineage = lineage_by_symbol.get(symbol, {})

        ws_id = ws.get("source_update_id")

        rest_id = rest.get("last_update_id", rest.get("source_update_id"))

        id_delta = (

            int(rest_id) - int(ws_id)

            if rest_id is not None and ws_id is not None else "N/A"

        )

        rest_received = rest.get("received_at_utc") or utc_from_milliseconds(rest.get("received_at_ms"))

        raw_lineage = lineage.get("result") or "N/A"

        lineage_display = (

            "LINEAGE PASS" if raw_lineage == "PASS" else

            "LINEAGE N/A — REST AUTHORITATIVE"

            if raw_lineage == "GATE2_NOT_AVAILABLE_REST_AUTHORITATIVE" else

            f"LINEAGE FAIL — {raw_lineage}"

            if raw_lineage != "N/A" else "LINEAGE N/A"

        )

        rows.append({

            "leg": rest.get("leg") or "N/A",

            "symbol": symbol or "N/A",

            "gate2_received": ws.get("local_received_at_utc") or "N/A",

            "gate2_id": ws_id if ws_id is not None else "N/A",

            "gate2_age_ms": ws.get("book_age_ms_at_candidate") if ws.get("book_age_ms_at_candidate") is not None else "N/A",

            "gate3_requested": utc_from_milliseconds(rest.get("request_started_at_ms")),

            "gate3_received": rest_received,

            "gate3_id": rest_id if rest_id is not None else "N/A",

            "snapshot_delta_ms": iso_delta_ms(ws.get("local_received_at_utc"), rest_received),

            "update_id_delta": id_delta,

            "lineage": lineage_display,

        })

    return rows





def performance_rows(data: dict) -> list[dict]:

    """Flatten opportunity audit records into a newest-first timing log."""

    records = data.get("successful_trades", []) + data.get("unsuccessful_or_incomplete", [])

    rows = []

    for record in records:

        timing = record.get("pipeline_timing", {})

        decision = str(record.get("executive_summary", {}).get("decision", "")).upper()

        qualified = decision in {

            "PASS", "EXECUTOR_REST_PENDING", "EXECUTOR_FAST_PATH_PENDING",

        }

        # Preserve compatibility with older joined records that predate the

        # executive-summary decision field, but never add scanner-only rejects.

        if not qualified and not timing:

            continue

        gate = record.get("rest_execution_gate", {})

        calculations = record.get("calculations", {})

        ws_profit = calculations.get("ws_depth20_executable", {}).get("profit_percent")

        fast_path = gate.get("validation_mode") == "WS_FAST_PATH"

        purchase_profit = None if fast_path else gate.get("profit_percent")

        # -100/zero is the executor's internal incomplete-route sentinel when a

        # later leg has insufficient depth. It is not a calculated market P&L.

        purchase_profit_calculable = (

            purchase_profit is not None and float(purchase_profit) > -99.0

        )

        comparable_purchase_profit = purchase_profit if purchase_profit_calculable else None

        profit_delta = (

            float(comparable_purchase_profit) - float(ws_profit)

            if ws_profit is not None and comparable_purchase_profit is not None else None

        )

        target_profit = record.get("executive_summary", {}).get("target_profit_percent")

        if purchase_profit is not None and not purchase_profit_calculable:

            profit_impact = "REST NOT CALCULABLE"

        elif ws_profit is None or comparable_purchase_profit is None:

            profit_impact = "NO COMPARABLE REST RESULT"

        elif target_profit is not None and float(comparable_purchase_profit) >= float(target_profit):

            profit_impact = "RETAINED ABOVE TARGET"

        elif target_profit is not None and float(ws_profit) >= float(target_profit):

            profit_impact = "LOST BELOW TARGET"

        elif profit_delta < 0:

            profit_impact = "DETERIORATED"

        elif profit_delta > 0:

            profit_impact = "IMPROVED"

        else:

            profit_impact = "UNCHANGED"

        persistent = timing.get("transport") == "persistent_websocket"

        if persistent:

            scanner = (timing.get("scanner_final_decision_at_ms")

                       or timing.get("gate1_passed_at_ms"))

            bridge = timing.get("scanner_sent_at_ms")

            invoked = timing.get("executor_received_at_ms")

            started = timing.get("executor_ack_at_ms")

            rest_started = (gate.get("rest_started_at_ms") or timing.get("rest_started_at_ms")

                            or timing.get("validation_started_at_ms"))

            decision = gate.get("decision_at_ms") or timing.get("agent_final_decision_at_ms")

        else:

            scanner = timing.get("scanner_detected_at_ms")

            bridge = timing.get("bridge_claimed_at_ms")

            invoked = timing.get("bridge_executor_invoked_at_ms")

            started = timing.get("executor_started_at_ms")

            rest_started = gate.get("rest_started_at_ms")

            decision = gate.get("decision_at_ms")



        def delta(start, end):

            return None if start is None or end is None else float(end) - float(start)



        values = {

            "queue_ms": delta(scanner, bridge),

            "bridge_ms": delta(bridge, invoked),

            "startup_ms": delta(invoked, started),

            "setup_ms": delta(invoked if persistent else started, rest_started),

            "depth_ms": gate.get("rest_fetch_ms"),

            "rules_ms": gate.get("rest_rules_lookup_ms"),

            "local_ms": gate.get("rest_local_calculation_ms"),

            "total_gate_ms": delta(scanner, decision),

        }

        if fast_path:

            values["setup_ms"] = None

            values["depth_ms"] = None

            profit_impact = "WS FAST PATH — REST NOT REQUIRED"

        order_times = [

            float(event["order_round_trip_ms"])

            for event in record.get("execution_events", [])

            if event.get("order_round_trip_ms") is not None

        ]

        values["orders_ms"] = sum(order_times) if order_times else None

        checks = (

            ("queue", values["queue_ms"]),

            ("bridge_preparation", values["bridge_ms"]),

            ("process_startup", values["startup_ms"]),

            ("executor_setup", values["setup_ms"]),

            ("rest_depth", values["depth_ms"]),

            ("rules_cache", values["rules_ms"]),

            ("local_calculation", values["local_ms"]),

            ("scanner_to_gate", values["total_gate_ms"]),

        )

        slow = [

            f"{name.replace('_', ' ')} {float(value):.0f}>{limit} ms"

            for name, value in checks

            if value is not None

            and float(value) > (limit := PERFORMANCE_LIMITS_MS[name])

        ]

        if order_times and max(order_times) > PERFORMANCE_LIMITS_MS["order_round_trip"]:

            slow.append(

                f"order RTT {max(order_times):.0f}>{PERFORMANCE_LIMITS_MS['order_round_trip']} ms"

            )

        local_delay_slow = any(

            value is not None and float(value) > PERFORMANCE_LIMITS_MS[name]

            for name, value in (

                ("queue", values["queue_ms"]),

                ("bridge_preparation", values["bridge_ms"]),

                ("process_startup", values["startup_ms"]),

                ("executor_setup", values["setup_ms"]),

                ("local_calculation", values["local_ms"]),

            )

        )

        rest_network_slow = (

            values["depth_ms"] is not None

            and float(values["depth_ms"]) > PERFORMANCE_LIMITS_MS["rest_depth"]

        )

        if profit_impact == "LOST BELOW TARGET":

            if local_delay_slow:

                delay_assessment = "LOST · LOCAL QUEUE/PROCESSING SLOW"

            elif rest_network_slow:

                delay_assessment = "LOST · REST NETWORK SLOW"

            else:

                delay_assessment = "LOST · NO TIMING LIMIT BREACH"

        elif profit_impact == "RETAINED ABOVE TARGET":

            delay_assessment = "RETAINED ABOVE TARGET"

        elif profit_impact == "REST NOT CALCULABLE":

            delay_assessment = (

                "REST NOT CALCULABLE · REST NETWORK SLOW"

                if rest_network_slow else "REST NOT CALCULABLE"

            )

        else:

            delay_assessment = profit_impact

        reached_gate = bool(gate)

        validation_mode = gate.get("validation_mode")

        reached = (

            "GATE 2 WS FAST PATH" if validation_mode == "WS_FAST_PATH" else

            "EXECUTION-AGENT REST GATE" if reached_gate else

            "EXECUTION AGENT" if timing and persistent else

            "EXECUTION AGENT" if timing else

            "SCANNER → EXECUTOR HANDOFF"

        )

        terminal_reason = record.get("trade_reason", "UNKNOWN")

        rows.append({

            "opportunity_id": record.get("opportunity_id"),

            "execution_agent_id": record.get("execution_agent_id") or "N/A",

            "timestamp": record.get("timestamp", "N/A"),

            "triangle": record.get("triangle", "N/A"),

            "reached": reached,

            **{key: (round(float(value), 1) if value is not None else "N/A")

               for key, value in values.items()},

            "profit_transition": (

                f"WS {float(ws_profit):+.6f}% → REST {float(comparable_purchase_profit):+.6f}% "

                f"(Δ {float(profit_delta):+.6f} pp)"

                if profit_delta is not None else (

                    f"WS {float(ws_profit):+.6f}% → REST N/A ({gate.get('reason', 'not calculable')})"

                    if ws_profit is not None and purchase_profit is not None

                    and not purchase_profit_calculable else "N/A"

                )

            ),

            "profit_impact": profit_impact,

            "delay_assessment": delay_assessment,

            "performance": "NOT REACHED" if not timing else "SLOW" if slow else "MEASURED",

            "slow_reason": (

                f"No downstream timing: {terminal_reason}" if not timing else

                "; ".join(slow) or "Within configured audit limits"

            ),

            "outcome": record.get("final_classification") or record.get("trade_outcome") or "UNKNOWN",

            "reason": terminal_reason,

            "failure_category": record.get("handoff_failure_category") or terminal_reason,

            "_record": record,

        })

    return sorted(rows, key=lambda row: str(row.get("timestamp", "")), reverse=True)





def performance_health(data: dict) -> dict:

    """Report whether qualified opportunities are joined to executor timings."""

    combined = data.get("successful_trades", []) + data.get("unsuccessful_or_incomplete", [])

    records = {}

    for record in combined:

        opportunity_id = record.get("opportunity_id")

        if opportunity_id:

            records[opportunity_id] = record

    qualified = {

        opportunity_id: record for opportunity_id, record in records.items()

        if str(record.get("executive_summary", {}).get("decision", "")).upper()

        in {"PASS", "EXECUTOR_REST_PENDING", "EXECUTOR_FAST_PATH_PENDING"}

    }

    timed_ids = {

        opportunity_id for opportunity_id, record in qualified.items()

        if record.get("pipeline_timing")

    }

    terminal_before_executor_ids = {

        opportunity_id for opportunity_id, record in qualified.items()

        if str(record.get("handoff_status") or "").upper() == "SKIPPED"

        or str(record.get("trade_stage") or "").upper() == "HANDOFF"

    }

    missing_ids = sorted(set(qualified) - timed_ids - terminal_before_executor_ids)

    rejected = sum(

        1 for record in records.values()

        if str(record.get("executive_summary", {}).get("decision", "")).upper()

        in {"REJECT", "DROP_SOURCE_UNHEALTHY"}

    )

    if not qualified:

        status = "OK"

        reason = "No scanner-qualified opportunities; zero performance rows is expected."

    elif not missing_ids:

        status = "OK"

        reason = "Every scanner-qualified opportunity has downstream timing evidence."

    elif not timed_ids:

        status = "FAIL"

        reason = "Qualified opportunities exist but none has downstream timing evidence."

    else:

        status = "WARNING"

        reason = "Some qualified opportunities are missing downstream timing evidence."

    return {

        "status": status,

        "reason": reason,

        "audited": len(records),

        "scanner_rejected": rejected,

        "qualified": len(qualified),

        "timed": len(timed_ids),

        "terminal_before_executor": len(terminal_before_executor_ids),

        "missing": len(missing_ids),

        "missing_ids": missing_ids,

    }





def runtime_mode_labels(environment: str, dry_run: bool, execute: bool) -> tuple[str, str]:

    environment = str(environment or "unknown").lower()

    if environment == "demo":

        connection = "CONNECTION: BYBIT DEMO — PUBLIC MAINNET WS / DEMO REST"

        order_mode = "ORDER MODE: BLOCKED — DEMO VALIDATION ONLY"

    elif environment == "testnet":

        connection = "CONNECTION: BYBIT TESTNET — TEST FUNDS ONLY"

        order_mode = ("ORDER MODE: ENABLED ON TESTNET"

                      if execute and not dry_run else "ORDER MODE: TESTNET ORDERS BLOCKED")

    elif environment == "live":

        connection = "CONNECTION: BYBIT SPOT PRODUCTION — REAL MARKET"

        order_mode = ("ORDER MODE: REAL ORDERS ENABLED"

                      if execute and not dry_run else "ORDER MODE: REAL ORDERS BLOCKED")

    else:

        connection = f"CONNECTION: UNKNOWN ({environment.upper()})"

        order_mode = "ORDER MODE: BLOCKED — CONFIGURATION UNKNOWN"

    return connection, order_mode





def extract_table_row(event_args):

    """Return the row payload from NiceGUI/Quasar rowClick arguments."""

    if isinstance(event_args, dict):

        row = event_args.get("row", event_args)

        return row if isinstance(row, dict) else {}

    if isinstance(event_args, (list, tuple)):

        return next(

            (item for item in event_args

             if isinstance(item, dict) and item.get("opportunity_id")),

            {},

        )

    return {}





def authenticated() -> bool:

    local_preview = os.environ.get("BYBIT_LOCAL_READONLY") == "1" and os.environ.get("BYBIT_PRODUCTION") != "1"

    return local_preview or bool(app.storage.user.get("authenticated"))





def login_form():

    with ui.card().classes("absolute-center w-96 p-8 shadow-2xl"):

        ui.label("Arbitrage Monitor").classes("text-2xl font-bold")

        ui.label("Read-only service and opportunity dashboard").classes("text-grey-7")

        username = ui.input("Username").classes("w-full")

        password = ui.input("Password", password=True, password_toggle_button=True).classes("w-full")

        error = ui.label().classes("text-negative")

        def submit():

            valid_password = (verify_password(password.value or '', PASSWORD_HASH) if PASSWORD_HASH

                              else bool(PASSWORD) and secrets.compare_digest(password.value or '', PASSWORD))

            if (USERNAME and secrets.compare_digest(username.value or "", USERNAME) and valid_password):

                app.storage.user["authenticated"] = True

                ui.navigate.to("/")

            else:

                error.text = "Invalid username or password"

        ui.button("Sign in", on_click=submit).classes("w-full")





@ui.page("/login")

def login_page():

    if authenticated():

        ui.navigate.to("/")

        return

    login_form()





@ui.page("/performance")

def opportunity_performance_page():

    if not authenticated():

        login_form()

        return

    ui.colors(primary="#2563eb", secondary="#0f172a", positive="#16a34a", negative="#dc2626")

    with ui.header().classes("items-center justify-between"):

        ui.label("Opportunity Performance Log").classes("text-xl font-semibold")

        with ui.row().classes("items-center"):

            ui.button("Dashboard", on_click=lambda: ui.navigate.to("/")).props("flat color=white")

            ui.button("Sign out", on_click=lambda: (app.storage.user.clear(), ui.navigate.to("/login"))).props("flat color=white")

    ui.label(

        "Newest first · execution-agent opportunities only · one row per opportunity ID · "

        "SLOW means at least one measured stage exceeded its displayed audit limit."

    ).classes("text-sm text-grey-7 mt-4")

    ui.label(

        "Limits: scanner send 1000 ms · WebSocket delivery 100 ms · ACK 500 ms · agent pre-REST 250 ms · "

        "REST depth 2000 ms · rules cache 50 ms · local calculation 50 ms · scanner-to-gate 3000 ms · order RTT 1000 ms."

    ).classes("text-xs text-grey-7")

    ui.label(

        "Profit comparison shows whether the opportunity survived between snapshots. Timing identifies "

        "where elapsed time occurred; correlation alone does not prove market movement was caused by delay."

    ).classes("text-xs text-grey-7")

    deployment_label = ui.label().classes("text-sm font-bold text-orange-700 mt-3")

    with ui.row().classes("w-full gap-3"):

        agent_cards = {}

        for agent_name in ("Execution Agent executor-1", "Execution Agent executor-2"):

            with ui.card().classes("min-w-80 p-3"):

                ui.label(agent_name).classes("font-semibold")

                agent_cards[agent_name] = ui.label().classes("whitespace-pre-line")

    health_view = ui.label().classes("text-sm font-semibold whitespace-pre-line")

    search = ui.input("Filter opportunity ID or triangle").props("clearable").classes("w-full")

    columns = [

        {"name": "timestamp", "label": "UTC", "field": "timestamp", "sortable": True},

        {"name": "opportunity_id", "label": "Opportunity ID", "field": "opportunity_id", "sortable": True},

        {"name": "execution_agent_id", "label": "Execution agent", "field": "execution_agent_id", "sortable": True},

        {"name": "triangle", "label": "Triangle", "field": "triangle", "sortable": True},

        {"name": "reached", "label": "Furthest stage", "field": "reached", "sortable": True},

        {"name": "failure_category", "label": "Lifecycle / failure category", "field": "failure_category", "sortable": True},

        {"name": "queue_ms", "label": "Scanner→send ms", "field": "queue_ms", "sortable": True},

        {"name": "bridge_ms", "label": "WS delivery ms", "field": "bridge_ms", "sortable": True},

        {"name": "startup_ms", "label": "Receive→ACK ms", "field": "startup_ms", "sortable": True},

        {"name": "setup_ms", "label": "Receive→REST ms", "field": "setup_ms", "sortable": True},

        {"name": "depth_ms", "label": "REST depth ms", "field": "depth_ms", "sortable": True},

        {"name": "rules_ms", "label": "Rules cache ms", "field": "rules_ms", "sortable": True},

        {"name": "local_ms", "label": "Local calc ms", "field": "local_ms", "sortable": True},

        {"name": "total_gate_ms", "label": "Pipeline total ms", "field": "total_gate_ms", "sortable": True},

        {"name": "orders_ms", "label": "Exchange orders RTT total ms", "field": "orders_ms", "sortable": True},

        {"name": "profit_transition", "label": "WS → execution-agent REST profit", "field": "profit_transition"},

        {"name": "profit_impact", "label": "Profit impact", "field": "profit_impact", "sortable": True},

        {"name": "delay_assessment", "label": "Delay assessment", "field": "delay_assessment", "sortable": True},

        {"name": "performance", "label": "Timing", "field": "performance", "sortable": True},

        {"name": "slow_reason", "label": "Timing reason", "field": "slow_reason"},

        {"name": "outcome", "label": "Final outcome", "field": "outcome", "sortable": True},

        {"name": "reason", "label": "Outcome reason", "field": "reason"},

    ]

    table = ui.table(columns=columns, rows=[], row_key="opportunity_id",

                     pagination={"rowsPerPage": 25}).classes("w-full cursor-pointer").props(

                         "dense flat wrap-cells"

                     )

    table.bind_filter_from(search, "value")

    detail = ui.column().classes("w-full mt-3")

    selected_performance_id = None



    def status(actual, limit):

        if actual is None:

            return "N/A"

        return "SLOW" if float(actual) > float(limit) else "OK"



    def show_detail(row):

        nonlocal selected_performance_id

        detail.clear()

        if not row:

            return

        selected_performance_id = row.get("opportunity_id")

        record = row.get("_record", {})

        timing = record.get("pipeline_timing", {})

        gate = record.get("rest_execution_gate", {})

        def delta(start, end):

            return None if start is None or end is None else float(end) - float(start)



        persistent = timing.get("transport") == "persistent_websocket"

        if persistent:

            scanner = timing.get("scanner_final_decision_at_ms") or timing.get("gate1_passed_at_ms")

            bridge = timing.get("scanner_sent_at_ms")

            invoked = timing.get("executor_received_at_ms")

            started = timing.get("executor_ack_at_ms")

            rest_started = (gate.get("rest_started_at_ms") or timing.get("rest_started_at_ms")

                            or timing.get("validation_started_at_ms"))

            decision = gate.get("decision_at_ms") or timing.get("agent_final_decision_at_ms")

            agent_id = record.get("execution_agent_id") or "UNASSIGNED"

            stages = [

                ("Scanner decision → WebSocket send", delta(scanner, bridge), PERFORMANCE_LIMITS_MS["queue"]),

                (f"WebSocket send → {agent_id} receive", delta(bridge, invoked), PERFORMANCE_LIMITS_MS["bridge_preparation"]),

                (f"{agent_id} receive → ACK", delta(invoked, started), PERFORMANCE_LIMITS_MS["process_startup"]),

                (f"{agent_id} receive → REST start", None if gate.get("validation_mode") == "WS_FAST_PATH" else delta(invoked, rest_started), PERFORMANCE_LIMITS_MS["executor_setup"]),

            ]

        else:

            scanner = timing.get("scanner_detected_at_ms")

            rest_started = gate.get("rest_started_at_ms")

            decision = gate.get("decision_at_ms")

            stages = [

                ("Scanner decision → execution-agent receive", None, PERFORMANCE_LIMITS_MS["queue"]),

                ("Execution-agent receive → REST start", None, PERFORMANCE_LIMITS_MS["executor_setup"]),

            ]

        for snap in sorted(gate.get("book_snapshots", []), key=lambda item: item.get("leg", 0)):

            stages.append((

                f"REST depth Leg {snap.get('leg')} · {snap.get('symbol')}",

                snap.get("round_trip_ms"), PERFORMANCE_LIMITS_MS["rest_depth"],

            ))

        stages.append(("All REST depth requests", None if gate.get("validation_mode") == "WS_FAST_PATH" else gate.get("rest_fetch_ms"), PERFORMANCE_LIMITS_MS["rest_depth"]))

        for leg in sorted(gate.get("legs", []), key=lambda item: item.get("leg", 0)):

            stages.append((

                f"Rules cache Leg {leg.get('leg')} · {leg.get('symbol')}",

                leg.get("rules_lookup_ms"), PERFORMANCE_LIMITS_MS["rules_cache"],

            ))

        stages.extend([

            ("All rules-cache lookups", gate.get("rest_rules_lookup_ms"), PERFORMANCE_LIMITS_MS["rules_cache"]),

            ("Local calculation and gate", gate.get("rest_local_calculation_ms"), PERFORMANCE_LIMITS_MS["local_calculation"]),

            ("Total scanner decision → agent gate", delta(scanner, decision), PERFORMANCE_LIMITS_MS["scanner_to_gate"]),

        ])

        for event in record.get("execution_events", []):

            stages.append((

                f"{event.get('event')} {event.get('leg') or event.get('step')} order RTT",

                event.get("order_round_trip_ms"), PERFORMANCE_LIMITS_MS["order_round_trip"],

            ))

        detail_rows = [{

            "stage": name,

            "actual": "N/A" if actual is None else round(float(actual), 1),

            "limit": limit,

            "status": status(actual, limit),

        } for name, actual, limit in stages]

        with detail:

            ui.label(

                f"{row.get('opportunity_id')} · {row.get('triangle')} · {row.get('performance')}"

            ).classes("font-mono font-semibold")

            ui.table(columns=[

                {"name": "stage", "label": "Stage", "field": "stage"},

                {"name": "actual", "label": "Actual ms", "field": "actual"},

                {"name": "limit", "label": "Audit limit ms", "field": "limit"},

                {"name": "status", "label": "Status", "field": "status"},

            ], rows=detail_rows).classes("w-full").props("dense flat wrap-cells")



    def render_performance():

        data = collect(ROOT)

        runtime = data.get("runtime_config", {})

        deployment = ("PRODUCTION — Singapore" if os.environ.get("BYBIT_PRODUCTION") == "1" else

                      "LOCAL PROD MIRROR — read-only" if os.environ.get("BYBIT_LOCAL_PROFILE") == "prod" else "DEV — local")

        connection, order_mode = runtime_mode_labels(runtime.get('environment', 'unknown'), True, False)

        deployment_label.text = f"DEPLOYMENT: {deployment} · {connection} · {order_mode}"

        services = data.get("services", {})

        for name, label in agent_cards.items():

            state = services.get(name, {"label": "NOT CONFIGURED", "severity": "WARNING"})

            label.text = state.get("label", "NOT CONFIGURED")

            color = "text-orange-700" if state.get("severity") == "WARNING" else "text-positive" if state.get("running") else "text-negative"

            label.classes(replace=color)

        health = performance_health(data)

        missing_preview = ", ".join(health["missing_ids"][:5]) or "NONE"

        health_view.text = (

            f"Pipeline join health: {health['status']} · Audited: {health['audited']} · "

            f"Scanner rejects: {health['scanner_rejected']} · Qualified: {health['qualified']} · "

            f"Timed: {health['timed']} · Terminal before executor: "

            f"{health['terminal_before_executor']} · Missing timing: {health['missing']}\n"

            f"{health['reason']} Missing IDs (first 5): {missing_preview}"

        )

        health_color = (

            "text-negative" if health["status"] == "FAIL" else

            "text-orange-700" if health["status"] == "WARNING" else

            "text-positive"

        )

        health_view.classes(replace=f"text-sm font-semibold whitespace-pre-line {health_color}")

        rows = performance_rows(data)

        table.rows = rows

        table.update()

        current_ids = {row.get("opportunity_id") for row in rows}

        if rows and selected_performance_id not in current_ids:

            show_detail(rows[0])



    table.on("rowClick", lambda event: show_detail(extract_table_row(event.args)))

    render_performance()

    ui.timer(10.0, render_performance)





@ui.page("/")

def dashboard_page():

    if not authenticated():

        login_form()

        return

    ui.colors(primary="#2563eb", secondary="#0f172a", positive="#16a34a", negative="#dc2626")

    with ui.header().classes("items-center justify-between"):

        ui.label("Bybit Arbitrage · Read-only Monitor").classes("text-xl font-semibold")

        with ui.row().classes("items-center"):

            ui.button("Opportunity Performance", on_click=lambda: ui.navigate.to("/performance")).props("flat color=white")

            ui.button("Sign out", on_click=lambda: (app.storage.user.clear(), ui.navigate.to("/login"))).props("flat color=white")

    environment_banner = ui.label().classes("text-sm font-bold text-orange-700 mt-4")

    if os.environ.get('BYBIT_SHOW_DEV_TESTS') == '1' and os.environ.get('BYBIT_PRODUCTION') != '1':

        ui.label("Public scanner · Orders disabled · Taker fee 0.10% per leg · No MNT discount · Fiat and special zones excluded · 1,000-level books").classes("text-sm text-orange-800")

        crypto_coverage = ui.label().classes("font-semibold text-sm")

        def refresh_crypto_coverage():

            from dashboard_data import read_json

            state = read_json(ROOT / "bybit_ws_sanity_v0_2/state/scanner_state.json")

            crypto_coverage.text = (f"All available routes: {state.get('configured_triangle_count', 0)} directed USDT triangles · "

                f"Usable books: {state.get('ready_pair_count', 0)}/{state.get('required_pair_count', 0)} pairs · "

                f"Evaluations: {state.get('cumulative_evaluations', 0):,} · Missing/empty PUBLIC MARKET DATA books remain listed")

        refresh_crypto_coverage()

        ui.timer(3, refresh_crypto_coverage)

        paper_view = ui.label().classes('text-sm font-mono whitespace-pre-line')

        if os.environ.get('BYBIT_PRODUCTION') != '1':

            ui.label('Canary paper executions — live public books, simulated fills only').classes('font-semibold')

            ui.label('Each sample starts with 100 USDT independently. P&L is USDT cash change after fees and rounding; residual assets are listed separately. Timings measure public REST and local simulation, not exchange order latency.').classes('text-sm')

            canary_columns = [

                ('sample','Sample'),('utc','UTC'),('route','Route'),('status','Paper status'),('reason','Reason'),

                ('observed','Book P&L %'),('paper_pnl','Paper P&L USDT'),('final_usdt','Final USDT'),

                ('residual','Residual assets'),('fetch_ms','REST fetch ms'),('simulation_ms','Bridge + simulation ms')]

            canary_table=ui.table(columns=[dict(name=k,label=v,field=k) for k,v in canary_columns],rows=[],row_key='sample').classes('w-full').props('dense flat wrap-cells')

            with ui.expansion('Canary per-leg fills and fees',value=False).classes('w-full'):

                leg_columns=[('sample','Sample'),('leg','Leg'),('symbol','Pair'),('side','Side'),

                             ('status','Simulated status'),('qty','Quantity'),('limit','Limit price'),

                             ('spent','Spent'),('received','Received after fee'),('fee','Fee')]

                canary_legs=ui.table(columns=[dict(name=k,label=v,field=k) for k,v in leg_columns],rows=[],row_key='id').classes('w-full').props('dense flat wrap-cells')

        def refresh_paper_status():

            state=read_json(ROOT / 'bybit_ws_sanity_v0_2/state/scanner_state.json')

            paper=state.get('paper_bridge',{})

            report=read_json(Path(__file__).resolve().parents[2] / 'evidence/paper_execution_acceptance.json')

            paper_view.text=(f"Paper bridge: {paper.get('mode','DISABLED')} · processed: {paper.get('processed',0)} · "

                f"last: {paper.get('last_status','WAITING_FOR_QUALIFIED_CANDIDATE')} · actual orders: 0\n"

                f"Offline execution acceptance: {'PASS' if report.get('passed') else 'NOT VERIFIED'} · "

                f"{len(report.get('cases',[]))} synthetic scenarios · simulated results are not real trades")

            if os.environ.get('BYBIT_PRODUCTION') == '1':

                paper_view.text = paper_view.text.split('\n')[0]

                return

            canary=read_json(Path(__file__).resolve().parents[2] / 'evidence/negative_canary/report.json')

            if canary:

                cases=canary.get('cases',[])

                completed=sum(c.get('result',{}).get('status')=='PAPER_COMPLETED' for c in cases)

                paper_view.text += (f"\nSeparate negative-target canary: "

                    f"{'FINISHED' if canary.get('finished_utc') else 'IN PROGRESS'} · "

                    f"{completed}/{len(cases)} paper routes completed · target -0.75% · "

                    "test losses only · scanner target unchanged · actual orders: 0")

                rows=[]

                leg_rows=[]

                for index,case in enumerate(cases,1):

                    result=case.get('result',{})

                    paper=result.get('paper_execution',{})

                    rows.append(dict(sample=index,

                        utc=datetime.fromtimestamp(result.get('checked_at_ms',0)/1000,timezone.utc).strftime('%H:%M:%S'),

                        route='USDT → BTC → ETH → USDT',status=result.get('status'),

                        reason=result.get('reason') or paper.get('reason') or 'Three simulated fills; no orders sent',

                        observed=f"{case.get('observed_profit_percent',0):.4f}",

                        paper_pnl=paper.get('profit_usdt','N/A'),

                        final_usdt=paper.get('balances',{}).get('USDT','N/A'),

                        residual=', '.join(f'{k}: {v}' for k,v in paper.get('residual_assets',{}).items()),

                        fetch_ms=round(case['public_fetch_ms'],2) if 'public_fetch_ms' in case else 'Not recorded',

                        simulation_ms=round(case['bridge_and_simulation_ms'],2) if 'bridge_and_simulation_ms' in case else 'Not recorded'))

                    for leg in paper.get('simulated_orders',[]):

                        leg_rows.append(dict(id=f"{index}-{leg['leg']}",sample=index,leg=leg['leg'],symbol=leg['symbol'],

                            side=leg['side'],status=leg['status'],qty=leg['quantity'],limit=leg['limit_price'],

                            spent=f"{leg['actual_spent']} {leg['asset_in']}",

                            received=f"{leg['actual_received']} {leg['asset_out']}",fee=f"{leg['actual_fee']} {leg['asset_out']}"))

                canary_table.rows=rows

                canary_table.update()

                canary_legs.rows=leg_rows

                canary_legs.update()

        refresh_paper_status()

        ui.timer(3,refresh_paper_status)

    with ui.card().classes("w-full p-4"):

        ui.label("Application time and status").classes("font-semibold")

        time_view = ui.label().classes("font-mono text-xs whitespace-pre-line")

        version_view = ui.label().classes("font-mono text-xs whitespace-pre-line")

    service_row = ui.row().classes("w-full gap-4")

    summary = ui.column().classes("w-full")

    log_views = {}



    data = collect(ROOT)

    with service_row:

        for name in data["services"]:

            with ui.card().classes("min-w-64 p-4"):

                ui.label(name).classes("font-semibold")

                log_views[f"service:{name}"] = ui.label()

                if name.startswith('Execution Agent '):

                    log_views[f"service-heartbeat:{name}"] = ui.label().classes('text-xs')

    with summary:

        with ui.card().classes("w-full p-4"):

            ui.label("Order Book Health").classes("font-semibold")

            ui.label(

                "Current state only · WebSocket is continuously maintained; REST Gate 3 is on demand."

            ).classes("text-xs text-grey-7")

            order_book_health_view = ui.label().classes("font-mono text-xs whitespace-pre-line")

        with ui.card().classes("w-full p-4"):

            ui.label("Recently Evaluated Triangles · select one for details").classes("font-semibold")

            scanner_summary = ui.label().classes("text-xs text-grey-7 whitespace-pre-line")

            scanner_table = ui.table(columns=[

                {"name": "timestamp", "label": "Timestamp (UTC)", "field": "timestamp"},

                {"name": "triangle", "label": "Triangle", "field": "triangle"},

                {"name": "trade_amount", "label": "Trade amount", "field": "trade_amount"},

                {"name": "top_profit_percent", "label": "Book ticker %", "field": "top_profit_percent"},

                {"name": "top_profit_amount", "label": "Book ticker net USDT", "field": "top_profit_amount"},

                {"name": "ws_profit_percent", "label": "WS depth %", "field": "ws_profit_percent"},

                {"name": "websocket_result", "label": "WS result", "field": "websocket_result"},

                {"name": "websocket_reason", "label": "WS reason", "field": "websocket_reason"},

                {"name": "rest_profit_percent", "label": "REST depth %", "field": "rest_profit_percent"},

                {"name": "rest_result", "label": "REST result", "field": "rest_result"},

                {"name": "rest_reason", "label": "REST reason", "field": "rest_reason"},

                {"name": "rest_cooldown_until", "label": "Cooldown until UTC", "field": "rest_cooldown_until"},

                {"name": "rest_queue_rank", "label": "REST rank", "field": "rest_queue_rank"},

                {"name": "status", "label": "Final result", "field": "status"},

                {"name": "status_reason", "label": "Final reason", "field": "status_reason"},

            ], rows=[], row_key="evaluation_id", pagination={"rowsPerPage": 25}).classes(

                "w-full cursor-pointer"

            ).props("dense flat wrap-cells")

            scanner_detail = ui.column().classes("w-full mt-2")

        opportunity_columns = [

                {"name": "timestamp", "label": "UTC", "field": "timestamp"},

                {"name": "triangle", "label": "Triangle", "field": "triangle"},

                {"name": "screener_projected_percent", "label": "Screener %", "field": "screener_projected_percent"},

                {"name": "ws_projected_percent", "label": "WS depth %", "field": "ws_projected_percent"},

                {"name": "ws_depth_check", "label": "WS depth check", "field": "ws_depth_check"},

                {"name": "websocket_result", "label": "WebSocket", "field": "websocket_result"},

                {"name": "ws_depth_reason", "label": "WS reason", "field": "ws_depth_reason"},

                {"name": "rest_projected_percent", "label": "Scanner REST depth %", "field": "rest_projected_percent"},

                {"name": "scanner_rest_result", "label": "Scanner REST", "field": "scanner_rest_result"},

                {"name": "scanner_rest_reason", "label": "Scanner REST reason", "field": "scanner_rest_reason"},

                {"name": "purchase_rest_gate_result", "label": "Purchase REST gate", "field": "purchase_rest_gate_result"},

                {"name": "execution_rest_projected_percent", "label": "Execution REST %", "field": "execution_rest_projected_percent"},

                {"name": "execution_rest_result", "label": "Execution REST", "field": "execution_rest_result"},

                {"name": "execution_rest_reason", "label": "Execution REST reason", "field": "execution_rest_reason"},

                {"name": "execution_result", "label": "Execution", "field": "execution_result"},

                {"name": "execution_agent_id", "label": "Execution agent", "field": "execution_agent_id"},

                {"name": "actual_net_usdt", "label": "Actual net USDT", "field": "actual_net_usdt"},

                {"name": "actual_net_percent", "label": "Actual net %", "field": "actual_net_percent"},

                {"name": "final_classification", "label": "Final classification", "field": "final_classification"},

                {"name": "handoff_failure_category", "label": "Handoff category", "field": "handoff_failure_category"},

                {"name": "trade_reason", "label": "Reason", "field": "trade_reason"},

            ]

        with ui.card().classes("w-full p-4"):

            with ui.row().classes("items-center gap-1"):

                ui.label("Successful Trades · select one for details").classes("font-semibold text-positive")

                ui.button(icon="help_outline").props("flat round dense size=sm").tooltip(

                    "WebSocket PASS + REST PASS + Execution PASS. All three orders filled and reconciled."

                )

            ui.label("Only completed three-leg REST trades: all orders filled and balances reconciled. Newest first.").classes("text-xs text-grey-7")

            successful_table = ui.table(columns=opportunity_columns, rows=[], row_key="opportunity_id",

                                        pagination={"rowsPerPage": 10}).classes(

                "w-full cursor-pointer"

            ).props("dense flat wrap-cells")

        with ui.card().classes("w-full p-4"):

            with ui.row().classes("items-center gap-1"):

                ui.label("Unsuccessful / Not Completed · select one for details").classes("font-semibold text-negative")

                ui.button(icon="help_outline").props("flat round dense size=sm").tooltip(

                    "Every audited candidate that did not become a completed trade: WebSocket/REST screening rejection, deferral, execution failure, backout or unproven outcome."

                )

            ui.label("All audited candidates not completed as trades, including WebSocket or REST screening rejects. Newest first.").classes("text-xs text-grey-7")

            unsuccessful_table = ui.table(columns=opportunity_columns, rows=[], row_key="opportunity_id",

                                          pagination={"rowsPerPage": 10}).classes(

                "w-full cursor-pointer"

            ).props("dense flat wrap-cells")

        with ui.card().classes("w-full p-4"):

            ui.label("Selected opportunity / candidate audit").classes("font-semibold")

            audit_detail = ui.column().classes("w-full mt-2")

        with ui.expansion("Current sweep blockers", icon="hourglass_top").classes("w-full border rounded"):

            blocker_summary = ui.label().classes("font-mono text-xs p-3")

            blocker_table = ui.table(columns=[

                {"name": "triangle", "label": "Triangle", "field": "triangle", "sortable": True},

                {"name": "reason", "label": "Reason", "field": "reason", "sortable": True},

                {"name": "details", "label": "Missing/stale books", "field": "details"},

            ], rows=[], row_key="triangle", pagination={"rowsPerPage": 25}).classes("w-full").props("dense flat wrap-cells")

        with ui.expansion("Configured strategy and all triangles", icon="account_tree").classes("w-full border rounded"):

            order_book_config_view = ui.label().classes(

                "font-mono text-xs whitespace-pre-line p-3"

            )

            strategy_view = ui.label().classes("font-mono text-xs whitespace-pre-line p-3")

            triangle_search = ui.input("Search triangles, assets or class", placeholder="e.g. PAXG, EUR, BTCUSDT").props("clearable").classes("w-full px-3")

            triangle_table = ui.table(columns=[

                {"name": "index", "label": "#", "field": "index", "sortable": True},

                {"name": "triangle", "label": "Triangle markets", "field": "triangle", "sortable": True},

                {"name": "assets", "label": "Asset route", "field": "assets", "sortable": True},

                {"name": "trade_amount_usdt", "label": "Trade USDT", "field": "trade_amount_usdt", "sortable": True},

                {"name": "target_profit_percent", "label": "Target %", "field": "target_profit_percent", "sortable": True},

                {"name": "target_profit_usdt", "label": "Target USDT", "field": "target_profit_usdt", "sortable": True},

                {"name": "minimum_net_profit_usdt", "label": "Min net USDT", "field": "minimum_net_profit_usdt", "sortable": True},

                {"name": "asset_class", "label": "Class", "field": "asset_class", "sortable": True},

                {"name": "eligible", "label": "Eligible", "field": "eligible", "sortable": True},

            ], rows=[], row_key="index", pagination={"rowsPerPage": 25}).classes("w-full").props("dense flat wrap-cells")

            triangle_table.bind_filter_from(triangle_search, "value")

        with ui.card().classes("w-full p-4"):

            ui.label("Latest screener status").classes("font-semibold")

            log_views["latest_status"] = ui.label().classes("font-mono text-xs break-all")

        with ui.row().classes("w-full gap-4"):

            with ui.card().classes("grow p-4"):

                ui.label("Latest audited opportunity candidate · current run").classes("font-semibold")

                log_views["latest_qualified_opportunity"] = ui.label().classes("font-mono text-xs whitespace-pre-line break-all")

            with ui.card().classes("grow p-4"):

                ui.label("Best below target").classes("font-semibold")

                log_views["best_opportunity"] = ui.label().classes("font-mono text-xs break-all")

            with ui.card().classes("grow p-4"):

                ui.label("Execution-agent validation / trade status").classes("font-semibold")

                ui.label("Gate 2 fast-path validation and Gate 3 REST fallback. Select one for its three-leg audit.").classes("text-xs text-grey-7")

                rest_status_table = ui.table(columns=opportunity_columns, rows=[], row_key="opportunity_id",

                                             pagination={"rowsPerPage": 10}).classes(

                    "w-full cursor-pointer"

                ).props("dense flat wrap-cells")

                log_views["totals"] = ui.label().classes("text-sm")

                rest_status_detail = ui.column().classes("w-full mt-2")

    with ui.expansion("Raw technical logs", icon="terminal").classes("w-full border rounded"):

        ui.label("For diagnosis only; use the opportunity audit above for the business calculation.").classes("text-xs text-grey-7")

        with ui.tabs().props("mobile-arrows outside-arrows").classes("w-full") as tabs:

            tab_items = {name: ui.tab(name) for name in data["logs"]}

        with ui.tab_panels(tabs, value=next(iter(tab_items.values()))).classes("w-full"):

            for name, tab in tab_items.items():

                with ui.tab_panel(tab):

                    log_views[f"log:{name}"] = ui.textarea().props("readonly outlined").classes("w-full font-mono text-xs").style("height: 28rem")



    audit_records_by_id = {}

    selected_opportunity_id = None



    def show_audit(record, detail_target=None):

        nonlocal selected_opportunity_id

        detail_target = detail_target or audit_detail

        detail_target.clear()

        if not record:

            return

        selected_opportunity_id = record.get("opportunity_id")

        summary_row = record.get("executive_summary", {})

        scanner_decision = str(summary_row.get("decision") or "").upper()

        calculation = (

            "QUALIFIED" if scanner_decision == "PASS" else

            "EXECUTOR REST CANDIDATE" if scanner_decision == "EXECUTOR_REST_PENDING" else

            "GATE 2 WS FAST PATH" if scanner_decision == "EXECUTOR_FAST_PATH_PENDING" else

            "GATE 2 SOURCE REJECTED" if scanner_decision == "DROP_SOURCE_UNHEALTHY" else

            "REJECTED"

        )

        trade_outcome = record.get("trade_outcome") or "AUDIT DATA MISSING"

        trade_stage = record.get("trade_stage") or "AUDIT"

        trade_reason = record.get("trade_reason") or "AUDIT_DATA_MISSING"

        orders_submitted = int(record.get("orders_submitted", 0) or 0)



        def number(value, places=8, signed=False, incomplete="N/A"):

            if value is None:

                return incomplete

            try:

                numeric = float(value)

            except (TypeError, ValueError):

                return incomplete

            if numeric <= -99.999999:

                return incomplete

            return f"{numeric:{'+' if signed else ''}.{places}f}"



        def quantity(leg, key, asset=""):

            value = leg.get(key)

            if value is None:

                return "N/A"

            return f"{number(value)} {asset}".strip()



        def fulfilled(leg):

            required = leg.get("required_input_qty")

            consumed = leg.get("consumed_input_qty")

            if required in (None, 0) or consumed is None:

                return "N/A"

            return f"{min(100.0, 100.0 * float(consumed) / float(required)):.2f}%"



        def price_range(leg, unit=""):

            best = leg.get("best_price")

            worst = leg.get("worst_price")

            if best is None or worst is None:

                return "N/A"

            return (

                f"{format_market_value(best, unit)} → "

                f"{format_market_value(worst, unit)} "

                f"({number(leg.get('best_to_worst_percent'), 6)}% worse)"

            )



        def canonical_leg_result(leg):

            result = str(leg.get("result") or "NOT_EVALUATED")

            if result.startswith("PASS"):

                return "PASS"

            if result.startswith("NOT_EVALUATED"):

                return "NOT_EVALUATED"

            return "REJECT"



        ws_by_leg = {leg.get("leg"): leg for leg in record.get("websocket", {}).get("legs", [])}

        final_by_leg = {leg.get("leg"): leg for leg in record.get("final_legs", [])}

        final_source = record.get("final_source") or record.get("final_decision_source", "WEBSOCKET_DEPTH20")

        rest_status = record.get("rest_status", "NOT_REQUIRED")

        rest_evidence = record.get("rest", {})

        execution_rest_evidence = record.get("rest_execution_gate", {}) or {}

        execution_rest_legs = execution_rest_evidence.get("legs", []) or []

        scanner_rest_evaluated = bool(

            rest_evidence.get("evaluated", record.get("rest_attempts"))

        )

        rest_evaluated = bool(execution_rest_evidence) or scanner_rest_evaluated

        rest_legs = (

            execution_rest_legs

            if execution_rest_evidence

            else rest_evidence.get("legs", []) if scanner_rest_evaluated else []

        )

        rest_by_leg = {leg.get("leg"): leg for leg in rest_legs}

        displayed_rest_source = (

            f"Execution agent REST depth {execution_rest_evidence.get('depth', '')}".strip()

            if execution_rest_evidence else "Scanner REST depth"

        )

        ws_results = [canonical_leg_result(ws_by_leg.get(index, {})) for index in (1, 2, 3)]

        ws_profit = record.get("websocket", {}).get("profit_percent")

        if any(result == "REJECT" for result in ws_results):

            failed_ws_leg = next(index for index, result in enumerate(ws_results, 1) if result == "REJECT")

            ws_summary = f"REJECT · LEG_{failed_ws_leg} · {ws_by_leg[failed_ws_leg].get('result', 'FAILED')}"

        elif any(result == "NOT_EVALUATED" for result in ws_results):

            ws_summary = "REJECT · INCOMPLETE"

        elif ws_profit is not None and float(ws_profit) < float(summary_row.get("target_profit_percent", 0)):

            ws_summary = "REJECT · TARGET_PROFIT_NOT_MET"

        else:

            ws_summary = "PASS"

        ws_refresh_state, ws_refresh_reason = gate2_refresh_evidence(record)

        ws_refresh_timeout = gate2_inconclusive_evidence(record)[0]

        if ws_refresh_timeout:

            ws_summary = 'INCONCLUSIVE · ' + (ws_refresh_reason or 'GATE2_REFRESH_TIMEOUT')



        actual_final = record.get("actual_final_amount")

        actual_profit_percent = record.get("actual_profit_percent")

        actual_complete = (

            trade_outcome == "SUCCESSFUL TRADE"

            and record.get("final_source") == "EXCHANGE_FILLS"

            and actual_final is not None

            and actual_profit_percent is not None

        )

        starting_amount = summary_row.get("starting_amount")

        projected_final = execution_rest_evidence.get('final_amount')

        if projected_final is None:

            projected_final = summary_row.get('final_amount')

        projected_net = float(projected_final)-float(starting_amount) if projected_final is not None and starting_amount else None

        projected_percent = 100*projected_net/float(starting_amount) if projected_net is not None else None

        actual_net = (

            float(actual_final) - float(starting_amount)

            if actual_complete and starting_amount is not None else None

        )

        if actual_complete:

            final_source = "EXCHANGE_FILLS"



        with detail_target:

            with ui.card().classes("w-full bg-slate-50 p-4"):

                ui.label(f"Selected opportunity · {record.get('triangle', '')}").classes("text-lg font-bold")

                ui.label(f"{trade_outcome} — {trade_stage}: {trade_reason}").classes(

                    "text-green-700 text-lg font-bold" if trade_outcome == "SUCCESSFUL TRADE" else "text-red-700 text-lg font-bold"

                )

                ui.label(f"Scanner calculation: {calculation}").classes("text-sm font-semibold")

                if record.get('test_only') or float(summary_row.get('target_profit_percent') or 0) < 0:

                    ui.label('DEV CANARY EVIDENCE · temporary low target · no orders submitted').classes('text-orange-800 font-semibold')

                ui.label(

                    f"Opportunity ID: {record.get('opportunity_id', '')} · "

                    f"Start {summary_row.get('starting_amount', 0):.8f} USDT  →  "

                    f"Pre-execution projected final {number(projected_final)} USDT · "

                    f"Projected net {number(projected_net, signed=True)} USDT "

                    f"({number(projected_percent, 6, True)}%)"

                ).classes("font-mono")

                if actual_complete:

                    ui.label(

                        f"Post-execution actual final {number(actual_final)} USDT · "

                        f"Actual net {number(actual_net, signed=True)} USDT "

                        f"({number(actual_profit_percent, 6, True)}%) · "

                        f"Orders submitted: {orders_submitted}"

                    ).classes("font-mono text-green-700 font-semibold")

                else:

                    ui.label(

                        f"Post-execution actual: N/A · Orders submitted: {orders_submitted}"

                    ).classes("font-mono")

                ui.label(

                    f"WebSocket: {ws_summary} · "

                    f"REST: {rest_status} · Final source: {final_source}"

                ).classes("text-sm")

                ui.label(

                    f"Execution agent: {record.get('execution_agent_id') or 'NOT ASSIGNED'} · "

                    f"Transport: {(record.get('pipeline_timing') or {}).get('transport') or 'NOT REACHED'}"

                ).classes("text-sm font-mono")



                # Keep calculation results separate from the actual trade outcome.  A

                # profitable calculation is only one gate; freshness, handoff and

                # execution must also pass before the opportunity is a completed trade.

                target_profit = float(summary_row.get("target_profit_percent") or 0.0)

                minimum_net = float(summary_row.get("minimum_net_profit") or 0.0)

                top_calculation = record.get("calculations", {}).get("ws_book_ticker_top", {})

                top_profit = top_calculation.get("profit_percent")

                top_net = top_calculation.get("net_profit")

                top_pass = (

                    top_profit is not None and top_net is not None

                    and float(top_profit) >= target_profit and float(top_net) >= minimum_net

                )

                ws_complete = all(result == "PASS" for result in ws_results)

                ws_calculation = record.get("calculations", {}).get(

                    "ws_depth20_executable", {}

                )

                ws_net = ws_calculation.get("net_profit")

                ws_pass = (

                    ws_complete and ws_profit is not None

                    and float(ws_profit) >= target_profit

                    and ws_net is not None and float(ws_net) >= minimum_net

                )

                ws_reject_reason = (

                    ws_summary.removeprefix("REJECT · ") if not ws_pass else

                    "All three legs filled; quantity, buffer, slippage, target and minimum-net checks passed"

                )

                ws_display_result = 'INCONCLUSIVE' if ws_refresh_timeout else 'PASS' if ws_pass else 'FAIL'

                if ws_refresh_timeout:

                    ws_reject_reason = ws_refresh_reason or 'GATE2_REFRESH_TIMEOUT'

                rest_upper = str(rest_status).upper()

                if scanner_rest_evaluated:

                    rest_result = "PASS" if rest_upper.startswith("PASS") else "FAIL"

                    rest_reason = str(record.get("scanner_rest_reason") or rest_upper)

                    rest_calculation = record.get("calculations", {}).get(

                        "rest_depth_executable", {}

                    )

                    rest_value = (

                        f"{number(rest_calculation.get('profit_percent'), 6, True)}% · "

                        f"{number(rest_calculation.get('net_profit'), 8, True)} USDT"

                    )

                elif rest_upper == "BYPASSED_TO_EXECUTION_AGENT":

                    rest_result, rest_reason, rest_value = "BYPASSED", record.get("scanner_rest_reason", "Validation delegated to execution agent"), "N/A"

                elif rest_upper in {"NOT_REQUIRED", "NOT_CALLED"}:

                    rest_result = "NOT REQUIRED"

                    rest_reason = "WebSocket screening was conclusive; REST was not required"

                    rest_value = "N/A"

                else:

                    rest_result = "DEFERRED" if any(

                        marker in rest_upper for marker in ("DEFER", "COOLDOWN", "WAIT", "CONCURRENCY", "WEIGHT")

                    ) else "NOT EVALUATED"

                    rest_reason = rest_upper or "No REST evaluation record"

                    rest_value = "N/A"



                handoff_status = str(record.get("handoff_status") or "NOT REACHED").upper()

                handoff_reason = str(record.get("handoff_reason") or "No handoff record")

                handoff_ages = [int(value) for value in record.get("handoff_book_ages_ms", [])]

                max_age = max(handoff_ages) if handoff_ages else None

                age_skew = (max(handoff_ages) - min(handoff_ages)) if handoff_ages else None

                active_ws_config = data.get("ws_config", {})

                active_rest_config = data.get("rest_config", {})

                gate_source = str(record.get("handoff_book_source") or "NOT_RECORDED")

                scanner_age_reference = int(active_ws_config.get(

                    "handoff_max_book_age_ms", 3000

                ) or 3000)

                scanner_skew_reference = int(active_ws_config.get(

                    "handoff_max_book_skew_ms", 1000

                ) or 1000)

                max_age_limit = int(active_rest_config.get(

                    "max_execution_book_age_ms", 3000

                ) or 3000)

                skew_limit = int(active_rest_config.get(

                    "max_execution_book_skew_ms", 1000

                ) or 1000)

                executor_rest_gate = record.get("rest_execution_gate", {})

                if handoff_status == "SKIPPED":

                    handoff_result = "FAIL"

                elif handoff_status in {"SUBMITTED", "PASS", "ACKNOWLEDGED"} or record.get('validation_result'):

                    handoff_result = "PASS"

                else:

                    handoff_result = "NOT REACHED"

                handoff_value = (

                    f"ages={handoff_ages} ms · max={max_age} ms · skew={age_skew} ms"

                    if handoff_ages else "N/A"

                )

                handoff_rule = "Informational timing only; never blocks scanner handoff"



                executor_gate_status = str(executor_rest_gate.get("status") or "NOT STARTED")

                executor_gate_reason = str(

                    executor_rest_gate.get("reason") or

                    "Execution agent has not recorded its mandatory REST gate"

                )

                executor_gate_ages = executor_rest_gate.get("book_ages_ms", [])

                scanner_decision_utc = (

                    record.get("timeline", {}).get("final_decision_at_utc")

                    or record.get("timestamp")

                    or record.get("timestamp_utc")

                )

                executor_decision_ms = executor_rest_gate.get("decision_at_ms")

                executor_decision_utc = None

                scanner_to_executor_ms = None

                if executor_decision_ms is not None:

                    executor_decision_utc = datetime.fromtimestamp(

                        float(executor_decision_ms) / 1000.0, timezone.utc

                    ).isoformat(timespec="milliseconds").replace("+00:00", "Z")

                    if scanner_decision_utc:

                        try:

                            scanner_decision_ms = datetime.fromisoformat(

                                str(scanner_decision_utc).replace("Z", "+00:00")

                            ).timestamp() * 1000.0

                            scanner_to_executor_ms = float(executor_decision_ms) - scanner_decision_ms

                        except (TypeError, ValueError):

                            scanner_to_executor_ms = None

                executor_gate_value = (

                    f"REST_DEPTH{executor_rest_gate.get('depth')} · "

                    f"ages={executor_gate_ages} ms · skew={executor_rest_gate.get('book_skew_ms')} ms · "

                    f"profit={format_profit_percent(executor_rest_gate.get('profit_percent'))} · "

                    f"scanner→REST gate={number(scanner_to_executor_ms, 1)} ms"

                    if executor_rest_gate else "N/A"

                )

                execution_validation_mode = str(

                    executor_rest_gate.get("validation_mode") or "DEEP_REST_REQUIRED"

                )

                fast_path = execution_validation_mode == "WS_FAST_PATH"

                if fast_path:

                    executor_gate_value = (

                        f"Gate-2 authoritative WS depth · REST weight "

                        f"{executor_rest_gate.get('rest_request_weight', 0)}"

                    )



                execution_result = str(record.get("execution_result") or "NOT STARTED")

                final_result = str(record.get("final_classification") or trade_outcome)

                decision_rows = [

                    {

                        "stage": "Gate 1 — book-ticker discovery calculation",

                        "result": "PRICE SIGNAL PASS" if top_pass else "PRICE SIGNAL FAIL",

                        "value": (

                            f"{number(top_profit, 6, True)}% · {number(top_net, 8, True)} USDT"

                            if top_profit is not None else "N/A"

                        ),

                        "rule": f"profit ≥ {target_profit:.6f}% · net ≥ {minimum_net:.8f} USDT",

                        "reason": (

                            "Discovery price and minimum net met; executable quantity is checked by WS depth"

                            if top_pass else "Discovery price or minimum net not met"

                        ),

                    },

                    {

                        "stage": "2. WebSocket depth-1000 screening",

                        "result": ws_display_result,

                        "value": (

                            f"{number(ws_profit, 6, True)}% · legs {', '.join(ws_results)}"

                            if ws_profit is not None else f"legs {', '.join(ws_results)}"

                        ),

                        "rule": "All 3 legs must pass quantity, buffer and slippage; profit/net thresholds must pass",

                        "reason": ws_reject_reason,

                    },

                    {

                        "stage": "Transport — scanner → execution-agent handoff",

                        "result": handoff_result,

                        "value": (

                            f"agent={record.get('execution_agent_id') or 'NOT ASSIGNED'} · "

                            f"source={gate_source} · {handoff_value}"

                        ),

                        "rule": handoff_rule,

                        "reason": handoff_reason,

                    },

                    {

                        "stage": ("Gate 2 fast path — execution agent validates frozen WS decision" if fast_path

                                  else "Gate 3 — execution-agent REST re-evaluation"),

                        "result": executor_gate_status,

                        "value": executor_gate_value,

                        "rule": (

                            "Healthy authoritative Gate-2 PASS executes immediately; REST is bypassed"

                            if fast_path else

                            f"When Gate-2 lineage exists REST must be equal/newer; when Gate 2 is N/A, "

                            f"fresh REST is authoritative; all books ≤ {max_age_limit} ms old; "

                            f"skew ≤ {skew_limit} ms; full quantity/price/rules/net checks must pass"

                        ),

                        "reason": executor_gate_reason,

                    },

                    {

                        "stage": "Gate 4 — order execution",

                        "result": execution_result,

                        "value": f"orders submitted={orders_submitted}",

                        "rule": "Requires every prior mandatory gate to pass",

                        "reason": trade_reason if execution_result != "PASS" else "Orders completed",

                    },

                    {

                        "stage": "Final — reconciled trade outcome",

                        "result": final_result,

                        "value": f"orders submitted={orders_submitted}",

                        "rule": "SUCCESSFUL TRADE only after completed and reconciled execution",

                        "reason": trade_reason,

                    },

                ]

                ui.label("Decision trail — calculation through execution").classes("font-semibold mt-3")

                ui.table(columns=[

                    {"name": "stage", "label": "Stage", "field": "stage"},

                    {"name": "result", "label": "Result", "field": "result"},

                    {"name": "value", "label": "Observed value", "field": "value"},

                    {"name": "rule", "label": "Required rule", "field": "rule"},

                    {"name": "reason", "label": "Exact reason", "field": "reason"},

                ], rows=decision_rows).classes("w-full").props("dense flat wrap-cells")



                timeline = record.get("timeline", {})



                def utc_milliseconds(value):

                    if not value:

                        return None

                    try:

                        return datetime.fromisoformat(

                            str(value).replace("Z", "+00:00")

                        ).timestamp() * 1000.0

                    except (TypeError, ValueError):

                        return None



                def cumulative_at(value):

                    start_ms = utc_milliseconds(timeline.get("evaluation_started_at_utc"))

                    end_ms = utc_milliseconds(value)

                    if start_ms is None or end_ms is None:

                        return "N/A"

                    return number(max(0.0, end_ms - start_ms), 1)



                scanner_timing_rows = [

                    {

                        "stage": "1. Book-ticker price calculation",

                        "start": timeline.get("evaluation_started_at_utc") or "N/A",

                        "end": timeline.get("book_ticker_completed_at_utc") or "N/A",

                        "elapsed": number(timeline.get("book_ticker_calculation_ms"), 1),

                        "cumulative": cumulative_at(timeline.get("book_ticker_completed_at_utc")),

                        "result": "PRICE SIGNAL PASS" if top_pass else "PRICE SIGNAL FAIL",

                        "reason": (

                            "Discovery price and net threshold met; executable quantity is checked by WS depth"

                            if top_pass else "Discovery price or net threshold not met"

                        ),

                    },

                    {

                        "stage": "3. WebSocket depth-1000 executable check",

                        "start": timeline.get("ws_depth_started_at_utc") or "N/A",

                        "end": timeline.get("ws_depth_completed_at_utc") or "N/A",

                        "elapsed": number(timeline.get("ws_depth_calculation_ms"), 1),

                        "cumulative": cumulative_at(timeline.get("ws_depth_completed_at_utc")),

                        "result": ws_display_result,

                        "reason": ws_reject_reason,

                    },

                    {

                        "stage": "4. Final scanner decision",

                        "start": (

                            timeline.get("rest_fallback_completed_at_utc")

                            or timeline.get("ws_depth_completed_at_utc")

                            or "N/A"

                        ),

                        "end": timeline.get("final_decision_at_utc") or "N/A",

                        "elapsed": (

                            number(max(

                                0.0,

                                float(timeline.get("scanner_total_ms"))

                                - float(timeline.get("book_ticker_calculation_ms") or 0.0)

                                - float(timeline.get("ws_depth_calculation_ms") or 0.0)

                                - float(timeline.get("rest_fallback_total_ms") or 0.0)

                                - float(timeline.get("gate2_refresh_elapsed_ms") or 0.0),

                            ), 1)

                            if timeline.get("scanner_total_ms") is not None else "N/A"

                        ),

                        "cumulative": number(timeline.get("scanner_total_ms"), 1),

                        "result": calculation,

                        "reason": str(summary_row.get("failure_reason") or "All scanner gates passed"),

                    },

                    {

                        "stage": "TOTAL — book ticker evaluation → final scanner decision",

                        "start": timeline.get("evaluation_started_at_utc") or "N/A",

                        "end": timeline.get("final_decision_at_utc") or "N/A",

                        "elapsed": number(timeline.get("scanner_total_ms"), 1),

                        "cumulative": number(timeline.get("scanner_total_ms"), 1),

                        "result": "MEASURED" if timeline.get("scanner_total_ms") is not None else "LEGACY — NOT MEASURED",

                        "reason": (

                            "Exact scanner gate timestamps recorded"

                            if timeline.get("scanner_total_ms") is not None

                            else "Record predates scanner-stage timing instrumentation"

                        ),

                    },

                ]

                if timeline.get("gate2_refresh_started_at_utc"):

                    scanner_timing_rows.insert(1,dict(stage="2. Gate 2 targeted depth refresh wait",

                        start=timeline["gate2_refresh_started_at_utc"],end=timeline.get("gate2_refresh_completed_at_utc") or "N/A",

                        elapsed=number(timeline.get("gate2_refresh_elapsed_ms"),1),

                        cumulative=cumulative_at(timeline.get("gate2_refresh_completed_at_utc")),

                        result=timeline.get("gate2_refresh_result") or "N/A",reason=timeline.get("gate2_refresh_reason") or "N/A"))

                ui.label("Scanner timing — book ticker through final screening decision").classes(

                    "font-semibold mt-3"

                )

                ui.label(

                    "Start/end UTC and elapsed time are recorded for each scanner gate; cumulative time starts before the book-ticker calculation."

                ).classes("text-xs text-grey-7")

                ui.table(columns=[

                    {"name": "stage", "label": "Scanner gate", "field": "stage"},

                    {"name": "start", "label": "Start UTC", "field": "start"},

                    {"name": "end", "label": "End UTC", "field": "end"},

                    {"name": "elapsed", "label": "Elapsed ms", "field": "elapsed"},

                    {"name": "cumulative", "label": "Cumulative ms", "field": "cumulative"},

                    {"name": "result", "label": "Result", "field": "result"},

                    {"name": "reason", "label": "Exact reason", "field": "reason"},

                ], rows=scanner_timing_rows).classes("w-full").props("dense flat wrap-cells")



                lineage_rows = market_data_lineage_rows(record)

                ui.label("Market-data lineage — Gate 1, Gate 2 and Gate 3").classes(

                    "font-semibold mt-3"

                )

                ui.label(

                    "Exchange event time is shown when Bybit supplies it. Local receive/evaluation "

                    "times and update IDs prove which price/quantity snapshot each gate consumed."

                ).classes("text-xs text-grey-7")

                ui.table(columns=[

                    {"name": "gate", "label": "Gate", "field": "gate"},

                    {"name": "leg", "label": "Leg", "field": "leg"},

                    {"name": "symbol", "label": "Symbol", "field": "symbol"},

                    {"name": "source", "label": "Price/qty source", "field": "source"},

                    {"name": "exchange_event", "label": "Exchange event UTC", "field": "exchange_event"},

                    {"name": "request", "label": "Request UTC", "field": "request"},

                    {"name": "received", "label": "Local receive UTC", "field": "received"},

                    {"name": "evaluated", "label": "Gate evaluated UTC", "field": "evaluated"},

                    {"name": "update_id", "label": "Source update ID", "field": "update_id"},

                    {"name": "gate2_update_id", "label": "Frozen Gate-2 ID", "field": "gate2_update_id"},

                    {"name": "age_ms", "label": "Age at gate (ms)", "field": "age_ms"},

                    {"name": "lineage", "label": "Lineage result", "field": "lineage"},

                ], rows=lineage_rows).classes("w-full").props("dense flat wrap-cells")



                gate_comparison_rows = gate2_gate3_comparison_rows(record)

                if gate_comparison_rows:

                    ui.label("Gate 2 WebSocket → Gate 3 REST direct comparison").classes(

                        "font-semibold mt-3"

                    )

                    ui.label(

                        "Lineage only: LINEAGE PASS proves REST is equal/newer than the frozen "

                        "Gate-2 snapshot. It does not mean quantity, price, profit, or the trade leg passed."

                    ).classes("text-xs text-grey-7")

                    ui.table(columns=[

                        {"name": "leg", "label": "Leg", "field": "leg"},

                        {"name": "symbol", "label": "Symbol", "field": "symbol"},

                        {"name": "gate2_received", "label": "Gate-2 WS receive UTC", "field": "gate2_received"},

                        {"name": "gate2_id", "label": "Frozen Gate-2 ID", "field": "gate2_id"},

                        {"name": "gate2_age_ms", "label": "Gate-2 age ms", "field": "gate2_age_ms"},

                        {"name": "gate3_requested", "label": "Gate-3 REST request UTC", "field": "gate3_requested"},

                        {"name": "gate3_received", "label": "Gate-3 REST receive UTC", "field": "gate3_received"},

                        {"name": "gate3_id", "label": "REST lastUpdateId", "field": "gate3_id"},

                        {"name": "snapshot_delta_ms", "label": "Snapshot time delta ms", "field": "snapshot_delta_ms"},

                        {"name": "update_id_delta", "label": "Update-ID delta", "field": "update_id_delta"},

                        {"name": "lineage", "label": "Lineage comparison (not trade result)", "field": "lineage"},

                    ], rows=gate_comparison_rows).classes("w-full").props("dense flat wrap-cells")



                # Keep this table visible for every selected opportunity. Missing

                # downstream timestamps mean the stage was not reached, not that

                # the performance section should disappear.

                if True:

                    ui.label("Execution timing — scanner to execution-agent REST gate").classes(

                        "font-semibold mt-3"

                    )

                    ui.label(

                        "Persistent transport boundaries separate WebSocket delivery/ACK, REST network work and exchange order response time."

                    ).classes("text-xs text-grey-7")

                    pipeline_timing = record.get("pipeline_timing", {})



                    def timestamp_text(milliseconds):

                        return utc_from_milliseconds(milliseconds)



                    def elapsed(start_ms, end_ms):

                        if start_ms is None or end_ms is None:

                            return "N/A"

                        return number(float(end_ms) - float(start_ms), 1)



                    def timing_result(category, start_ms, end_ms):

                        return category if start_ms is not None and end_ms is not None else "NOT REACHED"



                    scanner_ms = None

                    if scanner_decision_utc:

                        try:

                            scanner_ms = datetime.fromisoformat(

                                str(scanner_decision_utc).replace("Z", "+00:00")

                            ).timestamp() * 1000.0

                        except (TypeError, ValueError):

                            scanner_ms = None

                    transport_mode = str(pipeline_timing.get("transport") or "legacy_file_bridge")

                    scanner_sent_ms = pipeline_timing.get("scanner_sent_at_ms")

                    executor_received_ms = pipeline_timing.get("executor_received_at_ms")

                    executor_ack_ms = pipeline_timing.get("executor_ack_at_ms")

                    bridge_ms = pipeline_timing.get("bridge_claimed_at_ms")

                    bridge_invoke_ms = pipeline_timing.get("bridge_executor_invoked_at_ms")

                    executor_start_ms = pipeline_timing.get("executor_started_at_ms")

                    rest_start_ms = (

                        executor_rest_gate.get("rest_started_at_ms")

                        or pipeline_timing.get("rest_started_at_ms")

                        or pipeline_timing.get("validation_started_at_ms")

                    )

                    fast_path_timing = executor_rest_gate.get("validation_mode") == "WS_FAST_PATH"

                    if fast_path_timing:

                        rest_start_ms = None

                    books_fetched_ms = executor_rest_gate.get("books_fetched_at_ms")

                    executor_decision_ms = (

                        executor_rest_gate.get("decision_at_ms")

                        or pipeline_timing.get("agent_final_decision_at_ms")

                    )

                    if transport_mode == "persistent_websocket":

                        agent_id = record.get("execution_agent_id") or "UNASSIGNED"

                        timing_rows = [

                            {

                                "stage": "Scanner decision → WebSocket send",

                                "start": scanner_decision_utc or "N/A",

                                "end": timestamp_text(scanner_sent_ms),

                                "elapsed": elapsed(scanner_ms, scanner_sent_ms),

                                "result": timing_result("TRANSPORT SEND", scanner_ms, scanner_sent_ms),

                            },

                            {

                                "stage": f"WebSocket send → {agent_id} receive",

                                "start": timestamp_text(scanner_sent_ms),

                                "end": timestamp_text(executor_received_ms),

                                "elapsed": elapsed(scanner_sent_ms, executor_received_ms),

                                "result": timing_result(

                                    "PERSISTENT WEBSOCKET", scanner_sent_ms, executor_received_ms,

                                ),

                            },

                            {

                                "stage": f"{agent_id} receive → ACK",

                                "start": timestamp_text(executor_received_ms),

                                "end": timestamp_text(executor_ack_ms),

                                "elapsed": elapsed(executor_received_ms, executor_ack_ms),

                                "result": timing_result(

                                    "ACKNOWLEDGED", executor_received_ms, executor_ack_ms,

                                ),

                            },

                            {

                                "stage": f"{agent_id} receive → REST check start",

                                "start": timestamp_text(executor_received_ms),

                                "end": timestamp_text(rest_start_ms),

                                "elapsed": elapsed(executor_received_ms, rest_start_ms),

                                "result": timing_result(

                                    "INTERNAL PRE-REST", executor_received_ms, rest_start_ms,

                                ),

                            },

                        ]

                    else:

                        timing_rows = [

                            {

                                "stage": "Scanner decision → execution-agent receive",

                                "start": scanner_decision_utc or "N/A",

                                "end": "N/A",

                                "elapsed": "N/A",

                                "result": "NOT REACHED" if not executor_received_ms else "TRANSPORT",

                            },

                            {

                                "stage": "Execution-agent receive → REST check start",

                                "start": timestamp_text(executor_received_ms),

                                "end": timestamp_text(rest_start_ms),

                                "elapsed": elapsed(executor_received_ms, rest_start_ms),

                                "result": timing_result("INTERNAL PRE-REST", executor_received_ms, rest_start_ms),

                            },

                        ]

                    book_snapshots = sorted(

                        executor_rest_gate.get("book_snapshots", []),

                        key=lambda row: row.get("leg", 0),

                    )

                    for snapshot in book_snapshots:

                        timing_rows.append({

                            "stage": f"REST depth request — Leg {snapshot.get('leg', '?')} {snapshot.get('symbol', '')}".strip(),

                            "start": timestamp_text(snapshot.get("request_started_at_ms")),

                            "end": timestamp_text(snapshot.get("received_at_ms")),

                            "elapsed": number(snapshot.get("round_trip_ms"), 1),

                            "result": "BYBIT DEPTH NETWORK",

                        })

                    timing_rows.append({

                        "stage": "All REST depth requests",

                        "start": timestamp_text(rest_start_ms),

                        "end": timestamp_text(books_fetched_ms),

                        "elapsed": "N/A" if fast_path_timing else number(executor_rest_gate.get("rest_fetch_ms"), 1),

                        "result": "NOT REQUIRED — WS FAST PATH" if fast_path_timing else timing_result("NETWORK TOTAL", rest_start_ms, books_fetched_ms),

                    })

                    gate_legs = sorted(

                        executor_rest_gate.get("legs", []), key=lambda row: row.get("leg", 0)

                    )

                    for leg in gate_legs if not executor_rest_gate.get('rules_started_at_ms') else []:

                        timing_rows.append({

                            "stage": f"Trading-rule cache lookup — Leg {leg.get('leg', '?')} {leg.get('symbol', '')}".strip(),

                            "start": timestamp_text(leg.get("rules_started_at_ms")),

                            "end": timestamp_text(leg.get("rules_received_at_ms")),

                            "elapsed": number(leg.get("rules_lookup_ms"), 1),

                            "result": timing_result(

                                "SHARED STARTUP CACHE",

                                leg.get("rules_started_at_ms"), leg.get("rules_received_at_ms"),

                            ),

                        })

                    rules_ms = executor_rest_gate.get("rest_rules_lookup_ms")

                    local_calc_ms = executor_rest_gate.get("rest_local_calculation_ms")

                    local_calc_start_ms = (

                        float(executor_decision_ms) - float(local_calc_ms)

                        if executor_decision_ms is not None and local_calc_ms is not None else None

                    )

                    timing_rows.extend([

                        {

                            "stage": "All trading-rule cache lookups",

                            "start": timestamp_text(executor_rest_gate.get('rules_started_at_ms', books_fetched_ms)),

                            "end": timestamp_text(executor_rest_gate.get('rules_received_at_ms', local_calc_start_ms)),

                            "elapsed": number(rules_ms, 1),

                            "result": (

                                "CACHE TOTAL" if rules_ms is not None else "NOT REACHED"

                            ),

                        },

                        {

                            "stage": "Local calculation and gate decision",

                            "start": timestamp_text(local_calc_start_ms),

                            "end": timestamp_text(executor_decision_ms),

                            "elapsed": number(local_calc_ms, 1),

                            "result": (

                                executor_gate_status

                                if local_calc_ms is not None and executor_decision_ms is not None

                                else "NOT REACHED"

                            ),

                        },

                        {

                            "stage": "Total scanner decision → REST gate",

                            "start": scanner_decision_utc or "N/A",

                            "end": executor_decision_utc or "N/A",

                            "elapsed": number(scanner_to_executor_ms, 1),

                            "result": (

                                executor_gate_status

                                if scanner_to_executor_ms is not None else "NOT REACHED"

                            ),

                        },

                    ])

                    for event in record.get("execution_events", []):

                        request_ms = event.get("order_requested_at_ms")

                        response_ms = event.get("order_response_at_ms")

                        if request_ms is None and response_ms is None:

                            continue

                        event_name = (

                            f"Leg {event.get('leg')} exchange order"

                            if event.get("event") == "LEG"

                            else f"Backout {event.get('step', '')} exchange order".strip()

                        )

                        timing_rows.append({

                            "stage": event_name,

                            "start": timestamp_text(request_ms),

                            "end": timestamp_text(response_ms),

                            "elapsed": number(event.get("order_round_trip_ms"), 1),

                            "result": event.get("status") or "UNKNOWN",

                        })

                    ui.table(columns=[

                        {"name": "stage", "label": "Timing stage", "field": "stage"},

                        {"name": "start", "label": "Start UTC", "field": "start"},

                        {"name": "end", "label": "End UTC", "field": "end"},

                        {"name": "elapsed", "label": "Elapsed (ms)", "field": "elapsed"},

                        {"name": "result", "label": "Result / category", "field": "result"},

                    ], rows=timing_rows).classes("w-full").props("dense flat wrap-cells")



                    scanner_comparison = record.get("calculations", {}).get(

                        "rest_depth_executable", {}

                    )

                    scanner_comparison_source = "scanner REST"

                    if scanner_comparison.get("profit_percent") is None:

                        scanner_comparison = record.get("calculations", {}).get(

                            "ws_depth20_executable", {}

                        )

                        scanner_comparison_source = "scanner WebSocket depth"

                    scanner_comparison_profit = scanner_comparison.get("profit_percent")

                    executor_comparison_profit = executor_rest_gate.get("profit_percent")

                    if (

                        scanner_comparison_profit is not None

                        and executor_comparison_profit is not None

                    ):

                        profit_change = (

                            float(executor_comparison_profit) - float(scanner_comparison_profit)

                        )

                        if transport_mode == "persistent_websocket":

                            measured_components = {

                                "scanner decision to send": elapsed(scanner_ms, scanner_sent_ms),

                                "WebSocket delivery": elapsed(scanner_sent_ms, executor_received_ms),

                                "agent ACK": elapsed(executor_received_ms, executor_ack_ms),

                                "agent receive to REST start": elapsed(executor_received_ms, rest_start_ms),

                                "REST depth requests": executor_rest_gate.get("rest_fetch_ms"),

                                "trading-rule cache": rules_ms,

                                "local calculation": local_calc_ms,

                            }

                        else:

                            measured_components = {

                                "scanner to execution-agent": elapsed(scanner_ms, executor_received_ms),

                                "execution-agent setup": elapsed(executor_received_ms, rest_start_ms),

                                "REST depth requests": executor_rest_gate.get("rest_fetch_ms"),

                                "trading-rule cache": rules_ms,

                                "local calculation": local_calc_ms,

                            }

                        measured_components = measured_durations(measured_components)

                        dominant_text = "largest internal component unavailable"

                        if measured_components:

                            dominant_name, dominant_ms = max(

                                measured_components.items(), key=lambda pair: pair[1]

                            )

                            dominant_text = (

                                f"largest measured internal component: {dominant_name} "

                                f"{number(dominant_ms, 1)} ms"

                            )

                        ui.label(

                            f"Snapshot comparison: {scanner_comparison_source} "

                            f"{number(scanner_comparison_profit, 6, True)}% → execution-agent REST "

                            f"{number(executor_comparison_profit, 6, True)}% "

                            f"(change {number(profit_change, 6, True)} percentage points) over "

                            f"{number(scanner_to_executor_ms, 1)} ms; {dominant_text}."

                        ).classes("font-mono text-sm font-semibold")

                        ui.label(

                            "Timing identifies where elapsed time occurred. It does not alone prove whether "

                            "the price change came from market movement, network latency or processing delay."

                        ).classes("text-xs text-grey-7")



                calculations = record.get("calculations", {})

                snapshots = record.get("source_snapshots", [])

                calculation_labels = [

                    ("Gate 1 — WS book ticker discovery", "ws_book_ticker_top", None),

                    ("Price cross-check — WS depth top price only (not a gate)",

                     "ws_depth20_level1", "INFORMATIONAL"),

                    ("Gate 2 authoritative — depth-1000 executable", "ws_depth20_executable", None),

                    ("Gate 2 decision — final scanner calculation (pre-handoff)", "final", None),

                ]

                calculation_rows = []

                gate2_decision = str(

                    record.get("gate2_decision") or summary_row.get("decision") or ""

                ).upper()

                for label, key, fixed_result in calculation_labels:

                    item = calculations.get(key, {})

                    legs = item.get("legs", [])

                    integrity_errors = calculation_integrity_errors(

                        item, summary_row.get("starting_amount")

                    )



                    if integrity_errors:

                        stage_result = "AUDIT SNAPSHOT INCONSISTENT"

                    elif key == "ws_book_ticker_top":

                        stage_result = (

                            "PRICE SIGNAL PASS" if top_pass else "PRICE SIGNAL FAIL"

                        )

                    elif fixed_result:

                        stage_result = fixed_result

                    elif key == "ws_depth20_executable":

                        stage_result = ws_display_result

                    elif key == "final":

                        if gate2_decision in {"PASS", "EXECUTE_WS_FAST_PATH"}:

                            stage_result = "PASS — FAST PATH"

                        elif gate2_decision == "EXECUTOR_REST_PENDING":

                            stage_result = "INCONCLUSIVE → GATE 3 FALLBACK" if ws_refresh_timeout else "FAIL → GATE 3 FALLBACK"

                        elif gate2_decision == "DROP_SOURCE_UNHEALTHY":

                            stage_result = "DROP — SOURCE INTEGRITY"

                        else:

                            stage_result = gate2_decision or "N/A"

                    else:

                        stage_result = "N/A"



                    def flow_value(index, direction):

                        if index >= len(legs):

                            return "N/A"

                        quantity = legs[index].get(f"{direction}_quantity")

                        asset = legs[index].get(f"{direction}_asset") or ""

                        return (f"{number(quantity)} {asset}" if quantity is not None else "N/A")



                    calculation_rows.append({

                        "stage": label,

                        "result": stage_result,

                        "leg1_input": flow_value(0, "input"),

                        "leg1_output": flow_value(0, "output"),

                        "leg2_input": flow_value(1, "input"),

                        "leg2_output": flow_value(1, "output"),

                        "leg3_input": flow_value(2, "input"),

                        "leg3_output": flow_value(2, "output"),

                        "final": ("N/A" if integrity_errors else number(item.get("final_amount"))

                                  if item.get("final_amount") is not None else "N/A"),

                        "net": ("N/A" if integrity_errors else number(item.get("net_profit"), 8, True)

                                if item.get("net_profit") is not None else "N/A"),

                        "profit": ("N/A" if integrity_errors else f"{number(item.get('profit_percent'), 6, True)}%"

                                   if item.get("profit_percent") is not None else "N/A"),

                    })

                executor_gate_legs = executor_rest_gate.get("legs", [])

                if executor_gate_legs:

                    route_assets = []

                    for leg_no in (1, 2, 3):

                        reference_leg = final_by_leg.get(leg_no, {}) or ws_by_leg.get(leg_no, {})

                        route_assets.append((

                            reference_leg.get("asset_in", ""),

                            reference_leg.get("asset_out", ""),

                        ))

                    starting_amount = summary_row.get("starting_amount")

                    gate_flow_legs = []

                    gate_flows = rest_leg_display_flows(executor_gate_legs, starting_amount)

                    for index, leg in enumerate(executor_gate_legs):

                        input_asset, output_asset = route_assets[index] if index < len(route_assets) else ("", "")

                        output_quantity = gate_flows[index]["output"]

                        gate_flow_legs.append({

                            "input_quantity": gate_flows[index]["input"],

                            "input_asset": input_asset,

                            "output_quantity": output_quantity,

                            "output_asset": leg.get("output_asset") or output_asset,

                        })

                    gate_final = executor_rest_gate.get("final_amount")

                    gate_net = None

                    if gate_final is not None and starting_amount is not None:

                        gate_net = float(gate_final) - float(starting_amount)



                    def gate_flow_value(index, direction):

                        if index >= len(gate_flow_legs):

                            return "N/A"

                        value = gate_flow_legs[index].get(f"{direction}_quantity")

                        asset = gate_flow_legs[index].get(f"{direction}_asset") or ""

                        return f"{number(value)} {asset}" if value is not None else "N/A"



                    calculation_rows.append({

                        "stage": "Gate 3 — execution-agent REST re-evaluation",

                        "result": str(executor_rest_gate.get("status") or "N/A").upper(),

                        "leg1_input": gate_flow_value(0, "input"),

                        "leg1_output": gate_flow_value(0, "output"),

                        "leg2_input": gate_flow_value(1, "input"),

                        "leg2_output": gate_flow_value(1, "output"),

                        "leg3_input": gate_flow_value(2, "input"),

                        "leg3_output": gate_flow_value(2, "output"),

                        "final": number(gate_final),

                        "net": number(gate_net, 8, True),

                        "profit": (

                            f"{number(executor_rest_gate.get('profit_percent'), 6, True)}%"

                            if executor_rest_gate.get("profit_percent") is not None else "N/A"

                        ),

                    })

                actual_leg_events = sorted(

                    (

                        event for event in record.get("execution_events", [])

                        if event.get("event") == "LEG" and event.get("status") == "FILLED"

                    ),

                    key=lambda event: int(event.get("leg") or 0),

                )

                if actual_complete and len(actual_leg_events) == 3:

                    actual_flows = []

                    next_actual_input = starting_amount

                    next_actual_asset = record.get("base_currency") or "USDT"

                    for event in actual_leg_events:

                        output = event.get("output", {}) or {}

                        output_quantity = output.get("quantity")

                        output_asset = output.get("asset") or ""

                        actual_flows.append({

                            "input_quantity": next_actual_input,

                            "input_asset": next_actual_asset,

                            "output_quantity": output_quantity,

                            "output_asset": output_asset,

                        })

                        next_actual_input = output_quantity

                        next_actual_asset = output_asset



                    def actual_flow_value(index, direction):

                        value = actual_flows[index].get(f"{direction}_quantity")

                        asset = actual_flows[index].get(f"{direction}_asset") or ""

                        return f"{number(value)} {asset}" if value is not None else "N/A"



                    calculation_rows.append({

                        "stage": "Actual exchange execution (filled orders)",

                        "result": "FILLED",

                        "leg1_input": actual_flow_value(0, "input"),

                        "leg1_output": actual_flow_value(0, "output"),

                        "leg2_input": actual_flow_value(1, "input"),

                        "leg2_output": actual_flow_value(1, "output"),

                        "leg3_input": actual_flow_value(2, "input"),

                        "leg3_output": actual_flow_value(2, "output"),

                        "final": number(actual_final),

                        "net": number(actual_net, 8, True),

                        "profit": f"{number(actual_profit_percent, 6, True)}%",

                    })

                if calculations:

                    ui.label("Profit calculation reconciliation").classes("font-semibold mt-3")

                    ui.label(

                        "Calculation audit only. The final trade/execution outcome is the red or green status above."

                    ).classes("text-xs text-grey-7")

                    ui.table(columns=[

                        {"name": "stage", "label": "Stage", "field": "stage"},

                        {"name": "result", "label": "Result", "field": "result"},

                        {"name": "leg1_input", "label": "Leg 1 input", "field": "leg1_input"},

                        {"name": "leg1_output", "label": "Leg 1 output", "field": "leg1_output"},

                        {"name": "leg2_input", "label": "Leg 2 input", "field": "leg2_input"},

                        {"name": "leg2_output", "label": "Leg 2 output", "field": "leg2_output"},

                        {"name": "leg3_input", "label": "Leg 3 input", "field": "leg3_input"},

                        {"name": "leg3_output", "label": "Leg 3 output", "field": "leg3_output"},

                        {"name": "final", "label": "Final USDT", "field": "final"},

                        {"name": "net", "label": "Net USDT", "field": "net"},

                        {"name": "profit", "label": "Net %", "field": "profit"},

                    ], rows=calculation_rows).classes("w-full").props("dense flat wrap-cells")



                execution_events = record.get("execution_events", [])

                if execution_events:

                    execution_rows = []

                    last_backout_output = None

                    last_backout_asset = None

                    last_backout_status = None

                    for event in execution_events:

                        event_type = str(event.get("event") or "ORDER")

                        output = event.get("output", {}) or {}

                        commissions = event.get("commissions", {}) or {}

                        commission_text = ", ".join(

                            f"{number(value)} {asset}" for asset, value in commissions.items()

                        ) or "0 / none recorded"

                        input_asset = event.get("asset_in") or event.get("available_input_asset") or ""

                        output_asset = event.get("asset_out") or output.get("asset") or ""

                        if event_type == "LEG":

                            action = f"Leg {event.get('leg', '?')}"

                        else:

                            action = f"Backout {event.get('step', '')}".strip()

                        execution_rows.append({

                            "action": action,

                            "conversion": f"{input_asset} → {output_asset}".strip(" →"),

                            "symbol": event.get("symbol") or "N/A",

                            "side": event.get("side") or ("REVERSAL" if event_type == "BACKOUT" else "N/A"),

                            "requested_utc": utc_from_milliseconds(event.get("order_requested_at_ms")),

                            "responded_utc": utc_from_milliseconds(event.get("order_response_at_ms")),

                            "round_trip_ms": number(event.get("order_round_trip_ms"), 1),

                            "submitted_qty": number(event.get("submitted_order_quantity")),

                            "limit_price": number(event.get("submitted_limit_price")),

                            "executed_base": number(event.get("actual_executed_base_quantity")),

                            "executed_quote": number(event.get("actual_cumulative_quote_quantity")),

                            "output": (

                                f"{number(output.get('quantity'))} {output_asset}"

                                if output.get("quantity") is not None else "N/A"

                            ),

                            "commissions": commission_text,

                            "status": event.get("status") or "UNKNOWN",

                        })

                        if event_type == "BACKOUT" and output.get("quantity") is not None:

                            last_backout_output = float(output["quantity"])

                            last_backout_asset = output_asset

                            last_backout_status = event.get("status")

                    ui.label("Gate 4 — actual order execution · exchange results").classes(

                        "font-semibold mt-3"

                    )

                    ui.label(

                        "Facts from submitted orders. These values replace projected profit when determining the actual outcome."

                    ).classes("text-xs text-grey-7")

                    ui.table(columns=[

                        {"name": "action", "label": "Action", "field": "action"},

                        {"name": "conversion", "label": "Conversion", "field": "conversion"},

                        {"name": "symbol", "label": "Symbol", "field": "symbol"},

                        {"name": "side", "label": "BUY / SELL", "field": "side"},

                        {"name": "requested_utc", "label": "Order request UTC", "field": "requested_utc"},

                        {"name": "responded_utc", "label": "Exchange response UTC", "field": "responded_utc"},

                        {"name": "round_trip_ms", "label": "RTT ms", "field": "round_trip_ms"},

                        {"name": "submitted_qty", "label": "Submitted qty", "field": "submitted_qty"},

                        {"name": "limit_price", "label": "Limit price", "field": "limit_price"},

                        {"name": "executed_base", "label": "Base filled", "field": "executed_base"},

                        {"name": "executed_quote", "label": "Quote value", "field": "executed_quote"},

                        {"name": "output", "label": "Actual output", "field": "output"},

                        {"name": "commissions", "label": "Commission", "field": "commissions"},

                        {"name": "status", "label": "Result", "field": "status"},

                    ], rows=execution_rows).classes("w-full").props("dense flat wrap-cells")



                    if last_backout_output is not None:

                        input_dust = 0.0

                        if executor_gate_legs:

                            try:

                                input_dust = float(executor_gate_legs[0].get("input_dust") or 0.0)

                            except (TypeError, ValueError):

                                input_dust = 0.0

                        start_value = summary_row.get("starting_amount")

                        base_asset = record.get("base_currency") or "USDT"

                        restored = last_backout_output + input_dust

                        if (

                            last_backout_status == "FILLED"

                            and last_backout_asset == base_asset

                            and start_value is not None

                            and float(start_value) != 0

                        ):

                            realised_net = restored - float(start_value)

                            realised_percent = realised_net / float(start_value) * 100.0

                            ui.label(

                                f"Backout reconciliation: {number(last_backout_output)} {base_asset} proceeds + "

                                f"{number(input_dust)} {base_asset} unspent dust = {number(restored)} {base_asset} restored · "

                                f"Actual net {number(realised_net, 8, True)} {base_asset} "

                                f"({number(realised_percent, 6, True)}%)."

                            ).classes("font-mono text-sm font-semibold text-negative")

                        else:

                            ui.label(

                                f"Recovery incomplete: latest confirmed holding is "

                                f"{number(last_backout_output)} {last_backout_asset or 'UNKNOWN'}; "

                                f"base {base_asset} has not been proven restored. Actual P&L is N/A."

                            ).classes("font-mono text-sm font-semibold text-negative")

                elif orders_submitted:

                    ui.label("Gate 4 — actual order execution · exchange results").classes(

                        "font-semibold mt-3"

                    )

                    ui.label(

                        "AUDIT WARNING — orders were reported, but their leg records are unavailable."

                    ).classes("text-negative text-sm")



                book_ticker_legs = record.get("top_of_book", {}).get("legs", [])

                if book_ticker_legs:

                    ticker_snapshot_by_leg = {

                        row.get("leg"): row for row in snapshots

                        if row.get("source") == "WS_BOOK_TICKER"

                    }

                    ticker_rows = []

                    for leg in book_ticker_legs:

                        required = float(leg.get("required_base_quantity") or 0.0)

                        available = float(leg.get("available_base_quantity") or 0.0)

                        coverage = (available / required * 100.0) if required > 0 else None

                        side = str(leg.get("side", ""))

                        base_asset = (

                            leg.get("asset_out") if side == "BUY" else leg.get("asset_in")

                        )

                        price_unit = market_price_unit(

                            leg.get("asset_in"), leg.get("asset_out"), side,

                        )

                        snapshot = ticker_snapshot_by_leg.get(leg.get("leg"), {})

                        ticker_rows.append({

                            "leg": leg.get("leg"),

                            "route": f"{leg.get('asset_in', '')} → {leg.get('asset_out', '')}",

                            "symbol": leg.get("symbol", ""),

                            "side": side,

                            "input": f"{number(leg.get('input_quantity'))} {leg.get('asset_in', '')}",

                            "price": format_market_value(leg.get("price"), price_unit),

                            "available": f"{number(available, 8)} {base_asset}",

                            "required": f"{number(required, 8)} {base_asset}",

                            "order_qty": (

                                f"{number(leg.get('rounded_order_quantity'), 8)} {base_asset}"

                                if leg.get("rounded_order_quantity") is not None else "N/A"

                            ),

                            "input_dust": (

                                f"{number(leg.get('input_dust'), 8)} {leg.get('asset_in', '')}"

                                if leg.get("input_dust") is not None else "N/A"

                            ),

                            "coverage": (f"{coverage:.2f}%" if coverage is not None else "N/A"),

                            "quantity": (

                                "PASS" if leg.get("quantity_sufficient_at_level_one") else "FAIL"

                            ),

                            "age": (

                                f"{snapshot.get('book_age_ms_at_candidate')} ms"

                                if snapshot.get("book_age_ms_at_candidate") is not None else "N/A"

                            ),

                        })

                    ui.label(

                        "WebSocket book-ticker discovery · top bid/ask only (not multi-level depth)"

                    ).classes("font-semibold mt-3")

                    ui.table(columns=[

                        {"name": "leg", "label": "Leg", "field": "leg"},

                        {"name": "route", "label": "Conversion", "field": "route"},

                        {"name": "symbol", "label": "Symbol", "field": "symbol"},

                        {"name": "side", "label": "Side", "field": "side"},

                        {"name": "input", "label": "Input", "field": "input"},

                        {"name": "price", "label": "Top price", "field": "price"},

                        {"name": "available", "label": "Top qty available", "field": "available"},

                        {"name": "required", "label": "Qty required", "field": "required"},

                        {"name": "order_qty", "label": "Rounded order qty", "field": "order_qty"},

                        {"name": "input_dust", "label": "Input dust", "field": "input_dust"},

                        {"name": "coverage", "label": "% covered", "field": "coverage"},

                        {"name": "quantity", "label": "Top qty check", "field": "quantity"},

                        {"name": "age", "label": "Age at discovery", "field": "age"},

                    ], rows=ticker_rows).classes("w-full").props("dense flat wrap-cells")



                    rest_age_by_leg = {

                        index: age for index, age in enumerate(

                            execution_rest_evidence.get("book_ages_ms", []) or [], 1

                        )

                    }

                    rest_rows = []

                    rest_flows = dict(zip(

                        (leg.get("leg", index + 1) for index, leg in enumerate(executor_gate_legs)),

                        rest_leg_display_flows(executor_gate_legs, summary_row.get("starting_amount")),

                    ))

                    for ticker_row in ticker_rows:

                        leg_no = ticker_row["leg"]

                        rest_leg = rest_by_leg.get(leg_no, {})

                        reference_leg = final_by_leg.get(leg_no, {}) or ws_by_leg.get(leg_no, {})

                        asset_in = reference_leg.get("asset_in") or ticker_row["route"].split(" → ")[0]

                        asset_out = reference_leg.get("asset_out") or ticker_row["route"].split(" → ")[-1]

                        rest_side = rest_leg.get("side") or ticker_row["side"]

                        price_unit = market_price_unit(asset_in, asset_out, rest_side)

                        display_flow = rest_flows.get(leg_no, {})

                        rest_input = display_flow.get("input")

                        available = rest_leg.get("available_input_qty", rest_leg.get("available_input"))

                        # RC33 persists this explicitly. Older execution records

                        # still retain the chained REST input, which is exactly

                        # the required input quantity used by the gate.

                        required = display_flow.get("required")

                        coverage = rest_leg.get("quantity_coverage_percent")

                        if coverage is None and available is not None and required not in (None, 0):

                            coverage = 100.0 * float(available) / float(required)

                        qty_filled = rest_leg.get("qty_filled")

                        if qty_filled is None and available is not None and required is not None:

                            qty_filled = float(available) >= float(required)

                        explicit_leg_result = str(rest_leg.get("result") or "").upper()

                        if explicit_leg_result:

                            leg_result = canonical_leg_result(rest_leg)

                        elif rest_leg and qty_filled is True and rest_leg.get("output_after_fee") is not None:

                            leg_result = "PASS"

                        elif rest_leg and qty_filled is False:

                            leg_result = "FAIL"

                        else:

                            leg_result = "N/A"

                        rest_rows.append({

                            "leg": leg_no,

                            "route": f"{asset_in} → {asset_out}",

                            "symbol": rest_leg.get("symbol") or ticker_row["symbol"],

                            "side": rest_side,

                            "input": (

                                f"{number(rest_input)} {asset_in}" if rest_input is not None else "N/A"

                            ),

                            "price": format_market_value(

                                rest_leg.get("best_price") or rest_leg.get("weighted_price"),

                                price_unit,

                            ),

                            "available": (

                                f"{number(available, 8)} {asset_in}" if available is not None else "N/A"

                            ),

                            "required": (

                                f"{number(required, 8)} {asset_in}" if required is not None else "N/A"

                            ),

                            "order_qty": (

                                f"{number(rest_leg.get('rounded_order_qty'), 8)} "

                                f"{asset_out if rest_side == 'BUY' else asset_in}"

                                if rest_leg.get("rounded_order_qty") is not None else "N/A"

                            ),

                            "input_dust": (

                                f"{number(rest_leg.get('input_dust'), 8)} {asset_in}"

                                if rest_leg.get("input_dust") is not None else "N/A"

                            ),

                            "coverage": f"{float(coverage):.2f}%" if coverage is not None else "N/A",

                            "quantity": (

                                "PASS" if qty_filled is True else "FAIL" if qty_filled is False else "N/A"

                            ),

                            "result": leg_result,

                            "age": (

                                f"{number(rest_age_by_leg.get(leg_no), 0)} ms"

                                if rest_age_by_leg.get(leg_no) is not None else "N/A"

                            ),

                        })

                    ui.label(

                        "Execution-agent REST depth · authoritative pre-order snapshot"

                    ).classes("font-semibold mt-3")

                    ui.table(columns=[

                        {"name": "leg", "label": "Leg", "field": "leg"},

                        {"name": "route", "label": "Conversion", "field": "route"},

                        {"name": "symbol", "label": "Symbol", "field": "symbol"},

                        {"name": "side", "label": "Side", "field": "side"},

                        {"name": "input", "label": "Input", "field": "input"},

                        {"name": "price", "label": "REST best price", "field": "price"},

                        {"name": "available", "label": "REST qty available", "field": "available"},

                        {"name": "required", "label": "Qty required", "field": "required"},

                        {"name": "order_qty", "label": "Rounded order qty", "field": "order_qty"},

                        {"name": "input_dust", "label": "Input dust", "field": "input_dust"},

                        {"name": "coverage", "label": "% covered", "field": "coverage"},

                        {"name": "quantity", "label": "REST qty check", "field": "quantity"},

                        {"name": "result", "label": "REST leg result", "field": "result"},

                        {"name": "age", "label": "Age at execution gate", "field": "age"},

                    ], rows=rest_rows).classes("w-full").props("dense flat wrap-cells")



                    divergence_rows = market_data_divergence_rows(record)

                    ticker_by_leg = {row["leg"]: row for row in ticker_rows}

                    for divergence in divergence_rows:

                        ticker_row = ticker_by_leg.get(divergence.get("leg"), {})

                        route_parts = ticker_row.get("route", " → ").split(" → ")

                        asset_in = route_parts[0] if route_parts else ""

                        asset_out = route_parts[-1] if route_parts else ""

                        side = ticker_row.get("side", "")

                        price_unit = market_price_unit(asset_in, asset_out, side)

                        base_asset = asset_out if side == "BUY" else asset_in

                        for field in (

                            "book_price", "ws_price", "rest_price", "rest_worst_price",

                            "rest_effective_price",

                        ):

                            divergence[field] = format_market_value(

                                divergence.get(field), price_unit,

                            )

                        for field in ("book_available_qty", "book_required_qty"):

                            divergence[field] = format_market_value(

                                divergence.get(field), base_asset,

                            )

                        for field in (

                            "ws_available_qty", "ws_required_qty", "rest_required_qty",

                            "rest_buffered_required_qty", "rest_available_qty",

                            "rest_consumed_qty",

                        ):

                            divergence[field] = format_market_value(

                                divergence.get(field), asset_in,

                            )

                        divergence["rest_output_after_fee"] = format_market_value(

                            divergence.get("rest_output_after_fee"), asset_out,

                        )

                    ui.label("Book ticker → WebSocket screener → Execution-agent REST comparison").classes(

                        "font-semibold mt-3"

                    )

                    ui.label(

                        "Each source is an independent snapshot. Age/update-ID differences prove divergence, "

                        "but do not by themselves prove whether orders were cancelled, filled, or delayed in transit."

                    ).classes("text-xs text-grey-7")

                    ui.table(columns=[

                        {"name": "leg", "label": "Leg", "field": "leg"},

                        {"name": "symbol", "label": "Symbol", "field": "symbol"},

                        {"name": "book_price", "label": "Book price", "field": "book_price"},

                        {"name": "book_available_qty", "label": "Book qty", "field": "book_available_qty"},

                        {"name": "book_required_qty", "label": "Required qty", "field": "book_required_qty"},

                        {"name": "book_qty_check", "label": "Book qty check", "field": "book_qty_check"},

                        {"name": "book_age_ms", "label": "Book age ms", "field": "book_age_ms"},

                        {"name": "ws_price", "label": "WS depth price", "field": "ws_price"},

                        {"name": "ws_available_qty", "label": "WS depth qty", "field": "ws_available_qty"},

                        {"name": "ws_result", "label": "WS result", "field": "ws_result"},

                        {"name": "ws_age_ms", "label": "WS age ms", "field": "ws_age_ms"},

                        {"name": "book_to_ws_gap_ms", "label": "Snapshot gap ms", "field": "book_to_ws_gap_ms"},

                        {"name": "book_to_ws_price_change_percent", "label": "Book → WS %", "field": "book_to_ws_price_change_percent"},

                        {"name": "rest_price", "label": "Execution REST best", "field": "rest_price"},

                        {"name": "rest_worst_price", "label": "Execution REST worst", "field": "rest_worst_price"},

                        {"name": "rest_effective_price", "label": "Execution REST effective", "field": "rest_effective_price"},

                        {"name": "ws_to_rest_price_change_percent", "label": "WS → REST %", "field": "ws_to_rest_price_change_percent"},

                        {"name": "rest_required_qty", "label": "REST required qty", "field": "rest_required_qty"},

                        {"name": "rest_buffered_required_qty", "label": "REST + buffer qty", "field": "rest_buffered_required_qty"},

                        {"name": "rest_available_qty", "label": "REST available qty", "field": "rest_available_qty"},

                        {"name": "rest_qty_coverage_percent", "label": "REST coverage %", "field": "rest_qty_coverage_percent"},

                        {"name": "rest_output_after_fee", "label": "REST output after fee", "field": "rest_output_after_fee"},

                        {"name": "rest_result", "label": "Execution REST result", "field": "rest_result"},

                        {"name": "rest_reason", "label": "Execution REST reason", "field": "rest_reason"},

                        {"name": "rest_rtt_ms", "label": "Execution REST RTT ms", "field": "rest_rtt_ms"},

                        {"name": "finding", "label": "Finding", "field": "finding"},

                        {"name": "cause", "label": "What this proves", "field": "cause"},

                    ], rows=divergence_rows).classes("w-full").props("dense flat wrap-cells")



                timeline = record.get("timeline", {})

                connection = record.get("ws_connection_context", {})

                ui.label(

                    f"Candidate UTC: {timeline.get('candidate_created_at_utc') or record.get('timestamp', 'N/A')} · "

                    f"Decision UTC: {timeline.get('final_decision_at_utc') or record.get('timestamp', 'N/A')} · "

                    f"Decision time: {number(timeline.get('candidate_to_final_decision_ms'), 2)} ms · "

                    f"WS connection: {connection.get('state', 'N/A')} generation "

                    f"{connection.get('connection_generation', 'N/A')} · "

                    f"Candidate during recovery: "

                    f"{'YES' if connection.get('candidate_during_recovery') else 'NO'}"

                ).classes("text-xs font-mono")



                ws_depth_snapshot_by_leg = {

                    row.get("leg"): row for row in snapshots

                    if row.get("source") == "WS_DEPTH20"

                }

                if ws_depth_snapshot_by_leg:

                    ws_book_rows = []

                    for leg_no in (1, 2, 3):

                        snapshot = ws_depth_snapshot_by_leg.get(leg_no, {})

                        ws_book_rows.append({

                            "leg": leg_no,

                            "symbol": snapshot.get("symbol", ws_by_leg.get(leg_no, {}).get("symbol", "")),

                            "source": "WS_DEPTH1000",

                            "book_time": snapshot.get("local_received_at_utc") or "N/A",

                            "screening_age": snapshot.get("book_age_ms_at_candidate", "N/A"),

                            "role": ("INFORMATIONAL — NO REST DEPENDENCY" if gate2_inconclusive_evidence(record)[0] else "FAST-PATH VALIDATION" if record.get('rest_execution_gate', {}).get('validation_mode') == 'WS_FAST_PATH' else "SCREENING / REST LINEAGE"),

                        })

                    ui.label("WebSocket order books — Gate 2 evidence").classes(

                        "font-semibold mt-3"

                    )

                    ui.table(columns=[

                        {"name": "leg", "label": "Leg", "field": "leg"},

                        {"name": "symbol", "label": "Symbol", "field": "symbol"},

                        {"name": "source", "label": "Source", "field": "source"},

                        {"name": "book_time", "label": "Order-book received UTC", "field": "book_time"},

                        {"name": "screening_age", "label": "Age at screening (ms)", "field": "screening_age"},

                        {"name": "role", "label": "Execution role", "field": "role"},

                    ], rows=ws_book_rows).classes("w-full").props("dense flat wrap-cells")



                scanner_handoff_snapshot_by_leg = {

                    row.get("leg"): row for row in snapshots

                    if row.get("source") == gate_source

                }

                if handoff_ages and scanner_handoff_snapshot_by_leg:

                    oldest_age = max(handoff_ages)

                    handoff_freshness_rows = []

                    for leg_no in (1, 2, 3):

                        snapshot = scanner_handoff_snapshot_by_leg.get(leg_no, {})

                        handoff_age = handoff_ages[leg_no - 1] if len(handoff_ages) >= leg_no else None

                        advisory_reasons = []

                        if handoff_age is not None and handoff_age > scanner_age_reference:

                            advisory_reasons.append(

                                f"age exceeds {scanner_age_reference} ms reference"

                            )

                        if (age_skew is not None and age_skew > scanner_skew_reference

                                and handoff_age == oldest_age):

                            advisory_reasons.append(

                                f"oldest book makes skew exceed {scanner_skew_reference} ms reference"

                            )

                        handoff_freshness_rows.append({

                            "leg": leg_no,

                            "symbol": snapshot.get("symbol", ws_by_leg.get(leg_no, {}).get("symbol", "")),

                            "source": gate_source,

                            "book_time": snapshot.get("local_received_at_utc") or "N/A",

                            "screening_age": snapshot.get("book_age_ms_at_candidate", "N/A"),

                            "handoff_age": handoff_age if handoff_age is not None else "N/A",

                            "limit": scanner_age_reference,

                            "result": "ADVISORY" if advisory_reasons else "CURRENT",

                            "reason": "; ".join(advisory_reasons) or "within reference age",

                        })

                    ui.label("Scanner order books at handoff — informational only").classes("font-semibold mt-3")

                    ui.label(

                        f"Reference only: age {scanner_age_reference} ms, skew "

                        f"{scanner_skew_reference} ms. These values never block handoff."

                    ).classes("text-xs text-grey-7")

                    ui.table(columns=[

                        {"name": "leg", "label": "Leg", "field": "leg"},

                        {"name": "symbol", "label": "Symbol", "field": "symbol"},

                        {"name": "source", "label": "Source", "field": "source"},

                        {"name": "book_time", "label": "Order-book received UTC", "field": "book_time"},

                        {"name": "screening_age", "label": "Age at screening (ms)", "field": "screening_age"},

                        {"name": "handoff_age", "label": "Handoff age (ms)", "field": "handoff_age"},

                        {"name": "limit", "label": "Reference age (ms)", "field": "limit"},

                        {"name": "result", "label": "Result", "field": "result"},

                        {"name": "reason", "label": "Exact reason", "field": "reason"},

                    ], rows=handoff_freshness_rows).classes("w-full").props("dense flat wrap-cells")



                executor_snapshots = executor_rest_gate.get("book_snapshots", [])

                if executor_snapshots:

                    executor_age_by_leg = {

                        index: value for index, value in enumerate(executor_gate_ages, 1)

                    }

                    executor_gate_rows = []

                    for snapshot in executor_snapshots:

                        age = executor_age_by_leg.get(snapshot.get("leg"))

                        reasons = []

                        if age is not None and age > max_age_limit:

                            reasons.append(f"age {age} ms exceeds {max_age_limit} ms")

                        if (executor_rest_gate.get("book_skew_ms") is not None

                                and float(executor_rest_gate["book_skew_ms"]) > skew_limit):

                            reasons.append(

                                f"three-book skew {executor_rest_gate['book_skew_ms']} ms exceeds {skew_limit} ms"

                            )

                        executor_gate_rows.append({

                            "leg": snapshot.get("leg"), "symbol": snapshot.get("symbol"),

                            "source": snapshot.get("source"),

                            "book_time": snapshot.get("received_at_utc"),

                            "age": age if age is not None else "N/A",

                            "limit": max_age_limit,

                            "result": "FAIL" if reasons else "PASS",

                            "reason": "; ".join(reasons) or "fresh for execution",

                        })

                    ui.label("Execution-agent Gate-3 REST order books — fallback re-evaluation").classes(

                        "font-semibold mt-3"

                    )

                    ui.table(columns=[

                        {"name": "leg", "label": "Leg", "field": "leg"},

                        {"name": "symbol", "label": "Symbol", "field": "symbol"},

                        {"name": "source", "label": "Source", "field": "source"},

                        {"name": "book_time", "label": "Order-book received UTC", "field": "book_time"},

                        {"name": "age", "label": "Execution-gate age (ms)", "field": "age"},

                        {"name": "limit", "label": "Max allowed (ms)", "field": "limit"},

                        {"name": "result", "label": "Result", "field": "result"},

                        {"name": "reason", "label": "Exact reason", "field": "reason"},

                    ], rows=executor_gate_rows).classes("w-full").props("dense flat wrap-cells")

                else:

                    ui.label("Execution-agent Gate-3 REST order books — fallback re-evaluation").classes(

                        "font-semibold mt-3"

                    )

                    ui.label(

                        "BYPASSED — healthy Gate-2 WS fast path passed; no REST request was required."

                        if fast_path else

                        "NOT STARTED — no execution-agent Gate-3 REST record yet."

                    ).classes(

                        "text-grey-7 text-sm"

                    )



                progressive_attempts = executor_rest_gate.get("progressive_attempts", []) or []

                if progressive_attempts:

                    attempt_rows = []

                    for attempt_no, attempt in enumerate(progressive_attempts, 1):

                        lineage = attempt.get("lineage", []) or []

                        attempt_rows.append({

                            "attempt": attempt_no,

                            "stage": attempt.get("status"),

                            "depth": attempt.get("depth"),

                            "weight": attempt.get("request_weight"),

                            "lineage": ", ".join(

                                f"{row.get('symbol')}: WS {row.get('gate2_update_id') if row.get('gate2_update_id') is not None else 'N/A'} → "

                                f"REST {row.get('rest_last_update_id') if row.get('rest_last_update_id') is not None else 'N/A'} {row.get('result')}"

                                + (f" [Bybit seq WS {row.get('gate2_sequence')} to REST {row.get('rest_sequence')}]" if row.get('lineage_method')=='BYBIT_SEQ' else '')

                                for row in lineage

                            ) or "N/A",

                            "result": attempt.get("result") or "EVALUATED",

                        })

                    ui.label("Gate-3 progressive REST stages and frozen-lineage comparison").classes(

                        "font-semibold mt-3"

                    )

                    ui.label(

                        f"Total request weight: {executor_rest_gate.get('rest_request_weight', 0)} · "

                        f"Terminal reason: {executor_rest_gate.get('terminal_reason_code') or 'N/A'}"

                    ).classes("text-xs text-grey-7")

                    ui.table(columns=[

                        {"name": "attempt", "label": "Attempt", "field": "attempt"},

                        {"name": "stage", "label": "Stage status", "field": "stage"},

                        {"name": "depth", "label": "Depth", "field": "depth"},

                        {"name": "weight", "label": "Request weight", "field": "weight"},

                        {"name": "lineage", "label": "Gate-2 WS → REST update IDs", "field": "lineage"},

                        {"name": "result", "label": "Stage result", "field": "result"},

                    ], rows=attempt_rows).classes("w-full").props("dense flat wrap-cells")



                if snapshots:

                    with ui.expansion("Market-data snapshot IDs and ages", icon="schedule").classes("w-full"):

                        snapshot_rows = [{

                            **row,

                            "freshness_status": (

                                "STALE / ADVISORY"

                                if row.get("stale_at_candidate") is True else

                                "WITHIN REFERENCE"

                                if row.get("stale_at_candidate") is False else

                                "NOT MEASURED"

                            ),

                        } for row in snapshots]

                        ui.table(columns=[

                            {"name": "source", "label": "Source", "field": "source"},

                            {"name": "leg", "label": "Leg", "field": "leg"},

                            {"name": "symbol", "label": "Symbol", "field": "symbol"},

                            {"name": "source_update_id", "label": "Update ID", "field": "source_update_id"},

                            {"name": "exchange_event_at_utc", "label": "Exchange UTC", "field": "exchange_event_at_utc"},

                            {"name": "local_received_at_utc", "label": "Order-book received UTC", "field": "local_received_at_utc"},

                            {"name": "book_age_ms_at_candidate", "label": "Age at screening (ms)", "field": "book_age_ms_at_candidate"},

                            {"name": "freshness_reference_ms", "label": "Reference age (ms)", "field": "freshness_reference_ms"},

                            {"name": "freshness_status", "label": "Freshness advisory", "field": "freshness_status"},

                            {"name": "connection_generation", "label": "WS gen", "field": "connection_generation"},

                        ], rows=snapshot_rows).classes("w-full").props("dense flat wrap-cells")



            comparison_rows = []

            for leg_no in (1, 2, 3):

                ws_leg = ws_by_leg.get(leg_no, {})

                final_leg = final_by_leg.get(leg_no, {})

                rest_leg = rest_by_leg.get(leg_no, {})

                asset_in = final_leg.get("asset_in") or ws_leg.get("asset_in") or rest_leg.get("asset_in", "")

                asset_out = final_leg.get("asset_out") or ws_leg.get("asset_out") or rest_leg.get("asset_out", "")

                price_unit = comparison_market_price_unit(final_leg, ws_leg, rest_leg)

                comparison_rows.append({

                    "leg": leg_no,

                    "route": f"{asset_in} → {asset_out}",

                    "ws_result": canonical_leg_result(ws_leg),

                    "ws_fill": fulfilled(ws_leg),

                    "ws_prices": price_range(ws_leg, price_unit),

                    "rest_result": (canonical_leg_result(rest_leg) if rest_evaluated else "NOT_EVALUATED"),

                    "rest_fill": (fulfilled(rest_leg) if rest_evaluated else "N/A"),

                    "rest_prices": (price_range(rest_leg, price_unit) if rest_evaluated else "N/A"),

                })

            ui.table(columns=[

                {"name": "leg", "label": "Leg", "field": "leg"},

                {"name": "route", "label": "Conversion", "field": "route"},

                {"name": "ws_result", "label": "WebSocket", "field": "ws_result"},

                {"name": "ws_fill", "label": "WS qty filled", "field": "ws_fill"},

                {"name": "ws_prices", "label": "WS best → worst", "field": "ws_prices"},

                {"name": "rest_result", "label": "Execution REST", "field": "rest_result"},

                {"name": "rest_fill", "label": "Execution REST qty filled", "field": "rest_fill"},

                {"name": "rest_prices", "label": "Execution REST best → worst", "field": "rest_prices"},

            ], rows=comparison_rows).classes("w-full mt-3").props("dense flat wrap-cells")



            for leg_no in (1, 2, 3):

                ws_leg = ws_by_leg.get(leg_no, {})

                final_leg = final_by_leg.get(leg_no, {})

                asset_in = final_leg.get("asset_in") or ws_leg.get("asset_in", "")

                asset_out = final_leg.get("asset_out") or ws_leg.get("asset_out", "")

                side = final_leg.get("side") or ws_leg.get("side", "")

                price_unit = market_price_unit(asset_in, asset_out, side)

                base_asset = asset_out if str(side).upper() == "BUY" else asset_in

                quote_asset = asset_in if str(side).upper() == "BUY" else asset_out

                with ui.expansion(

                    f"Leg {leg_no} details · {asset_in} → {asset_out}",

                    icon="receipt_long",

                ).classes("w-full border rounded"):

                    detail_rows = []

                    for source, leg in (("WebSocket depth 1000", ws_leg), (displayed_rest_source, rest_by_leg.get(leg_no, {}))):

                        if source != "WebSocket depth 1000" and not rest_evaluated:

                            continue

                        detail_rows.append({

                            "source": source,

                            "result": canonical_leg_result(leg),

                            "input": quantity(leg.get("input", {}), "quantity", asset_in),

                            "required": quantity(leg, "required_input_qty", asset_in),

                            "buffered": quantity(leg, "buffered_required_input_qty", asset_in),

                            "available": quantity(leg, "available_input_qty", asset_in),

                            "filled": fulfilled(leg),

                            "best": format_market_value(leg.get("best_price"), price_unit),

                            "worst": format_market_value(leg.get("worst_price"), price_unit),

                            "worse": f"{number(leg.get('best_to_worst_percent'), 6)}%",

                            "levels": leg.get("levels_used", 0),

                            "fee": quantity(leg.get("fee", {}), "quantity", asset_out),

                            "output": quantity(leg.get("net_output", {}), "quantity", asset_out),

                            "reason": leg.get("reason") or leg.get("result") or "NONE",

                        })

                    ui.table(columns=[

                        {"name": "source", "label": "Source", "field": "source"},

                        {"name": "result", "label": "Result", "field": "result"},

                        {"name": "input", "label": "Input", "field": "input"},

                        {"name": "required", "label": "Required", "field": "required"},

                        {"name": "buffered", "label": "Required + buffer", "field": "buffered"},

                        {"name": "available", "label": "Available", "field": "available"},

                        {"name": "filled", "label": "% filled", "field": "filled"},

                        {"name": "best", "label": "Best", "field": "best"},

                        {"name": "worst", "label": "Worst", "field": "worst"},

                        {"name": "worse", "label": "% worse", "field": "worse"},

                        {"name": "levels", "label": "Levels", "field": "levels"},

                        {"name": "fee", "label": "Fee", "field": "fee"},

                        {"name": "output", "label": "Output to next leg", "field": "output"},

                        {"name": "reason", "label": "Reason", "field": "reason"},

                    ], rows=detail_rows).classes("w-full").props("dense flat wrap-cells")

                    with ui.expansion("WebSocket consumed price levels", icon="format_list_numbered").classes("w-full"):

                        ws_fill_rows = [{

                            **fill,

                            "price": format_market_value(fill.get("price"), price_unit),

                            "available_base_qty": format_market_value(

                                fill.get("available_base_qty"), base_asset,

                            ),

                            "consumed_base_qty": format_market_value(

                                fill.get("consumed_base_qty"), base_asset,

                            ),

                            "quote_value": format_market_value(

                                fill.get("quote_value"), quote_asset,

                            ),

                        } for fill in ws_leg.get("fills", [])]

                        ui.table(columns=[

                            {"name": "level", "label": "Level", "field": "level"},

                            {"name": "price", "label": "Price", "field": "price"},

                            {"name": "available_base_qty", "label": "Available qty", "field": "available_base_qty"},

                            {"name": "consumed_base_qty", "label": "Used qty", "field": "consumed_base_qty"},

                            {"name": "consumed_qty_percent", "label": "% of fill", "field": "consumed_qty_percent"},

                            {"name": "quote_value", "label": "Cost / proceeds", "field": "quote_value"},

                        ], rows=ws_fill_rows).classes("w-full").props("dense flat")

                    if rest_evaluated:

                        with ui.expansion("REST consumed price levels", icon="format_list_numbered").classes("w-full"):

                            rest_fill_rows = [{

                                **fill,

                                "price": format_market_value(fill.get("price"), price_unit),

                                "available_base_qty": format_market_value(

                                    fill.get("available_base_qty"), base_asset,

                                ),

                                "consumed_base_qty": format_market_value(

                                    fill.get("consumed_base_qty"), base_asset,

                                ),

                                "quote_value": format_market_value(

                                    fill.get("quote_value"), quote_asset,

                                ),

                            } for fill in rest_by_leg.get(leg_no, {}).get("fills", [])]

                            ui.table(columns=[

                                {"name": "level", "label": "Level", "field": "level"},

                                {"name": "price", "label": "Price", "field": "price"},

                                {"name": "available_base_qty", "label": "Available qty", "field": "available_base_qty"},

                                {"name": "consumed_base_qty", "label": "Used qty", "field": "consumed_base_qty"},

                                {"name": "consumed_qty_percent", "label": "% of fill", "field": "consumed_qty_percent"},

                                {"name": "quote_value", "label": "Cost / proceeds", "field": "quote_value"},

                            ], rows=rest_fill_rows).classes("w-full").props("dense flat")



    def show_scanner_evaluation(row):

        scanner_detail.clear()

        if not row:

            return

        linked = audit_records_by_id.get(row.get("opportunity_id") or row.get("evaluation_id"))

        if linked:

            show_audit(linked, scanner_detail)

            return

        with scanner_detail:

            with ui.card().classes("w-full bg-slate-50 p-4"):

                ui.label(f"Selected scanner evaluation · {row.get('triangle', '')}").classes("text-lg font-bold")

                ui.label(

                    f"UTC: {row.get('timestamp', 'N/A')} · Evaluation ID: "

                    f"{row.get('evaluation_id') or 'N/A'}"

                ).classes("font-mono text-xs")

                ui.label(

                    f"Trade: {row.get('trade_amount', 'N/A')} {row.get('base_currency', 'USDT')} · "

                    f"WebSocket: {row.get('websocket_result', 'N/A')} at {row.get('ws_profit_percent', 'N/A')} · "

                    f"REST: {row.get('rest_result', 'NOT_CALLED')} at {row.get('rest_profit_percent', 'N/A')} · "

                    f"Final: {row.get('status', 'N/A')}"

                ).classes("text-sm")

                ui.label(f"Depth/quantity status: {row.get('ws_qty_result', 'N/A')}").classes("text-sm")



    successful_table.on("rowClick", lambda event: show_audit(extract_table_row(event.args)))

    unsuccessful_table.on("rowClick", lambda event: show_audit(extract_table_row(event.args)))

    scanner_table.on("rowClick", lambda event: show_scanner_evaluation(extract_table_row(event.args)))

    rest_status_table.on(

        "rowClick", lambda event: show_audit(extract_table_row(event.args), rest_status_detail)

    )

    def render():

        nonlocal audit_records_by_id, selected_opportunity_id

        data = collect(ROOT)

        clocks = time_status(APP_STARTED_UTC, LOCAL_TIMEZONE)

        time_view.text = (f"Current local ({clocks['local_timezone']}): {clocks['current_local']}\n"

                          f"Current UTC: {clocks['current_utc']}\n"

                          f"Application start local: {clocks['started_local']}\n"

                          f"Application start UTC: {clocks['started_utc']}\n"

                          f"Uptime: {clocks['uptime']}\n"

                          f"Last dashboard update local: {clocks['last_update_local']}\n"

                          f"Last dashboard update UTC: {clocks['last_update_utc']}")

        scanner_table.rows = data["recent_checks"]

        scanner_table.update()

        successful = data.get("successful_trades", [])

        unsuccessful = data.get("unsuccessful_or_incomplete", [])

        audits = successful + unsuccessful

        audit_records_by_id = {item.get("opportunity_id"): item for item in audits}

        if data["recent_checks"]:

            show_scanner_evaluation(data["recent_checks"][0])

        successful_table.rows = successful

        successful_table.update()

        unsuccessful_table.rows = unsuccessful

        unsuccessful_table.update()

        rest_rows = data.get("rest_confirmation_records", [])

        rest_status_table.rows = rest_rows

        rest_status_table.update()

        if not rest_rows:

            rest_status_detail.clear()

            with rest_status_detail:

                ui.label("No opportunity has reached execution-agent validation in this run.").classes("text-sm text-grey-7")

        if audits and selected_opportunity_id not in audit_records_by_id:

            show_audit(successful[0] if successful else unsuccessful[0])

        scanner = data.get("scanner_state", {})

        order_book_health_view.text = format_order_book_health(data)

        order_book_config_view.text = format_order_book_configuration(data)

        execution_pool = scanner.get("execution_agent_pool", {}) or {}

        execution_pool_active = bool(execution_pool.get("rest_weight_limit"))

        table_ws_config = data.get("ws_config", {})

        table_rest_monitor = data.get("rest_depth_state", {}).get("monitor", {})

        table_rest_limit = int((

            execution_pool.get("rest_weight_limit") if execution_pool_active else

            table_ws_config.get("rest_depth_fallback_local_weight_per_minute", 0)

        ) or 0)

        table_rest_weight = int((

            execution_pool.get("rest_weight_used") if execution_pool_active else

            table_rest_monitor.get("rolling_local_weight", 0)

        ) or 0)

        table_http_429 = int(table_rest_monitor.get("http_429", 0) or 0)

        table_http_418 = int(table_rest_monitor.get("http_418", 0) or 0)

        table_hard_stop = bool(table_rest_monitor.get("hard_stopped", False))

        table_local_deferred = int(table_rest_monitor.get("deferred_local_weight", 0) or 0)

        table_ip_deferred = int(table_rest_monitor.get("deferred_ip_weight", 0) or 0)

        table_limit_state = (

            "HARD STOPPED" if table_hard_stop else

            "SATURATED" if execution_pool_active and table_rest_weight >= table_rest_limit else

            "LIMIT HIT" if table_local_deferred or table_ip_deferred or table_http_429 or table_http_418 else

            "SAFE"

        )

        visible_global_cooldowns = sum(

            1 for row in data["recent_checks"]

            if row.get("rest_result") == "DEFERRED" and row.get("rest_reason") == "GLOBAL COOLDOWN"

        )

        visible_deferred = sum(

            1 for row in data["recent_checks"] if row.get("rest_result") == "DEFERRED"

        )

        visible_queued_triangles = len({

            row.get("triangle") for row in data["recent_checks"]

            if row.get("rest_result") == "QUEUED"

        })

        cooldown_state = data.get("rest_depth_state", {}).get("global_cooldown", {})

        cooldown_started = cooldown_state.get("started_at_utc") or "N/A"

        cooldown_ends = cooldown_state.get("ends_at_utc") or "N/A"

        cooldown_remaining = 0.0

        if cooldown_ends != "N/A":

            try:

                cooldown_end_dt = datetime.fromisoformat(str(cooldown_ends).replace("Z", "+00:00"))

                cooldown_remaining = max(

                    0.0, (cooldown_end_dt - datetime.now(timezone.utc)).total_seconds()

                )

            except ValueError:

                cooldown_remaining = 0.0

        cooldown_runtime_status = "ACTIVE" if cooldown_remaining > 0 else "READY"

        cooldown_deferred_total = int(cooldown_state.get("deferred_count", 0) or 0)

        rest_safety_summary = (

            f"Execution-agent pool REST safety: {table_limit_state} · Shared IP weight: "

            f"{table_rest_weight} / {table_rest_limit} per minute · Active reservations: "

            f"{int(execution_pool.get('rest_weight_reservation_count', 0) or 0)} · "

            f"Reconciled responses: {int(execution_pool.get('rest_weight_reconciliations', 0) or 0)} · "

            f"Rate-limited handoffs: {int(execution_pool.get('rate_limit_rejections', 0) or 0)}"

            if execution_pool_active else

            f"REST safety: {table_limit_state} · Weight: {table_rest_weight} / "

            f"{table_rest_limit} per minute · Completed: "

            f"{int(table_rest_monitor.get('completed', 0) or 0)} · "

            f"Deferred in table: {visible_deferred} (global cooldown: "

            f"{visible_global_cooldowns}) · Cooldown: "

            f"{table_ws_config.get('rest_depth_fallback_global_cooldown_seconds', 0)}s · "

            f"429/418: {table_http_429}/{table_http_418}"

        )

        scanner_summary.text = (

            f"Last updated: {scanner.get('updated_at_utc', 'N/A')} · "

            f"Rows retained: {len(data['recent_checks'])} · "

            f"Current sweep: {scanner.get('current_sweep_covered', 0)} / "

            f"{scanner.get('configured_triangle_count', 0)} · "

            f"Cumulative evaluations: {scanner.get('cumulative_evaluations', 0)}\n"

            f"{rest_safety_summary}\n"

            f"Global cooldown: {cooldown_runtime_status} · Start UTC: {cooldown_started} · "

            f"End UTC: {cooldown_ends} · Remaining: {cooldown_remaining:.1f}s · "

            f"Cooldown evaluation deferrals: {cooldown_deferred_total} · "

            f"Unique ranked triangles waiting: {visible_queued_triangles} · "

            f"Recently-tried timer: "

            f"{table_ws_config.get('rest_depth_priority_recently_tried_seconds', 0)}s"

        )

        ws_config = data.get("ws_config", {})

        runtime_config = data.get("runtime_config", {})

        top_rest_monitor = data.get("rest_depth_state", {}).get("monitor", {})

        top_deferred_total = sum(int(top_rest_monitor.get(key, 0) or 0) for key in (

            "deferred_local_weight", "deferred_ip_weight", "deferred_concurrency",

            "deferred_retry_after",

        ))

        rest_completed = int(top_rest_monitor.get("completed", 0) or 0)

        rest_permitted = int(top_rest_monitor.get("permitted", 0) or 0)

        rest_weight = int((

            execution_pool.get("rest_weight_used") if execution_pool_active else

            top_rest_monitor.get("rolling_local_weight", 0)

        ) or 0)

        rest_limit = int((

            execution_pool.get("rest_weight_limit") if execution_pool_active else

            ws_config.get("rest_depth_fallback_local_weight_per_minute", 0)

        ) or 0)

        rest_percent = rest_weight / rest_limit * 100.0 if rest_limit else 0.0

        rest_429 = int(top_rest_monitor.get("http_429", 0) or 0)

        rest_418 = int(top_rest_monitor.get("http_418", 0) or 0)

        rest_safe = (

            rest_weight < rest_limit if execution_pool_active and rest_limit else

            not top_rest_monitor.get("hard_stopped", False) and not rest_429 and not rest_418

        )

        environment = str(runtime_config.get("environment", "unknown"))

        dry_run = bool(runtime_config.get("dry_run", True))

        execute = bool(runtime_config.get("execute", False))

        connection_label, order_mode_label = runtime_mode_labels(environment, dry_run, execute)

        if os.environ.get("BYBIT_LOCAL_READONLY") == "1" and environment == "live":

            connection_label = "CONNECTION: BYBIT SPOT PRODUCTION — REAL MARKET"

            order_mode_label = "ORDER MODE: REAL ORDERS BLOCKED"

        deployment = ('PRODUCTION — Singapore' if os.environ.get('BYBIT_PRODUCTION') == '1' else

                      'LOCAL PROD MIRROR — read-only' if os.environ.get('BYBIT_LOCAL_PROFILE') == 'prod' else 'DEV — local')

        environment_banner.text = f"DEPLOYMENT: {deployment} · {connection_label} · {order_mode_label}"

        version_view.text = (

            f"Software/spec version: {scanner.get('software_version', 'unknown')}\n"

            f"Build UTC: {scanner.get('build_utc', 'unknown')}\n"

            f"{connection_label}\n"

            f"{order_mode_label}\n"

            f"Environment code: {environment.lower()}\n"

            f"Scanner run ID: {scanner.get('run_id', 'not running')}\n"

            f"Configured triangles: {scanner.get('configured_triangle_count', 0)}\n"

            f"Last complete sweep UTC: {scanner.get('last_complete_sweep_utc', 'none')}\n"

            f"Current sweep: {scanner.get('current_sweep_covered', 0)} / {scanner.get('configured_triangle_count', 0)} "

            f"({scanner.get('current_sweep_missing_count', 0)} blocking)\n"

            f"Coverage this run (ever evaluated): {scanner.get('unique_triangles_covered', 0)} / {scanner.get('total_triangles', 0)}\n"

            f"Cumulative evaluations: {scanner.get('cumulative_evaluations', 0)}\n"

            f"REST call safety: {'SAFE' if rest_safe else 'WARNING'} "

            f"({'scanner execution-agent pool' if execution_pool_active else 'scanner-local monitor'})\n"

            f"Calls this session: "

            f"{execution_pool.get('rest_weight_reconciliations', 0) if execution_pool_active else rest_completed} "

            f"reconciled (not a quota); "

            f"rate-limited handoffs: "

            f"{execution_pool.get('rate_limit_rejections', 0) if execution_pool_active else top_deferred_total}\n"

            f"Current one-minute depth usage: {rest_weight} / {rest_limit} requests "

            f"({rest_percent:.1f}% of safety limit)\n"

            f"Active rolling reservations: "

            f"{execution_pool.get('rest_weight_reservation_count', 0) if execution_pool_active else top_deferred_total} · Rate-limit/ban responses: "

            f"{rest_429} / {rest_418} · Exchange-wide IP usage: unavailable"

        )

        blockers = scanner.get("current_sweep_blockers", [])

        blocker_summary.text = (

            "No blockers — the next sweep is starting." if not blockers else

            f"{len(blockers)} triangle(s) are waiting for fresh books. This does not mean the scanner is stopped."

        )

        blocker_table.rows = [{

            "triangle": item.get("triangle", ""),

            "reason": item.get("reason", "UNKNOWN"),

            "details": ", ".join(item.get("missing_symbols", [])) or ", ".join(

                f"{entry.get('symbol')} age={entry.get('age_seconds')}s"

                for entry in item.get("stale_symbols", [])

            ) or "pending",

        } for item in blockers]

        blocker_table.update()

        catalog = data.get("triangle_catalog", {})

        strategy = catalog.get("strategy", {})

        depth_enabled = bool(ws_config.get("advanced_rest_depth_fallback_enabled", False))

        rest_depth_monitor = data.get("rest_depth_state", {}).get("monitor", {})

        depth_stages = ws_config.get("rest_depth_fallback_stages", [])

        depth_stage_text = " → ".join(str(value) for value in depth_stages) or "not configured"

        depth_description = (

            f"ENABLED · public REST depth {depth_stage_text} levels; "

            "when WebSocket depth 1,000 cannot approve a triangle for any price, quantity, buffer, "

            "slippage or profit condition. The REST retry is independently recalculated from level 1 "

            "and remains subject to cooldown, concurrency and request-weight safety controls. "

            "Effective fill price is derived only from consumed levels; worst "

            "consumed price remains the executable limit boundary."

            if depth_enabled else

            "DISABLED · DEPTH20_INCONCLUSIVE candidates are recorded but no public REST depth request is made."

        )

        if ws_config.get('execution_transport_mode') == 'websocket':

            depth_description = ('EXECUTION AGENTS · two persistent agents receive Gate-2-qualified handoffs; '

                'a healthy Gate 2 PASS uses frozen WebSocket evidence without REST. Healthy depth-check rejects '

                'use three fresh 1,000-level REST books to recalculate fees, quantity, slippage and profit, '

                'then run preflight. Inconclusive or timed-out Gate 2 sources use fresh authoritative REST before preflight. Real orders blocked. '

                'Aggregate depth limit 60 requests/minute; each agent capped at 30 requests/minute. '

                'Expired messages, duplicate IDs and ambiguous acknowledgements are rejected without rerouting.')

        strategy_view.text = (

            f"Route: {strategy.get('route', 'unknown')}\n"

            f"Requested trade: {strategy.get('requested_trade_amount_usdt', 0)} USDT\n"

            f"Target: {strategy.get('target_profit_percent', 0)}%\n"

            f"Minimum net profit: {strategy.get('minimum_net_profit_usdt', 0)} USDT\n"

            f"Fee: {strategy.get('fee_percent_each_leg', 0)}% per leg × {strategy.get('fees_applied_per_triangle', 3)} legs\n"

            f"Slippage budget: {strategy.get('total_slippage_budget_percent', 0)}% total\n"

            f"Quantity buffer: {strategy.get('quantity_safety_buffer_percent', 0)}%\n"

            f"WebSocket depth: {strategy.get('websocket_depth_levels', ws_config.get('websocket_depth_levels', 0))} levels\n"

            f"Execution handoff freshness: max book age {ws_config.get('handoff_max_book_age_ms', 1000)}ms · "

            f"max three-book skew {ws_config.get('handoff_max_book_skew_ms', 250)}ms; "

            "Gate 1 uses valid cached prices indicatively; stale, missing or invalid Gate 2 depth "

            "routes immediately to agent REST without candidate refresh or wait. Gate 2 PASS uses WS fast path; "

            "healthy depth-check rejects use agent REST\n"

            f"Advanced REST depth fallback: {depth_description}\n"

            f"REST safety: max concurrent {ws_config.get('rest_depth_fallback_max_concurrent_requests', 0)} · "

            f"local requests/min {ws_config.get('rest_depth_fallback_local_weight_per_minute', 0)} · "

            "exchange-wide IP usage not measured · "

            f"global cooldown {ws_config.get('rest_depth_fallback_global_cooldown_seconds', 0)}s · "

            f"triangle cooldown {ws_config.get('rest_depth_fallback_triangle_cooldown_seconds', 0)}s · "

            f"timeout {ws_config.get('rest_depth_fallback_request_timeout_seconds', 0)}s\n"

            f"REST usage now: shared execution-agent pool {execution_pool.get('rest_weight_used', 0)} / "

            f"{execution_pool.get('rest_weight_limit', 0)} requests/min; "

            f"reconciled responses {execution_pool.get('rest_weight_reconciliations', 0)}\n"

            f"REST call outcomes: permitted {rest_depth_monitor.get('permitted', 0)} · "

            f"completed {rest_depth_monitor.get('completed', 0)} · "

            f"deferred local/IP/concurrency/retry "

            f"{rest_depth_monitor.get('deferred_local_weight', 0)}/"

            f"{rest_depth_monitor.get('deferred_ip_weight', 0)}/"

            f"{rest_depth_monitor.get('deferred_concurrency', 0)}/"

            f"{rest_depth_monitor.get('deferred_retry_after', 0)} · "

            f"HTTP 429/418 {rest_depth_monitor.get('http_429', 0)}/"

            f"{rest_depth_monitor.get('http_418', 0)} · "

            f"hard stopped {rest_depth_monitor.get('hard_stopped', False)}"

        )

        triangle_table.rows = catalog.get("triangles", [])

        triangle_table.update()

        for name, state in data["services"].items():

            view = log_views[f"service:{name}"]

            status_line, _, heartbeat_line = state['label'].partition('\n')

            view.text = status_line

            if f'service-heartbeat:{name}' in log_views:

                log_views[f'service-heartbeat:{name}'].text = heartbeat_line

            severity = state.get("severity", "OK" if state["running"] else "STOPPED")

            view.classes(replace=("text-orange-600" if severity == "WARNING" else

                                  "text-positive" if severity == "OK" else "text-negative"))

        log_views["latest_status"].text = data["latest_status"]

        log_views["best_opportunity"].text = data["best_opportunity"]

        log_views["latest_qualified_opportunity"].text = data["latest_qualified_opportunity"]

        totals = data["totals"]

        completed_count = sum(1 for row in rest_rows if row.get("trade_outcome") == "SUCCESSFUL TRADE")

        rejected_count = sum(1 for row in rest_rows if row.get("trade_outcome") != "SUCCESSFUL TRADE")

        log_views["totals"].text = (

            f"Execution-agent records: {len(rest_rows)} · Completed trades: {completed_count} · "

            f"Rejected/deferred/failed: {rejected_count} · "

            f"Cumulative actual completed-trade P&L: {totals.get('cumulative_actual_profit', '0.00000000')} "

            f"{totals.get('base_currency', 'USDT')}"

        )

        for name, content in data["logs"].items():

            log_views[f"log:{name}"].value = content



    render()

    ui.timer(10.0, render)





if __name__ in {"__main__", "__mp_main__"}:

    if (not USERNAME or not (PASSWORD or PASSWORD_HASH)) and (os.environ.get("BYBIT_LOCAL_READONLY") != "1" or os.environ.get("BYBIT_PRODUCTION") == "1"):

        raise SystemExit("Set ARBITRAGE_DASHBOARD_USERNAME and ARBITRAGE_DASHBOARD_PASSWORD")

    ui.run(host="127.0.0.1", port=int(os.environ.get("ARBITRAGE_DASHBOARD_PORT", "8088")),

           title="Arbitrage Monitor", storage_secret=os.environ.get("ARBITRAGE_DASHBOARD_STORAGE_SECRET", "local-preview-only"),

           root_path=ROOT_PATH, reload=False, show=False,

           session_middleware_kwargs={'session_cookie':'bybit_dashboard_session',

               'path':ROOT_PATH or '/', 'https_only': bool(ROOT_PATH), 'same_site':'lax'})

