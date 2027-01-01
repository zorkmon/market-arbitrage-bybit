"""Full-population release audit for scanner, Gate 3 and dashboard evidence."""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter, defaultdict
from decimal import Decimal, InvalidOperation
from pathlib import Path


TOLERANCE = Decimal("0.00000001")


def decimal(value):
    if value is None or value == "":
        return None
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


def close(left, right, tolerance=TOLERANCE):
    left_value, right_value = decimal(left), decimal(right)
    return (
        left_value is not None
        and right_value is not None
        and abs(left_value - right_value) <= tolerance
    )


def read_json_lines(path: Path):
    rows = []
    malformed = []
    for number, line in enumerate(path.read_text(encoding="utf-8", errors="replace").splitlines(), 1):
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError as error:
            malformed.append(f"{path.name}:{number}:{error.msg}")
    return rows, malformed


def calculation_errors(opportunity_id: str, gate: str, item: dict, start):
    failures = []
    final = decimal(item.get("final_amount"))
    net = decimal(item.get("net_profit"))
    percent = decimal(item.get("profit_percent"))
    start_value = decimal(start)
    supplied = (final is not None, net is not None, percent is not None)
    if not any(supplied):
        return failures
    if not all(supplied) or start_value in (None, Decimal(0)):
        return [f"{opportunity_id}:{gate}:PARTIAL_FINANCIAL_RESULT"]
    expected_net = final - start_value
    expected_percent = expected_net / start_value * Decimal(100)
    if abs(net - expected_net) > TOLERANCE:
        failures.append(f"{opportunity_id}:{gate}:NET_MISMATCH")
    if abs(percent - expected_percent) > TOLERANCE:
        failures.append(f"{opportunity_id}:{gate}:PERCENT_MISMATCH")
    legs = item.get("legs") or []
    if legs and len(legs) != 3:
        failures.append(f"{opportunity_id}:{gate}:COMPLETE_CALC_NOT_THREE_LEGS")
    return failures


def flow_errors(opportunity_id: str, gate: str, legs: list[dict]):
    failures = []
    for index, leg in enumerate(legs):
        if int(leg.get("leg") or index + 1) != index + 1:
            failures.append(f"{opportunity_id}:{gate}:LEG_ORDER_{index + 1}")
        if index:
            previous = legs[index - 1]
            previous_asset = (
                previous.get("output_asset")
                or (previous.get("net_output") or {}).get("asset")
                or previous.get("asset_out")
            )
            input_asset = (
                leg.get("input_asset")
                or (leg.get("input") or {}).get("asset")
                or leg.get("asset_in")
            )
            if previous_asset and input_asset and previous_asset != input_asset:
                failures.append(f"{opportunity_id}:{gate}:ASSET_CHAIN_{index}_{index + 1}")
            previous_quantity = (
                previous.get("output_quantity")
                if previous.get("output_quantity") is not None
                else previous.get("output_after_fee")
                if previous.get("output_after_fee") is not None
                else (previous.get("net_output") or {}).get("quantity")
            )
            input_quantity = (
                leg.get("input_quantity")
                if leg.get("input_quantity") is not None
                else (leg.get("input") or {}).get("quantity")
            )
            if previous_quantity is not None and input_quantity is not None and not close(
                previous_quantity, input_quantity
            ):
                failures.append(f"{opportunity_id}:{gate}:QUANTITY_CHAIN_{index}_{index + 1}")
    return failures


def gate_event_for(events: list[dict]):
    matches = [event for event in events if event.get("event") in {
        "REST_EXECUTION_GATE", "GATE2_FAST_PATH",
    }]
    return matches[-1] if matches else None


def validate_agent_result(opportunity_id: str, result: dict, events: list[dict], start):
    """Validate Gate 3 and final execution without conflating their statuses."""
    failures = []
    outcome = result.get("outcome") or {}
    gate_event = gate_event_for(events)
    if gate_event is None:
        return [f"{opportunity_id}:RESULT_WITHOUT_LEDGER_GATE_EVENT"]

    is_terminal_execution = (
        "actual_profit_percent" in outcome
        or outcome.get("terminal_reason_code") in {
            "EXECUTION_COMPLETE", "EXECUTION_FAILED", "BACKOUT_COMPLETE",
            "BACKOUT_FAILED", "MANUAL_RECOVERY_REQUIRED",
        }
    )
    if is_terminal_execution:
        # Gate PASS followed by an order failure is valid and must not be
        # compared to the final RESULT status.  The SUMMARY/failure outcome is
        # the terminal evidence, while the gate event remains independently PASS.
        if str(gate_event.get("status") or "") != "PASS":
            failures.append(f"{opportunity_id}:ORDERS_AFTER_NONPASS_GATE")
        if not outcome.get("terminal_reason_code"):
            failures.append(f"{opportunity_id}:EXECUTION_WITHOUT_TERMINAL_REASON")
        actual_final = decimal(
            outcome.get("final_portfolio_value_base")
            if outcome.get("final_portfolio_value_base") is not None
            else outcome.get("actual_final_amount")
        )
        actual_percent = decimal(outcome.get("actual_profit_percent"))
        start_value = decimal(start)
        if actual_final is not None and actual_percent is not None and start_value not in (None, Decimal(0)):
            expected = (actual_final - start_value) / start_value * Decimal(100)
            if abs(actual_percent - expected) > TOLERANCE:
                failures.append(f"{opportunity_id}:ACTUAL_EXECUTION_PERCENT_MISMATCH")
        return failures

    if str(gate_event.get("status") or "") != str(result.get("status") or ""):
        failures.append(f"{opportunity_id}:RESULT_LEDGER_STATUS_MISMATCH")
    weight = decimal(outcome.get("rest_request_weight"))
    if weight is None:
        weight = decimal(gate_event.get("rest_request_weight"))
    if weight is None or weight < 0 or weight > 390:
        failures.append(f"{opportunity_id}:INVALID_REST_WEIGHT:{weight}")
    return failures


def displayed_percent(value, *, complete=True):
    parsed = decimal(value)
    if not complete or parsed is None or parsed <= Decimal("-99.999999"):
        return "N/A"
    return f"{float(parsed):+.6f}%"


def dashboard_gate_errors(
    opportunity_id: str, source: dict, displayed: dict, result: dict | None,
    events: list[dict] | None = None,
):
    """Prove dashboard Gate 1/2/3/actual fields preserve independent evidence."""
    failures = []
    calculations = source.get("calculations") or {}
    gate1 = calculations.get("ws_book_ticker_top") or {}
    gate2 = calculations.get("ws_depth20_executable") or {}
    expected_gate1 = displayed_percent(gate1.get("profit_percent"))
    expected_gate2 = displayed_percent(gate2.get("profit_percent"))
    if displayed.get("screener_projected_percent") != expected_gate1:
        failures.append(f"{opportunity_id}:DASHBOARD_GATE1_PERCENT_MISMATCH")
    if displayed.get("ws_projected_percent") != expected_gate2:
        failures.append(f"{opportunity_id}:DASHBOARD_GATE2_PERCENT_MISMATCH")

    if result is None:
        return failures
    outcome = result.get("outcome") or {}
    ledger_gate = gate_event_for(events or [])
    # The REST_EXECUTION_GATE ledger event is the authoritative Gate-3 audit
    # record.  Successful executions intentionally carry planned/actual order
    # fields in the terminal result rather than duplicating rest_profit_percent
    # and rest_legs, so deriving Gate 3 from the terminal result produces false
    # N/A mismatches after a valid PASS.
    gate_source = ledger_gate if ledger_gate is not None else outcome
    rest_legs = gate_source.get("legs") or gate_source.get("rest_legs") or []
    rest_complete = len(rest_legs) == 3 and all(
        str(leg.get("result") or "").upper() == "PASS" for leg in rest_legs
    )
    expected_gate3 = displayed_percent(
        gate_source.get("profit_percent", gate_source.get("rest_profit_percent")),
        complete=rest_complete,
    )
    if displayed.get("execution_rest_projected_percent") != expected_gate3:
        failures.append(f"{opportunity_id}:DASHBOARD_GATE3_PERCENT_MISMATCH")
    gate_status = (
        ledger_gate.get("status") if ledger_gate is not None else result.get("status")
    )
    expected_gate3_status = "PASS" if str(gate_status or "").upper() == "PASS" else "FAIL"
    if displayed.get("execution_rest_result") != expected_gate3_status:
        failures.append(f"{opportunity_id}:DASHBOARD_GATE3_STATUS_MISMATCH")

    actual_complete = displayed.get("trade_outcome") == "SUCCESSFUL TRADE"
    expected_actual = displayed_percent(
        outcome.get("actual_profit_percent"), complete=actual_complete,
    )
    if displayed.get("actual_net_percent") != expected_actual:
        failures.append(f"{opportunity_id}:DASHBOARD_ACTUAL_PERCENT_MISMATCH")
    return failures


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scanner-audit", required=True, type=Path)
    parser.add_argument("--agent-dir", required=True, type=Path)
    parser.add_argument("--ledger", required=True, type=Path)
    parser.add_argument("--dashboard-dir", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()

    scanner_rows, malformed_scanner = read_json_lines(args.scanner_audit)
    ledger_rows, malformed_ledger = read_json_lines(args.ledger)
    failures = [*malformed_scanner, *malformed_ledger]
    warnings = []

    scanner_by_id = {}
    duplicate_ids = []
    for row in scanner_rows:
        opportunity_id = str(row.get("opportunity_id") or "")
        if not opportunity_id:
            failures.append("SCANNER_RECORD_WITHOUT_OPPORTUNITY_ID")
            continue
        if opportunity_id in scanner_by_id:
            duplicate_ids.append(opportunity_id)
        scanner_by_id[opportunity_id] = row
    if duplicate_ids:
        failures.extend(f"{value}:DUPLICATE_SCANNER_ID" for value in sorted(set(duplicate_ids)))

    received_by_id, result_by_id = {}, {}
    for path in args.agent_dir.glob("audit/**/*.received.json"):
        item = json.loads(path.read_text(encoding="utf-8"))
        envelope, ack = item.get("envelope") or {}, item.get("ack") or {}
        opportunity_id = str(envelope.get("correlation_id") or "")
        if opportunity_id:
            received_by_id[opportunity_id] = item
            if ack.get("correlation_id") != opportunity_id:
                failures.append(f"{opportunity_id}:ACK_CORRELATION_MISMATCH")
    for path in args.agent_dir.glob("audit/**/*.result.json"):
        item = json.loads(path.read_text(encoding="utf-8"))
        opportunity_id = str(item.get("correlation_id") or "")
        if opportunity_id:
            result_by_id[opportunity_id] = item
            outcome_id = (item.get("outcome") or {}).get("opportunity_id")
            if outcome_id is not None and str(outcome_id) != opportunity_id:
                failures.append(f"{opportunity_id}:RESULT_OUTCOME_ID_MISMATCH")

    ledger_by_id = defaultdict(list)
    for event in ledger_rows:
        opportunity_id = str(event.get("opportunity_id") or "")
        if opportunity_id:
            ledger_by_id[opportunity_id].append(event)

    decision_counts = Counter()
    handoff_counts = Counter()
    gate2_counts = Counter()
    gate3_counts = Counter()
    fast_path_counts = Counter()
    terminal_result_counts = Counter()
    agent_counts = Counter()
    orders_submitted = 0

    for opportunity_id, row in scanner_by_id.items():
        summary = row.get("executive_summary") or {}
        start = summary.get("starting_amount")
        target = decimal(summary.get("target_profit_percent")) or Decimal(0)
        minimum_net = decimal(summary.get("minimum_net_profit")) or Decimal(0)
        calculations = row.get("calculations") or {}
        for key, gate in (
            ("ws_book_ticker_top", "GATE1"),
            ("ws_depth20_level1", "GATE2_LEVEL1_INFORMATIONAL"),
            ("ws_depth20_executable", "GATE2"),
            ("final", "SCANNER_FINAL"),
            ("rest_depth_executable", "SCANNER_REST"),
        ):
            item = calculations.get(key) or {}
            failures.extend(calculation_errors(opportunity_id, gate, item, start))
            failures.extend(flow_errors(opportunity_id, gate, item.get("legs") or []))

        decision = str(summary.get("decision") or "")
        decision_counts[decision] += 1
        gate1 = calculations.get("ws_book_ticker_top") or {}
        gate1_profit, gate1_net = decimal(gate1.get("profit_percent")), decimal(gate1.get("net_profit"))
        if decision in {"PASS", "EXECUTOR_REST_PENDING", "EXECUTOR_FAST_PATH_PENDING"}:
            if gate1_profit is None or gate1_net is None:
                failures.append(f"{opportunity_id}:QUALIFIED_WITHOUT_COMPLETE_GATE1")
            elif gate1_profit < target or gate1_net < minimum_net:
                failures.append(f"{opportunity_id}:QUALIFIED_WITH_FAILING_OR_OVERWRITTEN_GATE1")

        gate2 = calculations.get("ws_depth20_executable") or {}
        gate2_profit, gate2_net = decimal(gate2.get("profit_percent")), decimal(gate2.get("net_profit"))
        ws_legs = (row.get("websocket") or {}).get("legs") or []
        legs_pass = len(ws_legs) == 3 and all(str(leg.get("result")) == "PASS" for leg in ws_legs)
        gate2_pass = (
            legs_pass and gate2_profit is not None and gate2_net is not None
            and gate2_profit >= target and gate2_net >= minimum_net
        )
        gate2_counts["PASS" if gate2_pass else "FAIL_OR_INCOMPLETE"] += 1
        if decision == "EXECUTOR_FAST_PATH_PENDING" and not gate2_pass:
            failures.append(f"{opportunity_id}:FAST_PATH_WITHOUT_GATE2_PASS")
        if decision == "EXECUTOR_REST_PENDING" and gate2_pass:
            failures.append(f"{opportunity_id}:GATE3_FALLBACK_DESPITE_GATE2_PASS")

        handoff = str(row.get("handoff_status") or "")
        handoff_counts[f"{handoff}:{row.get('handoff_reason') or ''}"] += 1
        agent_id = str(row.get("execution_agent_id") or "")
        if handoff == "ACKNOWLEDGED":
            if not agent_id:
                failures.append(f"{opportunity_id}:ACK_WITHOUT_AGENT")
            if opportunity_id not in received_by_id:
                failures.append(f"{opportunity_id}:ACK_WITHOUT_RECEIPT")
            if opportunity_id not in result_by_id:
                failures.append(f"{opportunity_id}:ACK_WITHOUT_TERMINAL_RESULT")
        elif row.get("handoff_reason") == "EXECUTOR_BUSY":
            if opportunity_id in result_by_id:
                failures.append(f"{opportunity_id}:BUSY_BUT_AGENT_RESULT_EXISTS")

        result = result_by_id.get(opportunity_id)
        if not result:
            continue
        agent_counts[str(result.get("agent_id") or "MISSING")] += 1
        terminal_result_counts[str(result.get("status") or "UNKNOWN")] += 1
        if agent_id and result.get("agent_id") != agent_id:
            failures.append(f"{opportunity_id}:SCANNER_AGENT_RESULT_AGENT_MISMATCH")
        outcome = result.get("outcome") or {}
        rest_final = decimal(outcome.get("rest_final_amount"))
        rest_percent = decimal(outcome.get("rest_profit_percent"))
        start_value = decimal(start)
        if rest_final is not None or rest_percent is not None:
            if rest_final is None or rest_percent is None or start_value in (None, Decimal(0)):
                failures.append(f"{opportunity_id}:GATE3_PARTIAL_FINANCIAL_RESULT")
            else:
                expected = (rest_final - start_value) / start_value * Decimal(100)
                if abs(rest_percent - expected) > TOLERANCE:
                    failures.append(f"{opportunity_id}:GATE3_PERCENT_MISMATCH")
        rest_legs = outcome.get("rest_legs") or []
        failures.extend(flow_errors(opportunity_id, "GATE3", rest_legs))
        events = ledger_by_id.get(opportunity_id, [])
        ledger_gate = gate_event_for(events)
        if ledger_gate is not None:
            ledger_status = str(ledger_gate.get("status") or "UNKNOWN")
            if ledger_gate.get("event") == "REST_EXECUTION_GATE":
                gate3_counts[ledger_status] += 1
                gate_final = decimal(ledger_gate.get("final_amount"))
                gate_percent = decimal(ledger_gate.get("profit_percent"))
                start_value = decimal(start)
                if gate_final is not None or gate_percent is not None:
                    if gate_final is None or gate_percent is None or start_value in (None, Decimal(0)):
                        failures.append(f"{opportunity_id}:GATE3_LEDGER_PARTIAL_FINANCIAL_RESULT")
                    else:
                        expected = (gate_final - start_value) / start_value * Decimal(100)
                        if abs(gate_percent - expected) > TOLERANCE:
                            failures.append(f"{opportunity_id}:GATE3_LEDGER_PERCENT_MISMATCH")
                failures.extend(flow_errors(
                    opportunity_id, "GATE3_LEDGER", ledger_gate.get("legs") or [],
                ))
            else:
                fast_path_counts[ledger_status] += 1
        failures.extend(validate_agent_result(opportunity_id, result, events, start))
        orders_submitted += sum(event.get("event") in {"LEG", "BACKOUT"} for event in events)

    # Verify the same full population survives the dashboard's real join logic.
    sys.path.insert(0, str(args.dashboard_dir))
    from dashboard_data import (  # pylint: disable=import-error,import-outside-toplevel
        apply_execution_outcomes,
        execution_outcomes,
        recent_triangle_audits,
    )

    dashboard_rows = recent_triangle_audits(args.scanner_audit, limit=100000)
    dashboard_outcomes = execution_outcomes(
        args.ledger.parent,
        ledger=args.ledger,
        bridge_config_path=args.ledger.parent / "nonexistent_bridge_config.json",
        agent_dir=args.agent_dir,
    )
    enriched = apply_execution_outcomes(dashboard_rows, dashboard_outcomes)
    dashboard_by_id = {str(row.get("opportunity_id") or ""): row for row in enriched}
    missing_dashboard = sorted(set(scanner_by_id) - set(dashboard_by_id))
    failures.extend(f"{value}:MISSING_FROM_DASHBOARD_JOIN" for value in missing_dashboard)
    for opportunity_id, source in scanner_by_id.items():
        displayed = dashboard_by_id.get(opportunity_id)
        if not displayed:
            continue
        failures.extend(dashboard_gate_errors(
            opportunity_id, source, displayed, result_by_id.get(opportunity_id),
            ledger_by_id.get(opportunity_id, []),
        ))
        if source.get("handoff_status") == "ACKNOWLEDGED":
            if displayed.get("execution_agent_id") != source.get("execution_agent_id"):
                failures.append(f"{opportunity_id}:DASHBOARD_AGENT_MISMATCH")
            if opportunity_id in result_by_id and displayed.get("trade_outcome") == "AUDIT WARNING":
                failures.append(f"{opportunity_id}:DASHBOARD_LOST_TERMINAL_RESULT")
        if source.get("handoff_reason") == "EXECUTOR_BUSY" and displayed.get("orders_submitted"):
            failures.append(f"{opportunity_id}:DASHBOARD_BUSY_REPORTED_ORDERS")

    report = {
        "scanner_records": len(scanner_by_id),
        "scanner_legs_checked": sum(
            len((item or {}).get("legs") or [])
            for row in scanner_by_id.values()
            for item in (row.get("calculations") or {}).values()
        ),
        "agent_receipts": len(set(scanner_by_id) & set(received_by_id)),
        "agent_results": len(set(scanner_by_id) & set(result_by_id)),
        "ledger_opportunities": len(set(scanner_by_id) & set(ledger_by_id)),
        "dashboard_rows": len(set(scanner_by_id) & set(dashboard_by_id)),
        "orders_submitted": orders_submitted,
        "decisions": dict(decision_counts),
        "gate2_business_results": dict(gate2_counts),
        "gate3_results": dict(gate3_counts),
        "gate2_fast_path_execution_results": dict(fast_path_counts),
        "terminal_agent_results": dict(terminal_result_counts),
        "handoffs": dict(handoff_counts),
        "agent_results_by_agent": dict(agent_counts),
        "warnings": warnings,
        "failure_count": len(failures),
        "failures": failures,
        "result": "PASS" if not failures else "FAIL",
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))
    raise SystemExit(0 if not failures else 1)


if __name__ == "__main__":
    main()
