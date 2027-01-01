import json

import time

import os

import re

import shlex

import ctypes

import subprocess

from datetime import datetime, timezone

from pathlib import Path

from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from validation_audit import attach_validation, gate2_refresh_evidence, gate2_inconclusive_evidence, is_rest_capacity_reason

from actual_results import attach_actual_results





def tail_text(path: Path, max_lines: int = 200, max_bytes: int = 256_000) -> str:

    if not path.exists():

        return "No log entries yet."

    with path.open("rb") as handle:

        handle.seek(0, os.SEEK_END)

        size = handle.tell()

        handle.seek(max(0, size - max_bytes))

        text = handle.read().decode("utf-8", errors="replace")

    lines = text.splitlines()[-max_lines:]

    return "\n".join(reversed(lines)) or "No log entries yet."





def tail_text_with_rotations(path: Path, max_files: int = 3, max_lines: int = 200) -> str:

    """Retain recent executor evidence across log rotation."""

    candidates = [path] if path.exists() else []

    rotations = sorted((p for p in path.parent.glob(path.name+'.*') if p.is_file()),

                       key=lambda p:p.stat().st_mtime, reverse=True)

    candidates.extend(rotations[:max(0,max_files-len(candidates))])

    return '\n\n'.join(f'--- {p.name} ---\n{tail_text(p,max_lines=max_lines)}'

                       for p in candidates[:max_files]) or 'No log entries yet.'





def pid_status(pid_file: Path) -> dict:

    if not pid_file.exists():

        return {"running": False, "pid": None, "label": "STOPPED / NOT LOCAL"}

    try:

        pid = int(pid_file.read_text(encoding="utf-8").strip())

        if os.name == "nt":

            handle = ctypes.windll.kernel32.OpenProcess(0x1000, False, pid)

            if not handle:

                # ERROR_ACCESS_DENIED means the PID exists but Windows will not

                # grant this dashboard a query handle. It is not a stopped PID.

                if ctypes.windll.kernel32.GetLastError() == 5:

                    return {"running": True, "pid": pid, "label": f"RUNNING · PID {pid}"}

                raise OSError(f"PID {pid} is not running")

            ctypes.windll.kernel32.CloseHandle(handle)

        else:

            os.kill(pid, 0)

        return {"running": True, "pid": pid, "label": f"RUNNING · PID {pid}"}

    except (ValueError, OSError, SystemError):

        return {"running": False, "pid": None, "label": "STOPPED"}





def process_inventory() -> tuple[list[dict], bool]:

    """Return PID/command-line inventory and whether discovery was reliable."""

    try:

        if os.name == "nt":

            command = (

                "Get-CimInstance Win32_Process | Select-Object ProcessId,ParentProcessId,CommandLine | "

                "ConvertTo-Json -Compress"

            )

            completed = subprocess.run(

                ["powershell", "-NoProfile", "-Command", command], capture_output=True,

                text=True, timeout=5, check=True, creationflags=0x08000000,

            )

            payload = json.loads(completed.stdout or "[]")

            rows = payload if isinstance(payload, list) else [payload]

            return [{"pid": int(row["ProcessId"]), "parent_pid": int(row.get("ParentProcessId") or 0),

                     "command": row.get("CommandLine") or ""}

                    for row in rows if row.get("ProcessId")], True

        rows = []

        for entry in Path("/proc").iterdir():

            if not entry.name.isdigit():

                continue

            try:

                command = (entry / "cmdline").read_bytes().replace(b"\x00", b" ").decode(errors="replace")

                status = (entry / "status").read_text(encoding="utf-8", errors="replace")

                parent_match = re.search(r"^PPid:\s+(\d+)$", status, re.MULTILINE)

                rows.append({"pid": int(entry.name),

                             "parent_pid": int(parent_match.group(1)) if parent_match else 0,

                             "command": command})

            except (FileNotFoundError, PermissionError, ProcessLookupError, OSError):

                continue

        return rows, True

    except (subprocess.SubprocessError, json.JSONDecodeError, OSError, ValueError):

        return [], False





def command_runs_script(command: str, expected_script: str) -> bool:

    """Match an actual argv script token, not text inside a shell/audit command."""

    try:

        tokens = shlex.split(str(command), posix=os.name != "nt")

    except ValueError:

        tokens = str(command).split()

    expected = expected_script.lower()

    return any(Path(token.strip('"\'')).name.lower() == expected for token in tokens)





def command_in_project(command: str, project: Path) -> bool:

    """Resolve script paths so the deployed current symlink matches its release."""

    try:

        tokens=shlex.split(str(command),posix=os.name != 'nt')

        for token in tokens:

            path=Path(token.strip('"\''))

            if path.is_absolute() and path.suffix.lower()=='.py' and path.resolve().is_relative_to(project.resolve()):

                return True

    except (ValueError,OSError):

        pass

    return False





def reconciled_process_status(pid_file: Path, expected_script: str,

                              inventory: list[dict], inventory_reliable: bool = True) -> dict:

    """Compare the expected PID with actual command-line matches."""

    expected_pid = None

    try:

        expected_pid = int(pid_file.read_text(encoding="utf-8").strip())

    except (FileNotFoundError, ValueError, OSError):

        pass

    if not inventory_reliable:

        state = pid_status(pid_file)

        return {**state, "severity": "OK" if state["running"] else "STOPPED",

                "source": "PID_ONLY_INVENTORY_UNAVAILABLE", "actual_pids": []}



    matching_rows = [row for row in inventory

                     if command_runs_script(str(row.get("command", "")), expected_script)]

    matched_ids = {int(row["pid"]) for row in matching_rows}

    # A Windows venv launcher or Linux timeout supervisor may remain as the

    # parent of the interpreter; that parent/child pair is one service instance.

    child_ids = {int(row["pid"]) for row in matching_rows

                 if int(row.get("parent_pid", 0)) in matched_ids}

    actual_pids = sorted(matched_ids - child_ids)

    pid_row = next((row for row in inventory if int(row["pid"]) == expected_pid), None)

    if len(actual_pids) > 1:

        return {"running": True, "pid": expected_pid, "actual_pids": actual_pids,

                "severity": "WARNING", "source": "COMMAND_LINE",

                "label": f"WARNING · MULTIPLE INSTANCES · PIDs {','.join(map(str, actual_pids))}"}

    if len(actual_pids) == 1:

        actual = actual_pids[0]

        if expected_pid == actual or expected_pid in child_ids:

            return {"running": True, "pid": actual, "actual_pids": actual_pids,

                    "severity": "OK", "source": "PID_AND_COMMAND_LINE",

                    "label": f"RUNNING · PID {actual} · MATCH"}

        return {"running": True, "pid": actual, "actual_pids": actual_pids,

                "severity": "WARNING", "source": "COMMAND_LINE",

                "label": f"WARNING · PID FILE MISMATCH · actual PID {actual}"}

    if expected_pid is not None and pid_row is not None:

        return {"running": False, "pid": expected_pid, "actual_pids": [],

                "severity": "CRITICAL", "source": "PID_AND_COMMAND_LINE",

                "label": f"CRITICAL · PID {expected_pid} IDENTITY MISMATCH"}

    return {"running": False, "pid": None, "actual_pids": [], "severity": "STOPPED",

            "source": "COMMAND_LINE", "label": "STOPPED"}





def read_json(path: Path) -> dict:

    try:

        return json.loads(path.read_text(encoding="utf-8"))

    except (FileNotFoundError, json.JSONDecodeError, OSError):

        return {}





def active_runtime_configuration(root: Path, ws_config: dict,

                                 inventory: list[dict]) -> dict:

    """Resolve the REST settings selected by the running bridge process."""

    rest_dir = root / "bybit_rest_triangle_purchase_v0_1"

    bridge_row = next(

        (row for row in inventory

         if command_runs_script(str(row.get("command", "")), "opportunity_bridge.py")),

        None,

    )

    bridge_path = None

    active_marker = read_json(rest_dir / "run" / "active_bridge_config.json")

    marker_path = active_marker.get("bridge_config_path")

    if marker_path:

        bridge_path = Path(marker_path)

    if bridge_path is None and bridge_row:

        command = str(bridge_row.get("command", ""))

        match = re.search(r'--config(?:=|\s+)(?:"([^"]+)"|(\S+))', command, re.I)

        if match:

            bridge_path = Path(match.group(1) or match.group(2))

            if not bridge_path.is_absolute():

                bridge_path = rest_dir / bridge_path

    if bridge_path is None:

        explicit = os.environ.get("ARBITRAGE_ACTIVE_BRIDGE_CONFIG")

        if explicit:

            bridge_path = Path(explicit)

            if not bridge_path.is_absolute():

                bridge_path = rest_dir / bridge_path

    bridge_config = read_json(bridge_path) if bridge_path else {}

    marker_rest_path = active_marker.get("rest_config_path")

    rest_name = bridge_config.get("rest_config")

    if marker_rest_path:

        rest_path = Path(marker_rest_path)

    else:

        rest_path = (bridge_path.parent / rest_name if bridge_path and rest_name

                     else rest_dir / "config.json")

    rest_config = read_json(rest_path)

    return {

        "environment": ws_config.get("environment", rest_config.get("environment", "unknown")),

        "dry_run": bool(rest_config.get("dry_run", True)),

        "execute": bool(rest_config.get("execute", False)),

        "bridge_config_path": str(bridge_path) if bridge_path else "NOT_RUNNING_OR_UNRESOLVED",

        "rest_config_path": str(rest_path),

    }





def visible_financial(value, *, calculation_complete: bool = True, suffix: str = "") -> str:

    """Hide legacy internal sentinel values from all dashboard financial fields."""

    if value is None or not calculation_complete:

        return "N/A"

    try:

        numeric = float(value)

    except (TypeError, ValueError):

        return "N/A"

    if numeric <= -99.999999:

        return "N/A"

    return f"{numeric:+.6f}{suffix}"





def sanitize_display_text(text: str) -> str:

    """Replace legacy sentinel financial values while retaining their reason text."""

    text = re.sub(r'(?i)(profit(?:_percent)?|net_profit|actual_depth_profit)=-(?:100(?:\.0+)?)(%?)',

                  r'\1=N/A', text)

    text = re.sub(r'(?i)(profit_amount|net_profit|net)=-(?:300(?:\.0+)?)\s*(USDT)?',

                  lambda match: f"{match.group(1)}=N/A" +

                  (f" {match.group(2)}" if match.group(2) else ""), text)

    return text





def recent_jsonl(path: Path, limit: int = 10) -> list[dict]:

    if not path.exists():

        return []

    records = []

    for line in reversed(path.read_text(encoding="utf-8", errors="replace").splitlines()):

        try:

            item = json.loads(line)

        except json.JSONDecodeError:

            continue

        records.append({

            "type": "REST CHECK / TRADE",

            "timestamp": datetime.fromtimestamp(int(item.get("detected_at_ms", 0)) / 1000, timezone.utc).isoformat() if item.get("detected_at_ms") else "",

            "triangle": ">".join(leg.get("symbol", "") for leg in item.get("legs", [])),

            "ws_profit_percent": visible_financial(item.get("ws_projected_profit_percent",

                                                              item.get("theoretical_net_profit_percent")), suffix="%"),

            "ws_qty_result": item.get("ws_qty_result", "NOT_EVALUATED"),

            "rest_result": item.get("rest_status", ""),

            "rest_profit_percent": visible_financial(item.get("rest_profit_percent",

                                                                 item.get("theoretical_net_profit_percent")), suffix="%"),

            "status": item.get("rest_rejection") or item.get("event", ""),

        })

        if len(records) == limit:

            break

    return records





def completed_trade_totals(path: Path) -> dict:

    """Reconcile completed-trade P&L from final executor SUMMARY records."""

    summaries: dict[str, dict] = {}

    if path.exists():

        for line in path.read_text(encoding="utf-8", errors="replace").splitlines():

            try:

                item = json.loads(line)

            except json.JSONDecodeError:

                continue

            if item.get("event") == "SUMMARY" and item.get("opportunity_id"):

                summaries[item["opportunity_id"]] = item

    completed = [item for item in summaries.values() if item.get("success")]

    actual_pnl = 0.0

    for item in completed:

        value = item.get("final_portfolio_pnl_base")

        if value is None:

            final = item.get("actual_final_amount")

            percent = item.get("actual_profit_percent")

            try:

                final_value, pct = float(final), float(percent)

                value = final_value - final_value / (1.0 + pct / 100.0)

            except (TypeError, ValueError, ZeroDivisionError):

                value = 0

        actual_pnl += float(value)

    return {

        "completed_trade_count": len(completed),

        "cumulative_actual_profit": f"{actual_pnl:.8f}",

        "base_currency": next((item.get("base_currency") for item in completed

                               if item.get("base_currency")), "USDT"),

    }





def recent_triangle_audits(path: Path, limit: int = 25, decision: str | None = None) -> list[dict]:

    """Read newest complete calculation audits without exposing malformed rows."""

    if not path.exists():

        return []

    records = []

    seen_ids: set[str] = set()

    history_paths = [path]

    history_paths.extend(sorted(

        path.parent.glob(path.name + ".*"),

        key=lambda candidate: int(candidate.suffix[1:]) if candidate.suffix[1:].isdigit() else 10**9,

    ))

    lines = (

        line

        for history_path in history_paths

        for line in reversed(history_path.read_text(

            encoding="utf-8", errors="replace",

        ).splitlines())

    )

    for line in lines:

        try:

            item = json.loads(line)

        except json.JSONDecodeError:

            continue

        opportunity_id = str(item.get("opportunity_id") or "")

        if not opportunity_id or opportunity_id in seen_ids or not item.get("executive_summary"):

            continue

        seen_ids.add(opportunity_id)

        summary = item["executive_summary"]

        calculations = item.get("calculations", {})

        screener_calculation = calculations.get("ws_book_ticker_top", {})

        ws_calculation = calculations.get("ws_depth20_executable", {})

        rest_calculation = calculations.get("rest_depth_executable", {})

        if decision and str(summary.get("decision", "")).upper() != decision.upper():

            continue

        complete = bool(summary.get("calculation_complete", True))

        failed_stage = summary.get("failed_stage")

        if not failed_stage:

            failed_stage = (f"LEG_{summary.get('failed_leg')}" if summary.get("failed_leg")

                            else "FINAL_PROFIT_CHECK")

        records.append({

            **item,

            "timestamp": item.get("timestamp_utc", ""),

            "start": summary.get("starting_amount", ""),

            "final": summary.get("final_amount", ""),

            "net": visible_financial(summary.get("net_profit"), calculation_complete=complete),

            "net_percent": visible_financial(summary.get("net_profit_percent"),

                                               calculation_complete=complete, suffix="%"),

            "screener_projected_percent": visible_financial(

                screener_calculation.get("profit_percent"), suffix="%",

            ),

            "screener_net_profit": visible_financial(

                screener_calculation.get("net_profit"),

            ),

            "ws_projected_percent": visible_financial(

                ws_calculation.get("profit_percent"), suffix="%",

            ),

            "rest_projected_percent": visible_financial(

                rest_calculation.get("profit_percent"), suffix="%",

            ),

            "decision": summary.get("decision", ""),

            "failed": (f"{failed_stage} · {summary.get('failure_reason')}"

                       if summary.get("failure_reason") else "NONE"),

            "source": item.get("final_decision_source", ""),

            "rest_status": item.get("rest_status", "NOT_REQUIRED"),

        })

        if len(records) >= limit:

            break

    return records





def execution_outcomes(rest: Path, ledger: Path | None = None,

                       bridge_config_path: Path | None = None) -> dict[str, dict]:

    """Build auditable execution outcomes keyed by the handoff opportunity ID."""

    outcomes: dict[str, dict] = {}

    ledger = ledger or (rest / "logs/rest_trade_ledger.jsonl")

    if ledger.exists():

        for line in ledger.read_text(encoding="utf-8", errors="replace").splitlines():

            try:

                item = json.loads(line)

            except json.JSONDecodeError:

                continue

            opportunity_id = item.get("opportunity_id")

            if not opportunity_id:

                continue

            outcome = outcomes.setdefault(opportunity_id, {

                "trade_outcome": "NOT COMPLETED", "trade_stage": "EXECUTION",

                "trade_reason": "No final execution summary", "orders_submitted": 0,

                "execution_events": [],

            })

            if item.get("event") in {"LEG", "BACKOUT"}:

                outcome["orders_submitted"] += 1

                # Preserve the exchange response for the dashboard's actual-execution

                # ledger.  These are facts about submitted orders, not projections.

                outcome["execution_events"].append(dict(item))

            if item.get("event") == "EXECUTOR_START":

                outcome["pipeline_timing"] = {

                    "scanner_detected_at_ms": item.get("scanner_detected_at_ms"),

                    "bridge_claimed_at_ms": item.get("bridge_claimed_at_ms"),

                    "bridge_executor_invoked_at_ms": item.get("bridge_executor_invoked_at_ms"),

                    "executor_started_at_ms": item.get("executor_started_at_ms"),

                }

            if item.get("event") in {"REST_EXECUTION_GATE", "GATE2_FAST_PATH"}:

                outcome["rest_execution_gate"] = {

                    "status": item.get("status", "UNKNOWN"),

                    "reason": item.get("reason", "UNKNOWN"),

                    "depth": item.get("depth"),

                    "decision_at_ms": item.get("decision_at_ms"),

                    "rest_started_at_ms": item.get("rest_started_at_ms"),

                    "books_fetched_at_ms": item.get("books_fetched_at_ms"),

                    "rest_total_ms": item.get("rest_total_ms"),

                    "rest_fetch_ms": item.get("rest_fetch_ms"),

                    "rest_calculation_ms": item.get("rest_calculation_ms"),

                    "rest_rules_lookup_ms": item.get("rest_rules_lookup_ms"),

                    "rest_local_calculation_ms": item.get("rest_local_calculation_ms"),

                    "book_ages_ms": item.get("book_ages_ms", []),

                    "book_skew_ms": item.get("book_skew_ms"),

                    "book_snapshots": item.get("book_snapshots", []),

                    "profit_percent": item.get("profit_percent"),

                    "final_amount": item.get("final_amount"),

                    "legs": item.get("legs", []),

                    "terminal_reason_code": item.get("terminal_reason_code"),

                    "progressive_attempts": item.get("progressive_attempts", []),

                    "rest_request_weight": item.get("rest_request_weight", 0),

                }

                if item.get("status") != "PASS":

                    outcome.update(

                        trade_outcome="NOT EXECUTED",

                        trade_stage=("GATE 2 FAST PATH" if item.get("event") == "GATE2_FAST_PATH"

                                     else "REST EXECUTION GATE"),

                        trade_reason=item.get("reason") or "REST_EXECUTION_GATE_FAILED",

                    )

            if item.get("event") == "LEG" and item.get("status") != "FILLED":

                outcome["trade_reason"] = (

                    f"Leg {item.get('leg', '?')} order {item.get('status', 'FAILED')}"

                )

            if item.get("event") == "BACKOUT":

                prior_reason = outcome.get("trade_reason", "Execution leg failed")

                if item.get("status") == "FILLED":

                    outcome.update(

                        trade_outcome="BACKED OUT", trade_stage="BACKOUT",

                        trade_reason=f"{prior_reason}; acquired holding successfully reversed",

                    )

                else:

                    outcome.update(

                        trade_outcome="MANUAL RECOVERY REQUIRED", trade_stage="RECOVERY",

                        trade_reason=f"{prior_reason}; backout order {item.get('status', 'FAILED')}",

                    )

            if item.get("event") == "SUMMARY":

                if item.get("manual_recovery"):

                    outcome.update(

                        trade_outcome="MANUAL RECOVERY REQUIRED", trade_stage="RECOVERY",

                        trade_reason=item.get("failure") or item.get("status") or "Unresolved exposure",

                    )

                elif item.get("success"):

                    outcome.update(

                        trade_outcome="SUCCESSFUL TRADE", trade_stage="COMPLETE",

                        trade_reason="All three orders filled and reconciled",

                    )

                elif item.get("backed_out"):

                    outcome.update(

                        trade_outcome="BACKED OUT", trade_stage="BACKOUT",

                        trade_reason=item.get("failure") or "Execution failed; exposure was reversed",

                    )

                else:

                    outcome.update(

                        trade_outcome="EXECUTION FAILED", trade_stage="EXECUTION",

                        trade_reason=item.get("failure") or item.get("status") or "Execution did not complete",

                    )

                outcome["actual_profit_percent"] = item.get("actual_profit_percent")

                outcome["actual_final_amount"] = (

                    item.get("final_portfolio_value_base")

                    if item.get("final_portfolio_value_base") is not None

                    else item.get("actual_final_amount", item.get("final_amount"))

                )

                outcome["actual_net_profit"] = item.get("final_portfolio_pnl_base")

                outcome["ledger_terminal_authoritative"] = True

            if item.get("event") == "DRY_RUN_SUMMARY":

                if item.get("success"):

                    outcome.update(

                        trade_outcome="DRY RUN VALIDATED", trade_stage="DRY RUN",

                        trade_reason="Fresh REST execution gate passed; no orders submitted",

                    )

                else:

                    outcome.update(

                        trade_outcome="DRY RUN REJECTED", trade_stage="REST EXECUTION GATE",

                        trade_reason=(item.get("rest_rejection")

                                      or "Fresh REST execution gate rejected"),

                    )

                outcome["orders_submitted"] = 0



    bridge_config_path = bridge_config_path or (rest / "bridge_config.json")

    bridge_config = read_json(bridge_config_path)

    bridge_config_dir = bridge_config_path.parent

    bridge_log = tail_text(

        bridge_config_dir / bridge_config.get("log_file", "logs/opportunity_bridge.log"),

        max_lines=2000, max_bytes=2_000_000,

    )

    failed = re.compile(

        r"Executor failed for opportunity_(?P<id>[0-9a-f]+)\.json .*?stderr=(?P<reason>.*)$"

    )

    preflight = re.compile(

        r"Preflight freshness rejection \(no order submitted\): "

        r"opportunity_(?P<id>[0-9a-f]+)\.json .*?stderr=(?P<reason>.*)$"

    )

    for line in bridge_log.splitlines():

        match = preflight.search(line)

        if match:

            outcome = outcomes.setdefault(match["id"], {

                "orders_submitted": 0, "execution_events": [],

            })

            if outcome.get("rest_execution_gate"):

                outcome.update(

                    trade_outcome="NOT EXECUTED", trade_stage="REST EXECUTION GATE",

                    trade_reason=(

                        outcome["rest_execution_gate"].get("reason")

                        or match["reason"].strip()

                    ),

                )

            else:

                outcome.update(

                    trade_outcome="NOT EXECUTED", trade_stage="PREFLIGHT",

                    trade_reason=match["reason"].strip(),

                )

            continue

        match = failed.search(line)

        if match:

            outcome = outcomes.setdefault(match["id"], {

                "orders_submitted": 0, "execution_events": [],

            })

            # A non-zero executor exit can occur after orders and recovery have

            # already started.  Ledger facts outrank the bridge process status.

            if not outcome.get("execution_events") and not outcome.get("orders_submitted"):

                outcome.update(

                    trade_outcome="NOT EXECUTED", trade_stage="PREFLIGHT",

                    trade_reason=match["reason"].strip() or "EXECUTOR_FAILED_BEFORE_ORDER",

                )



    processed_dir = bridge_config_dir / bridge_config.get("processed_dir", "archive/processed")

    failed_dir = bridge_config_dir / bridge_config.get("failed_dir", "archive/failed")

    expired_dir = bridge_config_dir / bridge_config.get("expired_dir", "archive/expired")

    payload_paths = list(processed_dir.glob("opportunity_*.json"))

    payload_paths.extend(failed_dir.glob("opportunity_*.json*"))

    for payload_path in payload_paths:

        payload = read_json(payload_path)

        opportunity_id = payload.get("opportunity_id")

        if opportunity_id not in outcomes:

            continue

        outcomes[opportunity_id].update({

            "triangle": ">".join(leg.get("symbol", "") for leg in payload.get("legs", [])),

            "detected_at_ms": payload.get("detected_at_ms"),

            "planned_profit_percent": payload.get("planned_profit_percent"),

        })

        payload_legs = {

            int(leg.get("leg", index)): leg

            for index, leg in enumerate(payload.get("legs", []), 1)

        }

        last_acquired_asset = None

        for event in outcomes[opportunity_id].get("execution_events", []):

            if event.get("event") == "LEG":

                planned = payload_legs.get(int(event.get("leg") or 0), {})

                event.setdefault("symbol", planned.get("symbol"))

                event.setdefault("side", planned.get("side"))

                event.setdefault("asset_in", planned.get("asset_in") or event.get("available_input_asset"))

                event.setdefault("asset_out", planned.get("asset_out") or event.get("output", {}).get("asset"))

                if event.get("status") == "FILLED":

                    last_acquired_asset = event.get("output", {}).get("asset")

            elif event.get("event") == "BACKOUT":

                event.setdefault("asset_in", last_acquired_asset)

                event.setdefault("asset_out", event.get("output", {}).get("asset"))

                if event.get("status") == "FILLED" and event.get("output", {}).get("asset"):

                    last_acquired_asset = event.get("output", {}).get("asset")

    for payload_path in expired_dir.glob("opportunity_*.json*"):

        if not (

            payload_path.name.endswith(".json")

            or payload_path.name.endswith(".json.expired")

        ):

            continue

        payload = read_json(payload_path)

        opportunity_id = payload.get("opportunity_id")

        if not opportunity_id:

            continue

        outcomes[opportunity_id] = {

            "trade_outcome": "NOT EXECUTED",

            "trade_stage": "BRIDGE",

            "trade_reason": "Opportunity expired before bridge processing",

            "orders_submitted": 0,

            "triangle": ">".join(leg.get("symbol", "") for leg in payload.get("legs", [])),

            "detected_at_ms": payload.get("detected_at_ms"),

            "planned_profit_percent": payload.get("planned_profit_percent"),

            "pipeline_timing": {

                "scanner_detected_at_ms": payload.get("detected_at_ms"),

                "bridge_claimed_at_ms": payload.get("bridge_claimed_at_ms"),

                "bridge_executor_invoked_at_ms": payload.get("bridge_executor_invoked_at_ms"),

                "executor_started_at_ms": None,

            },

        }

    return outcomes





def classify_opportunity_lifecycle(outcome_name: str, stage: str, reason: str) -> tuple[str, str, str, str]:

    """Canonical WebSocket → REST → execution truth table for qualified opportunities."""

    if outcome_name == "SUCCESSFUL TRADE":

        return "PASS", "PASS", "PASS", "SUCCESSFUL TRADE"

    if outcome_name == "MANUAL RECOVERY REQUIRED":

        return "PASS", "PASS", "MANUAL RECOVERY", "MANUAL RECOVERY REQUIRED"

    if outcome_name == "BACKED OUT":

        return "PASS", "PASS", "BACKED OUT", "BACKED OUT"

    if outcome_name == "EXECUTION FAILED":

        return "PASS", "PASS", "FAIL", "EXECUTION FAILED"

    if outcome_name == "DRY RUN VALIDATED":

        return "PASS", "PASS", "DRY RUN", "DRY RUN VALIDATED"

    if outcome_name == "DRY RUN REJECTED":

        return "PASS", "FAIL", "REST GATE REJECTED", "REST-REJECTED OPPORTUNITY"

    if outcome_name == "NOT EXECUTED":

        if is_rest_capacity_reason(reason):

            return "PASS", "DEFERRED", "NOT STARTED", "QUALIFIED — REST PENDING"

        if str(stage).upper() == "HANDOFF":

            return "PASS", "NOT CALLED", "NOT STARTED", "QUALIFIED — HANDOFF REJECTED"

        if str(stage).upper() == "BRIDGE" and "EXPIRED" in str(reason).upper():

            return "PASS", "NOT CALLED", "NOT STARTED", "QUALIFIED — EXPIRED"

        return "PASS", "FAIL", "NOT STARTED", "REST-REJECTED OPPORTUNITY"

    if outcome_name == "AUDIT WARNING":

        return "PASS", "UNKNOWN", "UNKNOWN", "EXECUTION OUTCOME UNKNOWN"

    return "PASS", "UNKNOWN", "UNKNOWN", "NOT COMPLETED"





def handoff_failure_category(row: dict) -> str:

    """Preserve the actionable transport failure hidden by a generic handoff reason."""

    if row.get('handoff_skip_code') in ('ALL_EXECUTORS_BUSY','REST_CAPACITY_UNAVAILABLE'):

        return row['handoff_skip_code']

    detail = str(row.get("executor_error") or "").upper()

    generic = str(row.get("handoff_reason") or "HANDOFF_SKIPPED").upper()

    if "EXECUTOR_RATE_LIMITED" in detail or "REST IP-WEIGHT" in detail:

        return "REST_WEIGHT_LIMIT"

    if "EXECUTOR_BUSY" in detail:

        return "EXECUTOR_BUSY"

    if "ACK" in detail and "TIMEOUT" in detail:

        return "ACK_TIMEOUT"

    if "TTL" in detail or "EXPIRED" in detail:

        return "EXPIRED_BEFORE_DISPATCH"

    if "CONNECTION" in detail or "UNAVAILABLE" in detail:

        return "EXECUTOR_UNAVAILABLE"

    return generic





def is_execution_rest_record(row: dict) -> bool:

    """Return whether a qualified row reached execution-agent validation or execution."""

    return bool(row.get("rest_execution_gate")) or row.get("trade_stage") in {

        "PREFLIGHT", "REST", "REST EXECUTION GATE", "DRY RUN",

        "EXECUTION", "BACKOUT", "RECOVERY", "COMPLETE",

    }





def apply_execution_outcomes(rows: list[dict], outcomes: dict[str, dict]) -> list[dict]:

    """Attach exact IDs, with a narrow legacy time/triangle match for pre-RC5 evidence."""

    def normalize_legacy_executor_direct_terminal(row: dict) -> dict:

        """Repair RC48 audit presentation without altering the immutable source log."""

        rest_status = str(row.get("rest_status") or "").upper()

        selection = row.get("rest_selection") or {}

        final_legs = row.get("final_legs") or []

        leaked = (

            "PRIORITY_WAIT" in rest_status

            and selection.get("policy") == "HIGHEST_BOOK_TICKER_PROFIT_ELIGIBLE_THIS_SWEEP"

            and not (row.get("source_snapshots") or [])

            and bool(final_legs)

            and all(

                str(leg.get("result") or "").startswith("NOT_EVALUATED")

                for leg in final_legs

            )

            and not row.get("execution_agent_id")

        )

        if not leaked:

            return row

        normalized = dict(row)

        summary = dict(normalized.get("executive_summary") or {})

        summary.update({

            "decision": "DROP_SOURCE_UNHEALTHY",

            "failed_stage": "GATE_2_SOURCE_INTEGRITY",

            "failure_reason": "GATE2_SOURCE_SNAPSHOT_UNAVAILABLE",

        })

        normalized.update({

            "executive_summary": summary,

            "rest_status": "NOT_APPLICABLE",

            "scanner_qualification_basis": "GATE2_SOURCE_INTEGRITY_TERMINAL",

            "gate2_decision": "DROP_SOURCE_UNHEALTHY",

            "gate2_reason": "GATE2_SOURCE_SNAPSHOT_UNAVAILABLE",

            "handoff_status": "NOT_APPLICABLE",

            "handoff_reason": "GATE2_SOURCE_INTEGRITY_TERMINAL",

            "execution_agent_id": "NOT ASSIGNED — GATE 2 TERMINAL",

        })

        return normalized



    def depth_failure_reason(legs: list[dict], *, complete_profit=None,

                             target_profit=None) -> str:

        """Explain a depth result without disguising an attempted check as N/A."""

        failed = next((leg for leg in legs if str(leg.get("result")) != "PASS"), None)

        if failed:

            leg_number = failed.get("leg", "?")

            symbol = failed.get("symbol", "UNKNOWN")

            result = str(failed.get("result") or "FAILED").replace("REJECT_", "").replace("_", " ")

            required = failed.get("required_input_qty")

            consumed = failed.get("consumed_input_qty")

            available = failed.get("available_input_qty")

            values = []

            if consumed is not None and required is not None:

                values.append(f"used {float(consumed):.8f}/{float(required):.8f}")

            if available is not None:

                values.append(f"available {float(available):.8f}")

            detail = f" ({'; '.join(values)})" if values else ""

            return f"L{leg_number} {symbol}: {result}{detail}"

        if legs and complete_profit is not None and target_profit is not None:

            if float(complete_profit) < float(target_profit):

                return (

                    f"ALL 3 LEGS FILLED; NET {float(complete_profit):+.6f}% "

                    f"BELOW TARGET {float(target_profit):.6f}%"

                )

        return "ALL 3 LEGS AND PROFIT RULES PASSED" if legs else "NOT EVALUATED"



    def rest_selection_reason(selection: dict) -> str:

        rank = selection.get("candidate_rank")

        count = selection.get("eligible_candidate_count")

        limit = selection.get("selection_limit")

        selected = selection.get("selected_triangles") or []

        if not selected and selection.get("selected_triangle"):

            selected = [selection["selected_triangle"]]

        rank_text = f"; ELIGIBLE RANK {rank}" if rank else ""

        if rank and count:

            rank_text = f"; ELIGIBLE RANK {rank} OF {count}"

        if selected:

            selected_text = "; SELECTED " + ", ".join(

                f"RANK {index}: {triangle}" for index, triangle in enumerate(selected, 1)

            )

        elif limit:

            selected_text = f"; SELECTED RANKS 1-{limit}"

        else:

            winner = selection.get("selected_triangle")

            winner_profit = selection.get("selected_profit_percent")

            selected_text = (

                f"; SELECTED {winner} ({float(winner_profit):+.6f}%)"

                if winner and winner_profit is not None else ""

            )

        return f"REST RESCUE NOT SELECTED THIS SWEEP{rank_text}{selected_text}"



    def attach_stage_display_fields(enriched: dict) -> dict:

        """Keep scanner REST, purchase REST gate and exchange execution distinct."""

        summary = enriched.get("executive_summary", {})

        calculations = enriched.get("calculations", {})

        ws_legs = enriched.get("websocket", {}).get("legs", []) or []

        ws_profit = calculations.get("ws_depth20_executable", {}).get("profit_percent")

        target_profit = summary.get("target_profit_percent")

        ws_complete = len(ws_legs) == 3 and all(

            str(leg.get("result")) == "PASS" for leg in ws_legs

        )

        gate2_refresh_status, gate2_refresh_reason = gate2_refresh_evidence(enriched)

        if gate2_refresh_status == "GATE2_REFRESH_TIMEOUT":

            ws_depth_check = "REFRESH TIMEOUT — NOT CALCULATED"

            ws_depth_reason = gate2_refresh_reason or "GATE2_REFRESH_TIMEOUT"

        elif gate2_inconclusive_evidence(enriched)[0]:

            ws_depth_check = "INCONCLUSIVE — NOT CALCULATED"

            ws_depth_reason = gate2_inconclusive_evidence(enriched)[1]

        else:

            ws_depth_check = (

                "CHECKED — COMPLETE" if ws_complete

                else "CHECKED — INCOMPLETE" if ws_legs

                else "NOT CHECKED"

            )

            ws_depth_reason = depth_failure_reason(

                ws_legs, complete_profit=ws_profit, target_profit=target_profit,

            )

        scanner_status = str(enriched.get("rest_status") or "NOT_REQUIRED").upper()

        scanner_evaluated = bool(

            enriched.get("rest", {}).get("evaluated") or enriched.get("rest_attempts")

        )

        rest_legs = enriched.get("rest", {}).get("legs", []) or []

        rest_profit = calculations.get("rest_depth_executable", {}).get("profit_percent")

        if scanner_evaluated:

            scanner_rest_result = "PASS" if scanner_status.startswith("PASS") else "FAIL"

            scanner_rest_reason = depth_failure_reason(

                rest_legs, complete_profit=rest_profit, target_profit=target_profit,

            )

        elif scanner_status == "BYPASSED_TO_EXECUTION_AGENT":

            scanner_rest_result = "BYPASSED"

            scanner_rest_reason = (

                "Gate 2 WS fast path; no REST required"

                if enriched.get('scanner_qualification_basis') == 'GATE2_WS_FAST_PATH'

                else "Gate 3 REST re-evaluation delegated to execution agent"

            )

        elif scanner_status == "NOT_APPLICABLE":

            scanner_rest_result = "NOT APPLICABLE"

            scanner_rest_reason = enriched.get('gate2_reason') or 'No agent handoff'

        elif scanner_status in {"NOT_REQUIRED", "NOT_CALLED", ""}:

            scanner_rest_result = "N/A"

            scanner_rest_reason = "NOT REQUIRED"

        elif "PRIORITY_WAIT" in scanner_status:

            scanner_rest_result = "NOT EVALUATED"

            selection = enriched.get("rest_selection") or {}

            scanner_rest_reason = rest_selection_reason(selection)

        elif any(marker in scanner_status for marker in (

            "DEFER", "COOLDOWN", "WAIT", "CONCURRENCY", "WEIGHT", "RETRY",

        )):

            scanner_rest_result = "NOT EVALUATED"

            scanner_rest_reason = scanner_status.replace("_", " ")

        elif scanner_status.startswith("REJECT"):

            scanner_rest_result = "FAIL"

            scanner_rest_reason = depth_failure_reason(

                rest_legs, complete_profit=rest_profit, target_profit=target_profit,

            )

        else:

            scanner_rest_result = "N/A"

            scanner_rest_reason = scanner_status.replace("_", " ") or "NOT EVALUATED"



        gate = enriched.get("rest_execution_gate") or {}

        gate_status = str(gate.get("status") or "").upper()

        if gate_status == "PASS":

            purchase_gate_result = "PASS"

        elif gate_status:

            purchase_gate_result = "FAIL"

        elif enriched.get("executive_summary", {}).get("decision") == "REJECT":

            purchase_gate_result = "N/A"

        else:

            purchase_gate_result = "NOT STARTED"



        execution_result = str(enriched.get("execution_result") or "NOT STARTED")

        if gate_status and gate_status != "PASS" and int(enriched.get("orders_submitted") or 0) == 0:

            execution_result = "REST GATE REJECTED"

        # Keep the routing identity visible beside the execution result in all

        # opportunity tables.  Scanner audit records carry the agent ID when

        # the WebSocket handoff was accepted; older/unsent records remain

        # explicitly unassigned rather than inheriting a misleading default.

        execution_agent_id = enriched.get("execution_agent_id")

        if not execution_agent_id:

            execution_agent_id = gate.get("execution_agent_id") or gate.get("agent_id")

        if not execution_agent_id:

            for event in enriched.get("execution_events", []) or []:

                execution_agent_id = event.get("execution_agent_id") or event.get("agent_id")

                if execution_agent_id:

                    break

        enriched.update({

            "ws_depth_check": ws_depth_check,

            "ws_depth_reason": ws_depth_reason,

            "scanner_rest_result": scanner_rest_result,

            "scanner_rest_reason": scanner_rest_reason,

            "purchase_rest_gate_result": purchase_gate_result,

            "execution_result": execution_result,

            "execution_agent_id": execution_agent_id or "N/A",

        })

        return attach_actual_results(enriched)



    result = []

    for row in rows:

        row = normalize_legacy_executor_direct_terminal(row)

        summary = row.get("executive_summary", {})

        if summary.get("decision") in {"REJECT", "DROP_SOURCE_UNHEALTHY"}:

            failed_leg = summary.get("failed_leg")

            failed_stage = summary.get("failed_stage") or (f"LEG_{failed_leg}" if failed_leg else "SCANNER")

            rest_status = str(row.get("rest_status", "")).upper()

            if row.get("scanner_qualification_basis") == "GATE2_SOURCE_INTEGRITY_TERMINAL":

                rest_result = "NOT APPLICABLE"

                trade_outcome = "GATE 2 SOURCE REJECTED"

                trade_stage = "GATE_2_SOURCE_INTEGRITY"

                trade_reason = row.get("gate2_reason") or "GATE2_SOURCE_INTEGRITY_FAILED"

                final_classification = "GATE 2 SOURCE REJECTED — NO HANDOFF"

            elif "PRIORITY_WAIT" in rest_status:

                rest_result = "NOT EVALUATED"

                trade_outcome = "SCANNER REST NOT EVALUATED"

                trade_stage = "SCANNER REST RESCUE SELECTOR"

                selection = row.get("rest_selection") or {}

                trade_reason = rest_selection_reason(selection)

                final_classification = "SCREENING REJECTED — REST NOT EVALUATED"

            elif any(marker in rest_status for marker in (

                "DEFER", "COOLDOWN", "WAIT_RETRY", "CONCURRENCY", "WEIGHT", "RETRY_AFTER",

            )):

                rest_result = "NOT EVALUATED"

                trade_outcome = "SCANNER REST NOT EVALUATED"

                trade_stage = "REST SAFETY GATE"

                trade_reason = f"{rest_status or 'REST SAFETY GATE'} — NOT EVALUATED THIS CYCLE"

                final_classification = "SCREENING REJECTED — REST NOT EVALUATED"

            else:

                rest_result = "FAIL" if rest_status.startswith("REJECT") else "NOT CALLED"

                trade_outcome = "CALCULATION REJECTED"

                trade_stage = failed_stage

                trade_reason = summary.get("failure_reason") or "CALCULATION_RULE_NOT_MET"

                final_classification = "SCREENING REJECTED"

            enriched = dict(row)

            enriched.update({

                "execution_agent_id": enriched.get("execution_agent_id") or (

                    "NOT ASSIGNED — GATE 2 TERMINAL"

                    if row.get("scanner_qualification_basis") == "GATE2_SOURCE_INTEGRITY_TERMINAL"

                    else None

                ),

                "trade_outcome": trade_outcome,

                "trade_stage": trade_stage,

                "trade_reason": trade_reason,

                "orders_submitted": 0,

                "websocket_result": "FAIL",

                "rest_result": rest_result,

                "execution_result": "NOT STARTED",

                "final_classification": final_classification,

            })

            result.append(attach_stage_display_fields(enriched))

            continue

        if row.get("handoff_status") == "SKIPPED":

            enriched = dict(row)

            category = handoff_failure_category(row)

            enriched.update({

                "trade_outcome": "NOT EXECUTED", "trade_stage": "HANDOFF",

                "trade_reason": category,

                "handoff_failure_category": category,

                "handoff_failure_detail": row.get("executor_error") or row.get("handoff_reason"),

                "orders_submitted": 0,

            })

            states = classify_opportunity_lifecycle(

                enriched["trade_outcome"], enriched["trade_stage"], enriched["trade_reason"],

            )

            enriched.update(zip(

                ("websocket_result", "rest_result", "execution_result", "final_classification"), states,

            ))

            result.append(attach_stage_display_fields(enriched))

            continue

        outcome = outcomes.get(row.get("opportunity_id"))

        if outcome is None:

            try:

                row_ms = int(datetime.fromisoformat(row["timestamp"].replace("Z", "+00:00")).timestamp() * 1000)

            except (KeyError, TypeError, ValueError):

                row_ms = 0

            legacy_matches = [value for value in outcomes.values()

                              if value.get("triangle") == row.get("triangle")

                              and value.get("detected_at_ms")

                              and abs(int(value["detected_at_ms"]) - row_ms) <= 5_000]

            if len(legacy_matches) == 1:

                outcome = legacy_matches[0]

        enriched = dict(row)

        enriched.update(outcome or {

            "trade_outcome": "AUDIT WARNING", "trade_stage": "EXECUTION RECORD",

            "trade_reason": "Execution outcome is missing; attempt status cannot be proven", "orders_submitted": 0,

        })

        outcome_name = enriched["trade_outcome"]

        states = classify_opportunity_lifecycle(

            outcome_name, enriched.get("trade_stage", ""), enriched.get("trade_reason", ""),

        )

        enriched.update(zip(

            ("websocket_result", "rest_result", "execution_result", "final_classification"), states,

        ))

        result.append(attach_stage_display_fields(enriched))

    return result





def market_data_divergence_rows(record: dict) -> list[dict]:

    """Compare book-ticker, WS-depth and authoritative execution REST per leg."""

    ticker_legs = {

        leg.get("leg"): leg for leg in record.get("top_of_book", {}).get("legs", [])

    }

    ws_legs = {leg.get("leg"): leg for leg in record.get("websocket", {}).get("legs", [])}

    execution_gate = record.get("rest_execution_gate", {}) or {}

    execution_legs = execution_gate.get("legs", []) or []

    scanner_rest_legs = record.get("rest", {}).get("legs", []) or []

    authoritative_rest_legs = execution_legs or scanner_rest_legs

    rest_legs = {leg.get("leg"): leg for leg in authoritative_rest_legs}

    snapshots = record.get("source_snapshots", []) or []

    ticker_snapshots = {

        row.get("leg"): row for row in snapshots if row.get("source") == "WS_BOOK_TICKER"

    }

    ws_snapshots = {

        row.get("leg"): row for row in snapshots if row.get("source") == "WS_DEPTH20"

    }

    rest_requests = {

        row.get("symbol"): row for row in record.get("timeline", {}).get("rest_requests", [])

    }

    execution_requests = {

        row.get("leg"): row for row in execution_gate.get("book_snapshots", []) or []

    }



    def gap_ms(left, right):

        if not left or not right:

            return None

        try:

            left_dt = datetime.fromisoformat(str(left).replace("Z", "+00:00"))

            right_dt = datetime.fromisoformat(str(right).replace("Z", "+00:00"))

            return abs((right_dt - left_dt).total_seconds() * 1000.0)

        except (TypeError, ValueError):

            return None



    rows = []

    for leg_no in (1, 2, 3):

        ticker = ticker_legs.get(leg_no, {})

        ws = ws_legs.get(leg_no, {})

        rest = rest_legs.get(leg_no, {})

        ticker_snapshot = ticker_snapshots.get(leg_no, {})

        ws_snapshot = ws_snapshots.get(leg_no, {})

        symbol = ticker.get("symbol") or ws.get("symbol") or rest.get("symbol") or ""

        request = execution_requests.get(leg_no, {}) or rest_requests.get(symbol, {})

        ticker_price = ticker.get("price")

        ws_price = ws.get("best_price")

        rest_price = rest.get("best_price") or rest.get("weighted_price")

        book_to_ws_price_delta_pct = None

        if ticker_price not in (None, 0) and ws_price is not None:

            book_to_ws_price_delta_pct = (float(ws_price) / float(ticker_price) - 1.0) * 100.0

        ws_to_rest_price_delta_pct = None

        if ws_price not in (None, 0) and rest_price is not None:

            ws_to_rest_price_delta_pct = (float(rest_price) / float(ws_price) - 1.0) * 100.0

        book_to_rest_price_delta_pct = None

        if ticker_price not in (None, 0) and rest_price is not None:

            book_to_rest_price_delta_pct = (float(rest_price) / float(ticker_price) - 1.0) * 100.0

        ticker_qty_ok = ticker.get("quantity_sufficient_at_level_one")

        ws_result = str(ws.get("result") or "NOT_EVALUATED")

        rest_result = str(rest.get("result") or "NOT_EVALUATED")

        if ticker_qty_ok is False:

            finding = "BOOK QTY INSUFFICIENT"

        elif "INSUFFICIENT_QTY" in ws_result or "QUANTITY_BUFFER" in ws_result:

            finding = "DEPTH QTY DIFFERS"

        elif "REJECT" in rest_result or "INSUFFICIENT_QTY" in rest_result:

            finding = "EXECUTION REST REJECTED"

        elif (ws_to_rest_price_delta_pct is not None

              and abs(ws_to_rest_price_delta_pct) >= 0.01):

            finding = "EXECUTION PRICE DIVERGENCE"

        elif (book_to_ws_price_delta_pct is not None

              and abs(book_to_ws_price_delta_pct) >= 0.01):

            finding = "PRICE DIVERGENCE"

        elif ws_result == "PASS" and rest_result == "PASS":

            finding = "CONFIRMED"

        else:

            finding = "NOT EVALUATED"

        mismatch = finding not in {"CONFIRMED", "NOT EVALUATED"}

        rows.append({

            "leg": leg_no,

            "symbol": symbol,

            "book_price": ticker_price,

            "book_available_qty": ticker.get("available_base_quantity"),

            "book_required_qty": ticker.get("required_base_quantity"),

            "book_qty_check": (

                "PASS" if ticker_qty_ok is True else "FAIL" if ticker_qty_ok is False else "N/A"

            ),

            "book_age_ms": ticker_snapshot.get("book_age_ms_at_candidate"),

            "book_update_id": ticker_snapshot.get("source_update_id"),

            "ws_price": ws_price,

            "ws_available_qty": ws.get("available_input_qty"),

            "ws_required_qty": ws.get("required_input_qty"),

            "ws_result": ws_result,

            "ws_age_ms": ws_snapshot.get("book_age_ms_at_candidate"),

            "ws_update_id": ws_snapshot.get("source_update_id"),

            "book_to_ws_gap_ms": gap_ms(

                ticker_snapshot.get("local_received_at_utc"),

                ws_snapshot.get("local_received_at_utc"),

            ),

            "book_to_ws_price_change_percent": book_to_ws_price_delta_pct,

            "ws_to_rest_price_change_percent": ws_to_rest_price_delta_pct,

            "book_to_rest_price_change_percent": book_to_rest_price_delta_pct,

            # Backward-compatible alias for existing exports.

            "price_delta_percent": book_to_ws_price_delta_pct,

            "rest_source": "EXECUTION_AGENT_REST" if execution_legs else "SCANNER_REST",

            "rest_price": rest_price,

            "rest_worst_price": rest.get("worst_price"),

            "rest_effective_price": rest.get("effective_fill_price") or rest.get("weighted_price"),

            "rest_available_qty": rest.get("available_input_qty", rest.get("available_input")),

            "rest_required_qty": rest.get("required_input_qty"),

            "rest_buffered_required_qty": rest.get("buffered_required_input_qty"),

            "rest_consumed_qty": rest.get("consumed_input_qty"),

            "rest_qty_coverage_percent": rest.get("quantity_coverage_percent"),

            "rest_buffer_coverage_percent": rest.get("buffer_coverage_percent"),

            "rest_output_after_fee": rest.get("output_after_fee"),

            "rest_output_asset": rest.get("output_asset") or rest.get("asset_out"),

            "rest_result": rest_result,

            "rest_reason": rest.get("reason"),

            "rest_rtt_ms": request.get("round_trip_ms", request.get("rtt_ms")),

            "finding": finding,

            "cause": (

                "CAUSE UNPROVEN — INDEPENDENT SNAPSHOTS"

                if mismatch else "SOURCES CONSISTENT" if finding == "CONFIRMED" else "N/A"

            ),

        })

    return rows





SCANNER_CHECK = re.compile(

    r"^(?P<timestamp>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:\.\d+)?Z).*"

    r"STATUS (?:BEST BELOW TARGET|SCANNER CHECK) profit=(?P<profit>[-+\d.]+)%.*"

    r"target=(?P<target>[-+\d.]+)% triangle=(?P<triangle>[^\s]+)(?: qty=(?P<qty>\S+))?"

)





def recent_scanner_checks(text: str, limit: int = 10) -> list[dict]:

    """Return the newest observation for each recently seen unique scanner triangle."""

    records = []

    seen_triangles = set()

    for line in text.splitlines():

        match = SCANNER_CHECK.search(line)

        if not match:

            continue

        triangle = match["triangle"]

        if triangle in seen_triangles:

            continue

        seen_triangles.add(triangle)

        records.append({

            "type": "SCANNER CHECK",

            "timestamp": match["timestamp"],

            "triangle": triangle,

            "ws_profit_percent": match["profit"],

            "ws_qty_result": match["qty"] or "PASS (depth + buffer)",

            "rest_result": "NOT RUN",

            "rest_profit_percent": "—",

            "status": f"BELOW TARGET {match['target']}%",

        })

        if len(records) == limit:

            break

    return records





def scanner_state_checks(state: dict, limit: int = 500) -> list[dict]:

    # Scanner state is an evaluation history, so an active market can append

    # the same triangle many times per second.  The dashboard widget is a

    # current-state summary: retain only the newest evaluation per triangle.

    latest_by_triangle: dict[str, dict] = {}

    for item in state.get("recent_checks", []):

        triangle = item.get("triangle", ">".join(item.get("symbols", [])))

        if not triangle:

            continue

        current = latest_by_triangle.get(triangle)

        if (current is None

                or str(item.get("timestamp_utc", ""))

                > str(current.get("timestamp_utc", ""))):

            latest_by_triangle[triangle] = item

    newest_unique = sorted(

        latest_by_triangle.values(),

        key=lambda item: str(item.get("timestamp_utc", "")),

        reverse=True,

    )[:limit]

    records = []

    for item in newest_unique:

        ws_profit = item.get("ws_projected_profit_percent", item.get("projected_profit_percent"))

        top_profit = item.get("top_projected_profit_percent", item.get("projected_profit_percent"))

        rest_profit = item.get("rest_projected_profit_percent")

        try:

            top_profit_amount = float(item.get("trade_amount")) * float(top_profit) / 100.0

        except (TypeError, ValueError):

            top_profit_amount = None

        ranking_profit = rest_profit if rest_profit is not None else ws_profit

        try:

            ranking_profit = float(ranking_profit)

            if ranking_profit <= -99.999999:

                ranking_profit = top_profit

        except (TypeError, ValueError):

            ranking_profit = top_profit

        def compact_reason(value: str) -> str:

            canonical = value.strip().replace("_", " ")

            return {

                "REJECT INSUFFICIENT QTY WITHIN PRICE LIMIT": "INSUF QTY @ PRICE",

                "REJECT QUANTITY BUFFER NOT MET": "QTY BUFFER NOT MET",

                "REJECT SLIPPAGE BOUNDARY": "PRICE LIMIT HIT",

                "TARGET PROFIT NOT MET": "TP NOT MET",

                "TOP PRICE TARGET NOT MET": "TP NOT MET",

                "MIN NET PROFIT NOT MET": "MIN NET NOT MET",

            }.get(canonical, canonical)



        ws_raw = str(item.get("websocket_result", item.get("result", ""))).strip()

        ws_upper = ws_raw.upper()

        if ws_upper.startswith("PENDING"):

            ws_result = "PENDING"

            ws_reason = ws_raw.split("·", 1)[-1].strip() if "·" in ws_raw else ws_raw

            ws_reason = compact_reason(ws_reason or "GATE 2 REFRESH PENDING")

        elif ws_upper.startswith("PASS"):

            ws_result, ws_reason = "PASS", "ALL CHECKS MET"

        elif ws_upper.startswith("INCONCLUSIVE"):

            ws_result = "INCONCLUSIVE"

            ws_reason = ws_raw.split("·", 1)[-1].strip() if "·" in ws_raw else ws_raw

        else:

            ws_result = "FAIL"

            ws_reason = ws_raw.split("·", 1)[-1].strip() if "·" in ws_raw else ws_raw

            ws_reason = compact_reason(ws_reason or "WEBSOCKET CHECKS NOT PASSED")



        qty_depth_status = str(item.get("qty_depth_status", "")).strip()

        qty_depth_upper = qty_depth_status.upper()

        rest_raw = str(item.get("rest_result", "NOT_CALLED")).strip()

        rest_upper = rest_raw.upper().replace("_", " ")

        deferred_reason = None

        if "GLOBAL_COOLDOWN" in qty_depth_upper:

            deferred_reason = "GLOBAL COOLDOWN"

        elif "WAIT_RETRY" in qty_depth_upper or "TRIANGLE_COOLDOWN" in qty_depth_upper:

            deferred_reason = "TRIANGLE COOLDOWN"

        elif "CONCURRENCY" in qty_depth_upper:

            deferred_reason = "CONCURRENCY LIMIT"

        elif "IP_WEIGHT" in qty_depth_upper:

            deferred_reason = "IP WEIGHT LIMIT"

        elif "LOCAL_WEIGHT" in qty_depth_upper:

            deferred_reason = "LOCAL WEIGHT LIMIT"

        elif "RETRY_AFTER" in qty_depth_upper:

            deferred_reason = "RETRY AFTER"

        priority_wait = "PRIORITY_WAIT" in qty_depth_upper



        if priority_wait and ("NOT CALLED" in rest_upper or "NOT REQUIRED" in rest_upper):

            rank = item.get("rest_priority_rank")

            count = item.get("rest_eligible_candidate_count")

            limit = item.get("rest_selection_limit")

            if rank and count and limit:

                rest_reason = f"NOT SELECTED THIS SWEEP — RANK {rank} OF {count}; SELECTED RANKS 1-{min(int(limit), int(count))}"

            else:

                rest_reason = "NOT SELECTED THIS SWEEP"

            rest_result = "NOT EVALUATED"

        elif deferred_reason and ("NOT CALLED" in rest_upper or "NOT REQUIRED" in rest_upper):

            rest_result, rest_reason = "DEFERRED", deferred_reason

        elif rest_upper == "NOT APPLICABLE":

            rest_result, rest_reason = "NOT CALLED", "NOT APPLICABLE"

        elif rest_upper == "BYPASSED TO EXECUTION AGENT":

            rest_result, rest_reason = "NOT CALLED", "BYPASSED TO EXECUTION AGENT"

        elif rest_upper.startswith("PASS"):

            rest_result, rest_reason = "PASS", "REST DEPTH CONFIRMED ALL REQUIRED CHECKS"

        elif "NOT CALLED" in rest_upper or "NOT REQUIRED" in rest_upper:

            rest_result, rest_reason = "NOT CALLED", "DID NOT USE"

        elif "DEFER" in rest_upper or "COOLDOWN" in rest_upper:

            rest_result, rest_reason = "DEFERRED", rest_raw

        else:

            rest_result, rest_reason = "FAIL", rest_raw or "REST CHECK DID NOT PASS"



        final_raw = str(item.get("result", "")).strip()

        final_upper = final_raw.upper()

        agent_pending = final_upper in {"EXECUTOR_FAST_PATH_PENDING", "EXECUTOR_REST_PENDING"}

        if final_upper in {"GATE2_REFRESH_WAIT", "GATE2 REFRESH WAIT"} or agent_pending:

            final_result = "PENDING"

        elif rest_result in {"DEFERRED", "QUEUED"}:

            final_result = rest_result

        else:

            final_result = "PASS" if final_upper in {"PASS", "ELIGIBLE", "QUALIFIED"} else "FAIL"

        if agent_pending:

            final_reason = final_raw + " — SEE OPPORTUNITY AUDIT FOR AGENT RESULT"

        elif final_result == "PENDING":

            final_reason = item.get("gate2_refresh_reason") or ws_reason

        elif final_result in {"DEFERRED", "QUEUED"}:

            final_reason = rest_reason

        elif final_result == "PASS":

            final_reason = "ALL CHECKS MET"

        elif final_upper in {"REJECT", "BELOW_TARGET", "TOP_PRICE_FAIL"}:

            final_reason = ws_reason

        else:

            final_reason = final_raw or ws_reason



        records.append({

            "type": "SCANNER CHECK",

            "timestamp": item.get("timestamp_utc", ""),

            "triangle": item.get("triangle", ">".join(item.get("symbols", []))),

            "trade_amount": item.get("trade_amount", ""),

            "base_currency": item.get("base_currency", "USDT"),

            "evaluation_id": item.get("evaluation_id", item.get("opportunity_id", "")),

            "opportunity_id": item.get("opportunity_id", item.get("evaluation_id", "")),

            "best_profit_percent": visible_financial(ranking_profit, suffix="%"),

            "top_profit_percent": visible_financial(top_profit, suffix="%"),

            "top_profit_amount": visible_financial(top_profit_amount),

            "ws_profit_percent": visible_financial(ws_profit, suffix="%"),

            "ws_qty_result": qty_depth_status,

            "websocket_result": ws_result,

            "websocket_reason": compact_reason(ws_reason),

            "rest_result": rest_result,

            "rest_reason": rest_reason.replace("_", " "),

            "rest_cooldown_until": (

                item.get("rest_cooldown_until_utc")

                if rest_reason in {"GLOBAL COOLDOWN", "TRIANGLE COOLDOWN"}

                else "N/A"

            ) or "N/A",

            "rest_profit_percent": visible_financial(

                item.get("rest_projected_profit_percent"), suffix="%"

            ),

            "status": final_result,

            "status_reason": compact_reason(final_reason),

            "recorded_rest_rank": item.get("rest_priority_rank"),

        })

    ordered = sorted(

        records,

        key=lambda row: (

            row["best_profit_percent"] != "N/A",

            float(row["best_profit_percent"].rstrip("%"))

            if row["best_profit_percent"] != "N/A" else 0,

            row["timestamp"],

        ),

        reverse=True,

    )

    queue_rank_by_triangle: dict[str, int] = {}

    for row in ordered:

        if row.get("recorded_rest_rank"):

            row["rest_queue_rank"] = row["recorded_rest_rank"]

            continue

        if row.get("rest_result") != "NOT EVALUATED":

            row["rest_queue_rank"] = "N/A"

            continue

        triangle = str(row.get("triangle", ""))

        if triangle not in queue_rank_by_triangle:

            queue_rank_by_triangle[triangle] = len(queue_rank_by_triangle) + 1

        row["rest_queue_rank"] = queue_rank_by_triangle[triangle]

    return ordered





def rest_depth_checks(state: dict, limit: int = 50) -> list[dict]:

    """Return bounded newest-first REST depth confirmation observations."""

    return [{

        "opportunity_id": item.get("opportunity_id", ""),

        "timestamp": item.get("timestamp_utc", ""),

        "triangle": item.get("triangle", ""),

        "trigger": item.get("trigger", ""),

        "stage": item.get("stage", ""),

        "books_fetched": item.get("books_fetched", ""),

        "weight": item.get("weight", ""),

        "legs": " | ".join(

            f"L{index} {status}" for index, status in

            enumerate(item.get("leg_statuses", []), 1)

        ),

        "failed": (f"LEG {item.get('failed_leg')} · {item.get('failure_reason')}"

                   if item.get("failed_leg") else "NONE"),

        "fulfilled": ("N/A" if item.get("fulfilled_percent") is None

                      else f"{float(item['fulfilled_percent']):.2f}%"),

        "best_price": item.get("best_price", ""),

        "worst_price": item.get("worst_price", ""),

        "profit": visible_financial(item.get("profit_percent"), suffix="%"),

        "status": item.get("status", ""),

    } for item in state.get("recent_checks", [])[:limit]]





def time_status(started_utc: datetime, timezone_name: str) -> dict:

    try:

        local_zone = ZoneInfo(timezone_name)

    except ZoneInfoNotFoundError:

        local_zone = datetime.now().astimezone().tzinfo

        timezone_name = str(local_zone)

    now_utc = datetime.now(timezone.utc)

    uptime = max(0, int((now_utc - started_utc).total_seconds()))

    days, remainder = divmod(uptime, 86400)

    hours, remainder = divmod(remainder, 3600)

    minutes, seconds = divmod(remainder, 60)

    return {

        "local_timezone": timezone_name,

        "current_local": now_utc.astimezone(local_zone).isoformat(timespec="seconds"),

        "current_utc": now_utc.isoformat(timespec="seconds"),

        "started_local": started_utc.astimezone(local_zone).isoformat(timespec="seconds"),

        "started_utc": started_utc.isoformat(timespec="seconds"),

        "uptime": f"{days}d {hours:02d}:{minutes:02d}:{seconds:02d}",

        "last_update_local": now_utc.astimezone(local_zone).isoformat(timespec="seconds"),

        "last_update_utc": now_utc.isoformat(timespec="seconds"),

    }





def latest_matching(text: str, pattern: str) -> str:

    return next(

        (line for line in text.splitlines() if re.search(pattern, line, re.I)),

        "No matching entry yet.",

    )





def current_run_lines(text: str, run_id: str) -> str:

    if not run_id:

        return "No active scanner run state."

    lines = [line for line in text.splitlines() if f"run={run_id}" in line]

    return "\n".join(lines) or "No entries for the current scanner run."





def qualified_opportunity_lines(rows: list[dict], empty_message: str) -> str:

    """Render only qualified opportunities; scanner rejects belong in Screener."""

    if not rows:

        return empty_message

    lines = []

    for row in sorted(rows, key=lambda item: item.get("timestamp", ""), reverse=True):

        lines.append(

            f"{row.get('timestamp', '')} opportunity_id={row.get('opportunity_id', '')} "

            f"triangle={row.get('triangle', '')} websocket={row.get('websocket_result', 'PASS')} "

            f"rest={row.get('rest_result', 'UNKNOWN')} execution={row.get('execution_result', 'UNKNOWN')} "

            f"final={row.get('final_classification', 'UNKNOWN')} reason={row.get('trade_reason', 'UNKNOWN')}"

        )

    return "\n".join(lines)





def latest_candidate_summary(row: dict | None) -> str:

    """Render the latest audited candidate as a compact, decision-complete status."""

    if not row:

        return "No audited opportunity candidates in the current scanner run."

    summary = row.get("executive_summary", {})

    failed_leg = summary.get("failed_leg") or row.get("trade_stage")

    failed = (

        f"LEG_{failed_leg}" if isinstance(failed_leg, int)

        else str(failed_leg or "NONE")

    )

    gate = row.get("rest_execution_gate") or {}

    fast_path = (

        gate.get("validation_mode") == "WS_FAST_PATH"

        or gate.get("gate_event") == "GATE2_FAST_PATH"

    )

    rest_display = (

        "NOT REQUIRED" if fast_path

        else str(gate.get("status") or row.get("rest_result") or "NOT CALLED")

    )

    if row.get("final_classification") in {"DRY RUN VALIDATED", "SUCCESSFUL TRADE"}:

        failed = "NONE"

    elif str(gate.get("status") or "").upper() == "FAIL":

        rejected = next((

            leg for leg in gate.get("legs", [])

            if str(leg.get("result") or "").upper()

            not in {"", "PASS", "NOT_EVALUATED"}

        ), None)

        failed = (

            f"LEG_{rejected.get('leg', 'UNKNOWN')}" if rejected is not None

            else str(row.get("trade_stage") or "EXECUTION-AGENT GATE")

        )

    complete = bool(summary.get("calculation_complete", True))

    net = visible_financial(summary.get("net_profit"), calculation_complete=complete)

    net_percent = visible_financial(

        summary.get("net_profit_percent"), calculation_complete=complete, suffix="%"

    )

    return (

        f"UTC: {row.get('timestamp', 'N/A')} · ID: {row.get('opportunity_id', 'N/A')}\n"

        f"Triangle: {row.get('triangle', 'N/A')}\n"

        f"WebSocket: {row.get('websocket_result', 'UNKNOWN')} · "

        f"REST: {rest_display} · "

        f"Execution: {row.get('execution_result', 'UNKNOWN')}\n"

        f"Final: {row.get('final_classification', 'UNKNOWN')} · "

        f"Source: {row.get('final_source') or row.get('source') or row.get('final_decision_source') or 'N/A'} · "

        f"Failed stage: {failed} · Reason: {row.get('trade_reason', 'NONE')}\n"

        f"Net: {net} USDT ({net_percent})"

    )





def gate3_order_book_health(records: list[dict], agent_services: dict[str, dict]) -> dict:

    """Project current/on-demand Gate-3 state from existing agent state and ledger evidence."""

    running_state = next((

        service.get("state", {}) for service in agent_services.values()

        if service.get("state", {}).get("busy")

        and service.get("state", {}).get("in_flight_validation_mode") == "DEEP_REST_REQUIRED"

    ), None)

    gate3_records = [

        row for row in records

        if (row.get("rest_execution_gate") or {}).get("gate_event") == "REST_EXECUTION_GATE"

        or (

            (row.get("rest_execution_gate") or {}).get("depth") is not None

            and (row.get("rest_execution_gate") or {}).get("validation_mode") != "WS_FAST_PATH"

        )

    ]

    latest = max(

        gate3_records,

        key=lambda row: int((row.get("rest_execution_gate") or {}).get("decision_at_ms") or 0),

        default=None,

    )

    gate = (latest or {}).get("rest_execution_gate", {}) or {}

    attempts = gate.get("progressive_attempts", []) or []

    lineage = next(

        (attempt.get("lineage", []) or [] for attempt in reversed(attempts)

         if attempt.get("lineage")),

        [],

    )

    lineage_passed = sum(1 for row in lineage if row.get("result") == "PASS")

    rest_authoritative = sum(

        row.get("result") == "GATE2_NOT_AVAILABLE_REST_AUTHORITATIVE" for row in lineage

    )

    freshness = (

        f"{lineage_passed}/{len(lineage)} >= WS"

        if lineage and lineage_passed == len(lineage)

        else f"{lineage_passed}/{len(lineage)} >= WS" if lineage

        else None

    )

    if rest_authoritative:

        comparable = len(lineage) - rest_authoritative

        freshness = (

            f"{lineage_passed}/{comparable} >= WS · " if comparable else ""

        ) + f"{rest_authoritative}/{len(lineage)} fresh REST authoritative (Gate 2 lineage unavailable)"

    status = str(gate.get("status") or "").upper()

    reason = str(gate.get("reason") or "")

    state = (

        "RUNNING" if running_state else

        "ERROR" if status == "ERROR" or "PROCESSOR_ERROR" in reason.upper() else

        "IDLE"

    )

    return {

        "mode": "ON DEMAND",

        "state": state,

        "last_gate3_at_ms": gate.get("decision_at_ms"),

        "last_gate3_triangle": (

            running_state.get("in_flight_triangle") if running_state

            else (latest or {}).get("triangle")

        ),

        "last_depth": gate.get("depth"),

        "last_rest_rtt_ms": gate.get("rest_fetch_ms"),

        "freshness": freshness,

        "last_result": status or None,

        "last_reason": reason or None,

    }



def collect(root: Path) -> dict:

    ws = root / "bybit_ws_sanity_v0_2"

    rest = root / "bybit_rest_triangle_purchase_v0_1"

    scanner_state = read_json(ws / "state/scanner_state.json")

    rest_depth_state = read_json(ws / "state/rest_depth_fallback_state.json")

    if scanner_state.get('execution_agents'):

        monitors = [read_json(root/'bybit_execution_agent_v0_2/state'/f'executor-{i}_rest.json') for i in (1,2)]

        counters = ('permitted','completed','rolling_local_weight','in_flight','http_429','http_418',

                    'deferred_local_weight','deferred_ip_weight','deferred_concurrency','deferred_retry_after')

        rest_depth_state['monitor'] = {key:sum(int(m.get(key,0)) for m in monitors) for key in counters}

        rest_depth_state['monitor']['hard_stopped'] = any(m.get('hard_stopped',False) for m in monitors)

    triangle_catalog = read_json(ws / "state/triangle_catalog.json")

    active_ws_config_path = scanner_state.get("config_path")

    ws_config_path = Path(active_ws_config_path) if active_ws_config_path else ws / "config.json"

    ws_config = read_json(ws_config_path)

    if not ws_config:

        ws_config_path = ws / "config.json"

        ws_config = read_json(ws_config_path)

    ws_config_dir = ws_config_path.parent

    ws_log = tail_text(ws_config_dir / ws_config.get("log_file", "logs/ws_price_qty_sanity.log"))

    opportunity_log = tail_text(ws_config_dir / ws_config.get(

        "opportunity_log_file", "logs/ws_arbitrage_opportunities.log"

    ))

    near_log = tail_text(ws_config_dir / ws_config.get(

        "near_opportunity_log_file", "logs/ws_best_below_target.log"

    ))

    transaction_audit = ws_config_dir / ws_config.get(

        "transaction_audit_file", "logs/opportunity_transaction_audit.jsonl"

    )

    inventory, inventory_reliable = process_inventory()

    if ws_config.get("exchange") == "bybit":

        # Ignore every process outside this project, including the Binance dev tree.

        project = Path(__file__).resolve().parents[2]

        inventory = [row for row in inventory

                     if command_in_project(row.get('command',''),project)]

    runtime_config = active_runtime_configuration(root, ws_config, inventory)

    active_rest_config = read_json(Path(runtime_config["rest_config_path"]))



    # Every REST-facing dashboard source must come from the exact configuration

    # selected by the running bridge. This prevents Testnet execution from being

    # displayed using stale live-dry-run files (and vice versa).

    rest_config_dir = Path(runtime_config["rest_config_path"]).parent

    rest_log_path = rest_config_dir / active_rest_config.get("log_file", "logs/rest_purchase.log")

    ledger_path = rest_config_dir / active_rest_config.get(

        "trade_ledger_file", "logs/rest_trade_ledger.jsonl"

    )

    totals_path = rest_config_dir / active_rest_config.get(

        "dry_run_totals_file", "state/dry_run_totals.json"

    )

    rest_log = tail_text(rest_log_path)

    all_calculations = recent_triangle_audits(transaction_audit, 500)

    all_successful_calculations = [

        row for row in all_calculations

        if str(row.get("decision", "")).upper() in {

            "PASS", "EXECUTOR_REST_PENDING", "EXECUTOR_FAST_PATH_PENDING",

        }

    ]

    bridge_path_value = runtime_config.get("bridge_config_path")

    bridge_config_path = (

        Path(bridge_path_value)

        if bridge_path_value and bridge_path_value != "NOT_RUNNING_OR_UNRESOLVED"

        else rest / "bridge_config.json"

    )

    outcome_index = execution_outcomes(rest, ledger_path, bridge_config_path)

    qualified = apply_execution_outcomes(all_successful_calculations, outcome_index)

    if ws_config.get('paper_bridge_enabled') or ws_config.get('execution_transport_mode') == 'websocket':

        qualified = attach_validation(qualified, ws / 'paper_bridge/results')

    successful_trades = [row for row in qualified if row["trade_outcome"] == "SUCCESSFUL TRADE"]

    calculation_rejections = apply_execution_outcomes([

        row for row in all_calculations

        if str(row.get("decision", "")).upper() in {"REJECT", "DROP_SOURCE_UNHEALTHY"}

    ], outcome_index)

    unsuccessful_or_incomplete = calculation_rejections + [

        row for row in qualified if row["trade_outcome"] != "SUCCESSFUL TRADE"

    ]

    unsuccessful_or_incomplete.sort(key=lambda row: row.get("timestamp", ""), reverse=True)

    rest_confirmation_records = [

        row for row in qualified

        if is_execution_rest_record(row)

    ]

    rest_confirmation_records.sort(key=lambda row: row.get("timestamp", ""), reverse=True)

    rest_config = active_rest_config

    scanner_script = "bybit_scanner.py" if ws_config.get("exchange") == "bybit" else "ws_price_qty_sanity.py"

    scanner_pid = ws / ("bybit_scanner.pid" if ws_config.get("exchange") == "bybit" else "binance_ws_sanity.pid")

    screener_candidates = [scanner_pid] if ws_config.get("exchange") == "bybit" else [rest / "run/screener.pid", scanner_pid]

    screener_states = [reconciled_process_status(

        path, scanner_script, inventory, inventory_reliable,

    ) for path in screener_candidates if path.exists()]

    screener_status = next((state for state in screener_states if state.get("severity") == "OK"), None)

    if screener_status is None:

        screener_status = next((state for state in screener_states if state.get("running")), None)

    if screener_status is None:

        screener_status = reconciled_process_status(

            scanner_pid, scanner_script, inventory, inventory_reliable,

        )

    bridge_status = reconciled_process_status(

        rest / "run/bridge.pid", "opportunity_bridge.py", inventory, inventory_reliable,

    )

    if ws_config.get('paper_bridge_enabled'):

        bridge_status = {**screener_status, 'label':

            ('RUNNING · INTEGRATED DRY-RUN · orders disabled' if screener_status.get('running')

             else 'STOPPED · INTEGRATED DRY-RUN')}

    audited_candidates = calculation_rejections + qualified

    audited_candidates.sort(key=lambda row: row.get("timestamp", ""), reverse=True)

    current_candidates = [

        row for row in audited_candidates

        if row.get("scanner_run_id") == scanner_state.get("run_id")

    ]

    run_opportunities = qualified_opportunity_lines(

        current_candidates, "No audited opportunity candidates in the current scanner run."

    )

    opportunity_history = qualified_opportunity_lines(

        audited_candidates, "No retained audited opportunity candidates."

    )

    configured_totals = read_json(totals_path)

    trade_totals = completed_trade_totals(ledger_path)

    services = {

        "WebSocket Screener": screener_status,

        "Opportunity Bridge": bridge_status,

        "REST Confirmer": {"running": True, "pid": None, "label": "ON DEMAND"},

    }

    agent_logs = []

    if ws_config.get('execution_transport_mode') == 'websocket':

        services = {"WebSocket Screener": screener_status}

        agent_root = root / 'bybit_execution_agent_v0_2'

        if not agent_root.exists():

            agent_root = root.parent / 'bybit_execution_agent_v0_2'

        if not agent_root.exists():

            agent_root = Path(__file__).resolve().parents[2] / 'runtime/bybit_public/bybit_execution_agent_v0_2'

        agents = scanner_state.get('execution_agents',{}).get('agents',[])

        for index in (1,2):

            agent = next((a for a in agents if a.get('agent_id') == f'executor-{index}'),{})

            details = read_json(agent_root/'state'/f'executor-{index}_state.json')

            agent_id = f'executor-{index}'

            port = 8864+index

            matching = [p for p in inventory if 'execution_agent.py' in p.get('command','') and agent_id in p.get('command','')]

            active = bool(matching) if inventory_reliable else bool(details.get('pid') and time.time()*1000-details.get('updated_at_ms',0)<30000)

            heartbeat = details.get('last_heartbeat_received_at_ms')

            heartbeat_age = max(0,int((time.time()*1000-heartbeat)/1000)) if heartbeat else None

            heartbeat_text = (f"HEARTBEAT {datetime.fromtimestamp(heartbeat/1000,timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')} · {heartbeat_age}s AGO"

                              if heartbeat else 'HEARTBEAT PENDING')

            status = f"BUSY {details.get('in_flight_opportunity_id')}" if details.get('busy') else ('READY' if agent.get('state')=='READY' else 'UNAVAILABLE')

            label = f"RUNNING · {agent_id} · PORT {port} · {status}\n{heartbeat_text}"

            services[f'Execution Agent {agent_id}'] = {'running':active,'pid':details.get('pid'),

                'label':label if active else f'STOPPED · {agent_id} · PORT {port}',

                'state': details,

                'severity':('WARNING' if heartbeat_age is None or heartbeat_age>30 else 'OK') if active else 'STOPPED'}

            log = tail_text_with_rotations(agent_root/'logs'/f'{agent_id}.log')

            agent_logs.append(f'===== {agent_id} · port {port} =====\n{log}')

    return {

        "services": services,

        "latest_status": sanitize_display_text(latest_matching(ws_log, r"STATUS")),

        "best_opportunity": sanitize_display_text(latest_matching(near_log + "\n" + ws_log, r"BEST BELOW TARGET|NEW RUN BEST")),

        "latest_qualified_opportunity": sanitize_display_text(

            latest_candidate_summary(current_candidates[0] if current_candidates else None)

        ),

        "latest_rest": sanitize_display_text(latest_matching(rest_log, r"REST (CONFIRM|REJECT)")),

        "totals": {**configured_totals, **trade_totals},

        "recent_checks": scanner_state_checks(scanner_state, 500) or recent_scanner_checks(ws_log, 10),

        "scanner_state": scanner_state,

        "rest_depth_state": rest_depth_state,

        "rest_depth_checks": rest_depth_checks(rest_depth_state),

        "triangle_catalog": triangle_catalog,

        "ws_config": ws_config,

        "rest_config": rest_config,

        "runtime_config": runtime_config,

        "recent_trades": recent_jsonl(ledger_path, 10),

        "triangle_audits": recent_triangle_audits(transaction_audit, 25),

        "successful_trades": successful_trades,

        "unsuccessful_or_incomplete": unsuccessful_or_incomplete,

        "opportunity_history": audited_candidates,

        "current_run_opportunities": current_candidates,

        "rest_confirmation_records": rest_confirmation_records[:100],

        "gate3_order_book_health": gate3_order_book_health(rest_confirmation_records, services),

        "logs": {"Screener": sanitize_display_text(ws_log),

                 "Current Run Opportunities": sanitize_display_text(run_opportunities),

                 "Opportunity History": sanitize_display_text(opportunity_history),

                 "Best Below Target": sanitize_display_text(near_log),

                 "REST Trades / Confirmation": sanitize_display_text(rest_log),

                 **({"Execution Agents":sanitize_display_text('\n\n'.join(agent_logs))} if agent_logs else {})},

    }

