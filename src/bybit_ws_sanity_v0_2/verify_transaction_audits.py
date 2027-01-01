"""Recompute every dashboard transaction-audit value from consumed levels."""



from __future__ import annotations



import argparse

import json

import math

from pathlib import Path





def close(left, right, tolerance=1e-8):

    return math.isclose(float(left), float(right), rel_tol=tolerance, abs_tol=tolerance)





def verify_leg(leg, label, failures):

    fills = leg.get("fills", [])

    if str(leg.get("result", "")).startswith("NOT_EVALUATED"):

        if fills:

            failures.append(f"{label}: NOT_EVALUATED has consumed levels")

        return

    if not fills:

        return

    base = sum(float(row["consumed_base_qty"]) for row in fills)

    quote = sum(float(row["quote_value"]) for row in fills)

    effective = quote / base

    side = leg["side"]

    consumed_input = quote if side == "BUY" else base

    rounded_order_qty = float(leg.get("rounded_order_qty") or 0.0)

    # Fills prove available executable depth; the order quantity is then

    # floored to LOT_SIZE.  Financial output must be reconciled from that

    # rounded quantity, with the remainder reported separately as input dust.

    gross_output = (

        rounded_order_qty if side == "BUY"

        else rounded_order_qty * effective

    )

    fee = gross_output * float(leg["fee"]["percent"]) / 100.0

    net = gross_output - fee

    expected_worst = (max(float(row["price"]) for row in fills) if side == "BUY"

                      else min(float(row["price"]) for row in fills))

    checks = {

        "levels_used": (leg.get("levels_used"), len(fills)),

        "consumed_input_qty": (leg.get("consumed_input_qty"), consumed_input),

        "effective_fill_price": (leg.get("effective_fill_price"), effective),

        "weighted_price": (leg.get("weighted_price"), effective),

        "worst_price": (leg.get("worst_price"), expected_worst),

        "gross_output": (leg.get("gross_output", {}).get("quantity"), gross_output),

        "fee": (leg.get("fee", {}).get("quantity"), fee),

        "net_output": (leg.get("net_output", {}).get("quantity"), net),

        "reconcile_base": (leg.get("fill_reconciliation", {}).get("consumed_base_qty"), base),

        "reconcile_quote": (leg.get("fill_reconciliation", {}).get("quote_value"), quote),

    }

    for name, (actual, expected) in checks.items():

        if actual is None or not close(actual, expected):

            failures.append(f"{label}: {name} expected={expected} actual={actual}")





def verify_record(record, line_number):

    failures = []

    opportunity_id = record.get("opportunity_id", f"line-{line_number}")

    start = record.get("executive_summary", {}).get("starting_amount")

    for stage, calculation in record.get("calculations", {}).items():

        final_amount = calculation.get("final_amount")

        net_profit = calculation.get("net_profit")

        profit_percent = calculation.get("profit_percent")

        values = (final_amount, net_profit, profit_percent)

        if all(value is None for value in values):

            continue

        label = f"{opportunity_id}/calculations/{stage}"

        if start in (None, 0) or any(value is None for value in values):

            failures.append(f"{label}: partial financial result")

            continue

        expected_net = float(final_amount) - float(start)

        expected_percent = expected_net / float(start) * 100.0

        if not close(net_profit, expected_net):

            failures.append(

                f"{label}: net_profit expected={expected_net} actual={net_profit}"

            )

        if not close(profit_percent, expected_percent):

            failures.append(

                f"{label}: profit_percent expected={expected_percent} actual={profit_percent}"

            )

    for source_name, legs in (

        ("websocket", record.get("websocket", {}).get("legs", [])),

        ("final", record.get("final_legs", [])),

        ("rest", record.get("rest", {}).get("legs", [])),

    ):

        previous = None

        for index, leg in enumerate(legs, 1):

            label = f"{opportunity_id}/{source_name}/leg{index}"

            verify_leg(leg, label, failures)

            input_qty = leg.get("input", {}).get("quantity")

            if previous is not None and not str(leg.get("result", "")).startswith("NOT_EVALUATED"):

                if input_qty is None or not close(input_qty, previous):

                    failures.append(f"{label}: propagation expected={previous} actual={input_qty}")

            if not str(leg.get("result", "")).startswith("NOT_EVALUATED"):

                previous = leg.get("net_output", {}).get("quantity")



    summary = record.get("executive_summary", {})

    final_legs = record.get("final_legs", [])

    if summary.get("calculation_complete"):

        expected_final = final_legs[-1]["net_output"]["quantity"]

        start = summary["starting_amount"]

        expected_net = expected_final - start

        expected_percent = expected_net / start * 100.0

        for name, expected in (("final_amount", expected_final), ("net_profit", expected_net),

                               ("net_profit_percent", expected_percent)):

            if summary.get(name) is None or not close(summary[name], expected):

                failures.append(

                    f"{opportunity_id}/summary: {name} expected={expected} actual={summary.get(name)}"

                )

    rest = record.get("rest", {})

    if not rest.get("evaluated", False):

        if rest.get("legs") or record.get("rest_attempts"):

            failures.append(f"{opportunity_id}/rest: deferred REST contains evaluation data")

    elif not rest.get("legs") or not record.get("rest_attempts"):

        failures.append(f"{opportunity_id}/rest: completed REST lacks leg/attempt data")

    return failures





def verify(path: Path):

    failures = []

    records = 0

    legs = 0

    for line_number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):

        try:

            record = json.loads(line)

        except json.JSONDecodeError as error:

            failures.append(f"line {line_number}: invalid JSON: {error}")

            continue

        records += 1

        legs += sum(len(value) for value in (

            record.get("websocket", {}).get("legs", []), record.get("final_legs", []),

            record.get("rest", {}).get("legs", []),

        ))

        failures.extend(verify_record(record, line_number))

    return {"records": records, "legs_checked": legs, "failures": failures,

            "result": "PASS" if records and not failures else "FAIL"}





def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("audit_file", type=Path)

    parser.add_argument("--output", type=Path)

    args = parser.parse_args()

    result = verify(args.audit_file)

    rendered = json.dumps(result, indent=2)

    if args.output:

        args.output.write_text(rendered + "\n", encoding="utf-8")

    print(rendered)

    return 0 if result["result"] == "PASS" else 1





if __name__ == "__main__":

    raise SystemExit(main())

