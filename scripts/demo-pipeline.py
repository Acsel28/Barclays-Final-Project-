#!/usr/bin/env python3
"""Send documented phase-0 JSON events through the running Compose producer and verify APIs."""
import json
import os
import pathlib
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from datetime import date, timedelta

ROOT = pathlib.Path(__file__).resolve().parents[1]
INFRA = ROOT / "infra"
API = os.environ.get("BACKEND_API", "http://localhost:8080/api/v1")
ENV_FILE = pathlib.Path(os.environ.get("INFRA_ENV_FILE", str(INFRA / ".env"))).resolve()
SCHEMA = "capstone-fpml-json-1.0"
TRADE_DATE = date.today()


def api(path):
    try:
        with urllib.request.urlopen(API + path, timeout=5) as response:
            body = json.load(response)
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return None
        raise
    return body.get("data", body)


def wait_for(label, predicate, timeout=60):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = predicate()
            if last:
                print(f"PASS {label}")
                return last
        except (urllib.error.URLError, TimeoutError, AttributeError, KeyError, TypeError, ValueError):
            pass
        time.sleep(1)
    raise RuntimeError(f"Timed out waiting for {label}; last observation: {last!r}")


def event(trade_id, message_id, event_type, version, party_id, template, notional):
    payload = {
        "messageHeader": {
            "messageId": message_id,
            "correlationId": f"CORR-{trade_id}",
            "eventType": event_type,
            "schemaVersion": SCHEMA,
            "createdTimestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        },
        "trade": {
            "tradeId": trade_id,
            "version": version,
            "sourceSystemTradeId": f"DEMO-{trade_id}",
            "productType": "FX_OPTION",
            "tradeDate": TRADE_DATE.isoformat(),
            "effectiveDate": (TRADE_DATE + timedelta(days=2)).isoformat(),
            "maturityDate": (TRADE_DATE + timedelta(days=90)).isoformat(),
            "parties": [
                {"partyRole": "BANK", "partyId": "PTY-BANK-001"},
                {"partyRole": "COUNTERPARTY", "partyId": party_id},
            ],
            "economics": {
                "notionalAmount": notional,
                "notionalCurrency": "USD",
                "buySell": "BUY",
                "optionType": "CALL",
                "strike": 1.085,
                "underlier": "EUR/USD",
                "premiumAmount": 12000,
                "premiumCurrency": "USD",
            },
            "nonEconomicTerms": {
                "jurisdiction": "GENERIC",
                "confirmationMethod": "ELECTRONIC",
                "templateHint": template,
            },
        },
    }
    return payload


def send(payload, directory):
    header = payload["messageHeader"]
    envelope = {
        "key": payload["trade"]["tradeId"],
        "headers": {
            "messageId": header["messageId"],
            "correlationId": header["correlationId"],
            "eventType": header["eventType"],
            "schemaVersion": header["schemaVersion"],
            "createdTimestamp": header["createdTimestamp"],
        },
        "payload": json.dumps(payload, separators=(",", ":")),
        "scenario": "VALID",
    }
    path = directory / "event.jsonl"
    path.write_text(json.dumps(envelope) + "\n", encoding="utf-8")
    subprocess.run([
        "docker", "compose", "--env-file", str(ENV_FILE), "-f", str(INFRA / "docker-compose.yml"),
        "run", "--rm", "--no-deps", "-v", f"{directory}:/demo:ro", "trade-producer",
        "--spring.main.web-application-type=none", "--file=/demo/event.jsonl", "--output-dir=/tmp/demo-output",
    ], check=True, cwd=ROOT)


def trade(trade_id):
    return api(f"/trades/{trade_id}")


def published(trade_id, topics):
    value = trade(trade_id)
    outbox = value.get("outbox") or []
    return all(any(row.get("topic") == topic and row.get("status") == "PUBLISHED" for row in outbox)
               for topic in topics)


def all_outbox_published(trade_id):
    value = trade(trade_id)
    intents = value.get("outbox") if value else None
    return bool(intents) and all(intent.get("status") == "PUBLISHED" for intent in intents)


def main():
    if not ENV_FILE.exists():
        raise SystemExit("Copy infra/.env.example to infra/.env, set a local password, and start Compose first.")
    health = urllib.request.urlopen("http://localhost:8080/actuator/health/readiness", timeout=5)
    if health.status != 200:
        raise SystemExit("Backend readiness check failed")

    suffix = uuid.uuid4().hex[:12].upper()
    pass_id = f"DEMO-PASS-{suffix}"
    fail_id = f"DEMO-FAIL-{suffix}"
    review_id = f"DEMO-REVIEW-{suffix}"
    with tempfile.TemporaryDirectory(prefix="barclays-demo-") as temp:
        directory = pathlib.Path(temp)
        # Scenario A: supported counterparty/template passes STP and generates a PDF-backed confirmation.
        send(event(pass_id, f"MSG-{suffix}-PASS-1", "NEW_TRADE", 1,
                   "PTY-CP-101", "FX_OPTION_STANDARD", "1000000.000000000123"), directory)
        wait_for("PASS confirmation and all outbox events", lambda: (
            (t := trade(pass_id)) is not None and t.get("status") == "CONFIRMED"
            and t.get("contractFinancialDecimals", {}).get("economics.notionalAmount") == "1000000.000000000123"
            and all_outbox_published(pass_id)
            and api(f"/confirmations/CNF-{pass_id}-1").get("confirmationId") == f"CNF-{pass_id}-1"
            and api(f"/confirmations/CNF-{pass_id}-1").get("status") == "GENERATED"
        ))
        pass_trade = trade(pass_id)
        if pass_trade.get("exceptionId") or any(row.get("tradeId") == pass_id for row in api("/exceptions")):
            raise RuntimeError("STP PASS created an exception")
        if any(row.get("tradeId") == pass_id for row in api("/work-items")):
            raise RuntimeError("STP PASS created a work item")

        # Scenario B: unknown template is an ordinary STP business failure, not a poison record.
        send(event(fail_id, f"MSG-{suffix}-FAIL", "NEW_TRADE", 1,
                   "PTY-CP-101", "NO_TEMPLATE", "250000.25"), directory)
        fail = wait_for("FAIL exception classification and work-item link", lambda: (
            (t := trade(fail_id)) is not None and t.get("status") == "EXCEPTION"
            and t.get("exceptionId")
            and all_outbox_published(fail_id)
            and published(fail_id, ["exception.created", "exception.classified", "workitem.linked"])
        ) and t)
        exception = api(f"/exceptions/{fail['exceptionId']}")
        work_item = wait_for("deterministic work item", lambda: (
            (item := api(f"/work-items/WI-{fail['exceptionId']}")) is not None
            and item.get("exceptionId") == fail["exceptionId"]
        ) and item)
        if exception.get("workItemId") != f"WI-{fail['exceptionId']}" or exception.get("tradeId") != fail_id:
            raise RuntimeError("Exception/work-item relationship did not match expected IDs")
        if (not exception.get("sourceReasonCode") or not exception.get("sourceDetails")
                or not exception.get("priority") or not exception.get("ownerQueue")
                or work_item.get("priority") != exception.get("priority")
                or work_item.get("ownerQueue") != exception.get("ownerQueue")):
            raise RuntimeError("Exception reason/details/priority/owner did not survive work-item linking")

        # Scenario C: the existing classifier's documented compliance-review trigger is this party reference.
        send(event(review_id, f"MSG-{suffix}-REVIEW", "NEW_TRADE", 1,
                   "compliance review flag", "FX_OPTION_STANDARD", "500000.75"), directory)
        wait_for("COMPLIANCE_REVIEW and manual-review side event", lambda: (
            (t := trade(review_id)) is not None and t.get("status") == "EXCEPTION"
            and all_outbox_published(review_id)
            and published(review_id, ["exception.created", "exception.classified", "workitem.linked", "manual.review.required"])
        ))

        # Scenarios D/E use a confirmed trade so version/history behavior is observable.
        send(event(pass_id, f"MSG-{suffix}-PASS-2", "AMEND", 2,
                   "PTY-CP-101", "FX_OPTION_STANDARD", "2000000.000000000456"), directory)
        wait_for("AMEND version 2 confirmation", lambda: (
            (t := trade(pass_id)) is not None and t.get("status") == "CONFIRMED"
            and t.get("contractTradeDetails", {}).get("version") == 2
            and t.get("contractFinancialDecimals", {}).get("economics.notionalAmount") == "2000000.000000000456"
            and all_outbox_published(pass_id)
            and api(f"/confirmations/CNF-{pass_id}-2").get("confirmationId") == f"CNF-{pass_id}-2"
        ))
        prior = api(f"/confirmations/CNF-{pass_id}-1")
        if prior.get("status") != "SUPERSEDED":
            raise RuntimeError("Version 1 confirmation was not superseded after version 2 confirmation")
        send(event(pass_id, f"MSG-{suffix}-CANCEL", "CANCEL", 2,
                   "PTY-CP-101", "FX_OPTION_STANDARD", "2000000.000000000456"), directory)
        wait_for("CANCEL lifecycle state", lambda: trade(pass_id).get("status") == "CANCELLED")
        current = api(f"/confirmations/CNF-{pass_id}-2")
        if current.get("status") != "CANCELLED":
            raise RuntimeError("Current confirmation was not retained with CANCELLED status")
        if api(f"/confirmations/CNF-{pass_id}-3") is not None:
            raise RuntimeError("CANCEL unexpectedly generated a new confirmation")
    print("All five deployed demo scenarios completed. Trade IDs:", pass_id, fail_id, review_id)


if __name__ == "__main__":
    main()
