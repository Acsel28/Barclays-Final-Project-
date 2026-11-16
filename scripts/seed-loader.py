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


def wait_for_dlq(trade_id, timeout=60):
    """Check the DLQ without changing Kafka offsets or consumer groups."""
    command = [
        "docker", "exec", "capstone-kafka",
        "/opt/kafka/bin/kafka-console-consumer.sh",
        "--bootstrap-server", "localhost:9092",
        "--topic", "deadletter.trade", "--from-beginning",
        "--timeout-ms", "5000", "--property", "print.key=true",
    ]
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = subprocess.run(command, capture_output=True, text=True, timeout=20)
        if trade_id in result.stdout:
            print(f"PASS DLQ event for {trade_id}")
            return
        time.sleep(2)
    raise RuntimeError(f"Timed out waiting for {trade_id} in deadletter.trade. "
                       "Check the producer and ingestion/DLQ logs.")


def main():
    if not ENV_FILE.exists():
        raise SystemExit("Missing infra/.env; configure the Compose stack first.")
    health = urllib.request.urlopen("http://localhost:8080/actuator/health/readiness", timeout=5)
    if health.status != 200:
        raise SystemExit("Backend readiness check failed")

    suffix = uuid.uuid4().hex[:12].upper()
    confirmed = [f"DEMO-PASS-{i}-{suffix}" for i in range(1, 4)]
    exception_id = f"DEMO-FAIL-{suffix}"
    dlq_id = f"DEMO-DLQ-{suffix}"

    with tempfile.TemporaryDirectory(prefix="barclays-demo-") as temp:
        directory = pathlib.Path(temp)

        # Three independent valid trades, each with a generated confirmation.
        amounts = ["1000000.000000000123", "750000.50", "2000000.75"]
        for i, (trade_id, amount) in enumerate(zip(confirmed, amounts), start=1):
            send(event(trade_id, f"MSG-{suffix}-PASS-{i}", "NEW_TRADE", 1,
                       "PTY-CP-101", "FX_OPTION_STANDARD", amount), directory)

            def confirmation_ready():
                t = trade(trade_id)
                c = api(f"/confirmations/CNF-{trade_id}-1")
                return (t is not None and t.get("status") == "CONFIRMED"
                        and t.get("contractFinancialDecimals", {}).get("economics.notionalAmount") == amount
                        and all_outbox_published(trade_id)
                        and c is not None
                        and c.get("confirmationId") == f"CNF-{trade_id}-1"
                        and c.get("status") == "GENERATED")

            wait_for(f"confirmed trade {i} and confirmation", confirmation_ready)
            t = trade(trade_id)
            if t.get("exceptionId"):
                raise RuntimeError(f"Unexpected exception for {trade_id}")

        # A business validation failure should create an exception and work item,
        # not a dead-letter record.
        send(event(exception_id, f"MSG-{suffix}-FAIL", "NEW_TRADE", 1,
                   "PTY-CP-101", "NO_TEMPLATE", "250000.25"), directory)

        def exception_ready():
            t = trade(exception_id)
            if not t or t.get("status") != "EXCEPTION" or not t.get("exceptionId"):
                return False
            if not all_outbox_published(exception_id):
                return False
            if not published(exception_id, ["exception.created", "exception.classified", "workitem.linked"]):
                return False
            e = api(f"/exceptions/{t['exceptionId']}")
            w = api(f"/work-items/WI-{t['exceptionId']}")
            return (e is not None and w is not None
                    and e.get("tradeId") == exception_id
                    and e.get("workItemId") == f"WI-{t['exceptionId']}"
                    and w.get("exceptionId") == t["exceptionId"])

        wait_for("business exception and linked work item", exception_ready)

        # Structurally valid envelope with a deliberately invalid trade message:
        # a missing required 'trade' object. This should be rejected by ingestion
        # and routed to deadletter.trade, if the producer forwards it unchanged.
        bad = event(dlq_id, f"MSG-{suffix}-DLQ", "NEW_TRADE", 1,
                    "PTY-CP-101", "FX_OPTION_STANDARD", "1000.00")
        bad.pop("trade")
        envelope = {
            "key": dlq_id,
            "headers": {k: str(v) for k, v in bad["messageHeader"].items()},
            "payload": json.dumps(bad, separators=(",", ":")),
            "scenario": "VALID",
        }
        (directory / "event.jsonl").write_text(json.dumps(envelope) + "\n", encoding="utf-8")
        subprocess.run([
            "docker", "compose", "--env-file", str(ENV_FILE), "-f", str(INFRA / "docker-compose.yml"),
            "run", "--rm", "--no-deps", "-v", f"{directory}:/demo:ro", "trade-producer",
            "--spring.main.web-application-type=none", "--file=/demo/event.jsonl", "--output-dir=/tmp/demo-output",
        ], check=True, cwd=ROOT)
        wait_for_dlq(dlq_id)

    print("\nAll five demo trades verified:")
    for trade_id in confirmed:
        print("  CONFIRMED:", trade_id)
    print("  EXCEPTION:", exception_id)
    print("  DLQ:", dlq_id)
    print("Note: the DLQ event is intentionally invalid; fix its payload before replay.")


if __name__ == "__main__":
    main()
