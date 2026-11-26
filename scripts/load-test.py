#!/usr/bin/env python3
"""
Phase 7 load test: drive the producer REST API, wait for the harness to drain,
then scrape Micrometer/Prometheus counters and the e2e-latency histogram.

Examples:
  python3 scripts/load-test.py --scenario VALID --count 500 --rate 50 --label valid
  python3 scripts/load-test.py --scenario VALID --count 500 --rate 50 --label duplicate --passes 2
  python3 scripts/load-test.py --scenario MALFORMED --count 20 --rate 20 --label malformed
  python3 scripts/load-test.py --scenario SIMULATE_TIMEOUT --count 60 --rate 20 \
      --label timeout-retry --drain-timeout 90

Requires: producer in web mode (:8090), harness (:8091); replay-service (:8085)
is optional and only used when --replay-sample > 0.

Results are appended to docs/phase-7-results.md between the HTML markers.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
try:
    from http_session import open_url
except ModuleNotFoundError:
    from scripts.http_session import open_url
from datetime import datetime, timezone
from pathlib import Path

DEFAULT_PRODUCER = "http://localhost:8090"
DEFAULT_HARNESS = "http://localhost:8091"
DEFAULT_REPLAY = "http://localhost:8085"
DEFAULT_RESULTS = "docs/phase-7-results.md"
LOAD_END = "<!-- LOAD_RESULTS_END -->"
REPLAY_END = "<!-- REPLAY_RESULTS_END -->"


def http_get(url: str, timeout: float = 15.0) -> str:
    req = urllib.request.Request(url, headers={"Accept": "*/*"})
    with open_url(req, timeout=timeout) as resp:
        return resp.read().decode("utf-8")


def http_post_json(url: str, body: dict | None = None, timeout: float = 180.0) -> str:
    data = b"" if body is None else json.dumps(body).encode("utf-8")
    req = urllib.request.Request(
        url, data=data, method="POST",
        headers={"Content-Type": "application/json", "Accept": "application/json"})
    with open_url(req, timeout=timeout) as resp:
        return resp.read().decode("utf-8")


def wait_health(base: str, name: str, timeout: float = 20.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            body = json.loads(http_get(f"{base}/actuator/health", timeout=3))
            if body.get("status") == "UP":
                return True
        except Exception:
            pass
        time.sleep(0.5)
    print(f"ERROR: {name} is not UP at {base}/actuator/health", file=sys.stderr)
    return False


def harness_stats(base: str) -> dict:
    return json.loads(http_get(f"{base}/api/harness/stats"))


def prometheus(base: str) -> list[tuple[str, dict, float]]:
    text = http_get(f"{base}/actuator/prometheus", timeout=20)
    samples: list[tuple[str, dict, float]] = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.rsplit(None, 1)
        if len(parts) != 2:
            continue
        name_labels, raw = parts
        try:
            value = float(raw)
        except ValueError:
            continue
        m = re.match(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?$", name_labels)
        if not m:
            continue
        name, raw_labels = m.group(1), m.group(2) or ""
        labels = dict(re.findall(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"', raw_labels))
        samples.append((name, labels, value))
    return samples


def sum_metric(samples, name: str, labels: dict | None = None) -> float:
    total = 0.0
    for n, lab, value in samples:
        if n != name:
            continue
        if labels and not all(lab.get(k) == v for k, v in labels.items()):
            continue
        total += value
    return total


def metric_value(samples, name: str, labels: dict) -> float | None:
    for n, lab, value in samples:
        if n == name and all(lab.get(k) == v for k, v in labels.items()):
            return value
    return None


def bucket_map(samples, base: str, labels: dict) -> dict[float, float]:
    out: dict[float, float] = {}
    for n, lab, value in samples:
        if n != base + "_bucket":
            continue
        if not all(lab.get(k) == v for k, v in labels.items()):
            continue
        le = lab.get("le")
        if le is None:
            continue
        out[float(le) if le != "+Inf" else float("inf")] = value
    return out


def bucket_quantile(pre, post, q: float) -> float | None:
    """Run-window pXX from cumulative histogram bucket deltas, in ms."""
    deltas = {}
    for le in set(pre) | set(post):
        deltas[le] = post.get(le, 0.0) - pre.get(le, 0.0)
    total = deltas.get(float("inf"), 0.0)
    if total <= 0:
        return None
    target = q * total
    prev_le, prev_count = 0.0, 0.0
    for le in sorted(deltas):
        count = deltas[le]
        if count >= target:
            if le == float("inf"):
                return (prev_le * 1000.0) if prev_le else None
            if count > prev_count:
                frac = (target - prev_count) / (count - prev_count)
                return (prev_le + frac * (le - prev_le)) * 1000.0
            return le * 1000.0
        prev_le, prev_count = le, count
    return None


def processed(stats: dict) -> int:
    return (stats.get("parsed", 0) + stats.get("parseFailures", 0)
            + stats.get("duplicatesIgnored", 0))


def wait_drain(harness: str, before: dict, produced: int, timeout: float) -> dict:
    deadline = time.time() + timeout
    last = harness_stats(harness)
    while time.time() < deadline:
        last = harness_stats(harness)
        if processed(last) - processed(before) >= produced:
            return last
        time.sleep(1)
    return last


def fmt_ms(value: float | None) -> str:
    return "n/a" if value is None else f"{value:.1f}"


def fmt_pct(value: float | None) -> str:
    return "n/a" if value is None else f"{value * 100:.1f}%"


def append_row(path: Path, end_marker: str, row: str) -> None:
    if path.exists():
        text = path.read_text()
    else:
        text = ""
    if end_marker in text:
        text = text.replace(end_marker, row + "\n" + end_marker)
    else:
        text += "\n" + row + "\n"
    path.write_text(text)


def ensure_template(path: Path) -> None:
    if path.exists():
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "# Phase 7 â€” Load Test Results\n\n"
        "Local Docker Desktop stack; latency is measured from Kafka produce time to\n"
        "ingestion parse success using the `trade.e2e.latency` histogram. Throughput\n"
        "is produced records divided by producer-call seconds. Restart the harness\n"
        "before a run so the in-memory idempotency state is empty.\n\n"
        "<!-- LOAD_RESULTS_START -->\n"
        "| When (UTC) | Scenario | Produced | Consumed | Retried | DLQ | Dups | DLQ % | Dup % | p50 ms | p95 ms | Throughput/s | Notes |\n"
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|\n"
        "<!-- LOAD_RESULTS_END -->\n\n"
        "## Replay sample\n\n"
        "<!-- REPLAY_RESULTS_START -->\n"
        "| When (UTC) | Requested | Published | Rejected | Outcomes |\n"
        "|---|---:|---:|---:|---|\n"
        "<!-- REPLAY_RESULTS_END -->\n"
    )


def main() -> int:
    ap = argparse.ArgumentParser(description="Phase 7 load test / metrics scrape")
    ap.add_argument("--scenario", default="VALID")
    ap.add_argument("--count", type=int, default=500)
    ap.add_argument("--rate", type=int, default=50, help="records/s; <=0 = unthrottled")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--label", default=None)
    ap.add_argument("--passes", type=int, default=1,
                    help="2 = warm-up then duplicate pass (same messageIds)")
    ap.add_argument("--drain-timeout", type=float, default=60.0)
    ap.add_argument("--settle-seconds", type=float, default=2.0)
    ap.add_argument("--replay-sample", type=int, default=0,
                    help="replay up to N TRANSIENT DLQ messages after the load")
    ap.add_argument("--replay-settle", type=float, default=5.0)
    ap.add_argument("--output-dir", default="/tmp/phase7-load")
    ap.add_argument("--producer", default=DEFAULT_PRODUCER)
    ap.add_argument("--harness", default=DEFAULT_HARNESS)
    ap.add_argument("--replay", default=DEFAULT_REPLAY)
    ap.add_argument("--results", default=DEFAULT_RESULTS)
    ap.add_argument("--no-write", action="store_true")
    ap.add_argument("--no-reset", action="store_true",
                    help="keep existing harness idempotency/counters")
    ap.add_argument("--no-warmup", action="store_true",
                    help="skip the consumer-group readiness probe")
    ap.add_argument("--warmup-timeout", type=float, default=90.0)
    args = ap.parse_args()

    label = args.label or args.scenario.lower()
    results = Path(args.results)
    if not args.no_write:
        ensure_template(results)

    if not wait_health(args.producer, "producer"):
        return 2
    if not wait_health(args.harness, "harness"):
        return 2

    if not args.no_reset:
        if not args.no_warmup:
            # A freshly started consumer may still be waiting for the previous
            # group member's session to expire. Send 3 throwaway VALID records
            # (IDs 1-3), wait until they are consumed, then reset so the real
            # run can reuse those IDs. This keeps e2e latency free of startup lag.
            before = harness_stats(args.harness)
            warm = urllib.parse.urlencode({
                "count": 3, "seed": 999, "rate": 3,
                "scenario": "VALID", "outputDir": "/tmp/phase7-warmup",
            })
            try:
                http_post_json(f"{args.producer}/api/producer/run?{warm}", timeout=120)
                deadline = time.time() + args.warmup_timeout
                ready = False
                while time.time() < deadline:
                    st = harness_stats(args.harness)
                    if processed(st) - processed(before) >= 3:
                        ready = True
                        break
                    time.sleep(1)
                if ready:
                    print("Harness consumer is warm")
                else:
                    print("WARN: warmup records were not consumed within "
                          f"{args.warmup_timeout:.0f}s", file=sys.stderr)
            except Exception as e:
                print(f"WARN: warmup failed (continuing): {e}", file=sys.stderr)
        try:
            http_post_json(f"{args.harness}/api/harness/reset")
            print("Harness idempotency + run counters reset")
        except Exception as e:
            print(f"WARN: harness reset failed (continuing): {e}", file=sys.stderr)

    print(f"Load test: scenario={args.scenario} count={args.count} rate={args.rate}/s "
          f"passes={args.passes} label={label}")

    for p in range(1, args.passes + 1):
        pre_producer = prometheus(args.producer)
        pre_harness = prometheus(args.harness)
        pre_stats = harness_stats(args.harness)
        pre_buckets = bucket_map(pre_harness, "trade_e2e_latency_seconds", {"stage": "INGESTION"})

        query = urllib.parse.urlencode({
            "count": args.count, "seed": args.seed, "rate": args.rate,
            "scenario": args.scenario, "outputDir": args.output_dir,
        })
        t0 = time.time()
        try:
            http_post_json(f"{args.producer}/api/producer/run?{query}")
        except urllib.error.HTTPError as e:
            print(f"ERROR: producer returned {e.code}: {e.read().decode(errors='replace')}",
                  file=sys.stderr)
            return 2
        t1 = time.time()
        send_seconds = max(t1 - t0, 1e-9)

        time.sleep(0.3)
        post_producer = prometheus(args.producer)
        produced = int(round(sum_metric(post_producer, "trades_produced_total")
                             - sum_metric(pre_producer, "trades_produced_total")))
        if produced <= 0:
            produced = args.count

        post_stats = wait_drain(args.harness, pre_stats, produced, args.drain_timeout)
        time.sleep(args.settle_seconds)
        post_harness = prometheus(args.harness)
        post_buckets = bucket_map(post_harness, "trade_e2e_latency_seconds", {"stage": "INGESTION"})

        consumed = int(round(sum_metric(post_harness, "trades_consumed_total")
                             - sum_metric(pre_harness, "trades_consumed_total")))
        retried = int(round(sum_metric(post_harness, "trades_retried_total")
                            - sum_metric(pre_harness, "trades_retried_total")))
        deadletter = int(round(sum_metric(post_harness, "trades_deadletter_total")
                               - sum_metric(pre_harness, "trades_deadletter_total")))
        duplicates = int(round(sum_metric(post_harness, "trades_duplicates_ignored_total")
                               - sum_metric(pre_harness, "trades_duplicates_ignored_total")))

        p50 = bucket_quantile(pre_buckets, post_buckets, 0.50)
        p95 = bucket_quantile(pre_buckets, post_buckets, 0.95)
        dlq_rate = deadletter / produced if produced else None
        dup_rate = duplicates / produced if produced else None
        throughput = produced / send_seconds

        pass_note = f"pass {p}/{args.passes}" if args.passes > 1 else ""
        note = "; ".join(x for x in [pass_note, f"label={label}", f"rate={args.rate}/s",
                                     f"seed={args.seed}", f"send={send_seconds:.1f}s"] if x)
        stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        row = (f"| {stamp} | {args.scenario} | {produced} | {consumed} | {retried} | "
               f"{deadletter} | {duplicates} | {fmt_pct(dlq_rate)} | {fmt_pct(dup_rate)} | "
               f"{fmt_ms(p50)} | {fmt_ms(p95)} | {throughput:.1f} | {note} |")
        print(f"  pass {p}/{args.passes}: produced={produced} consumed={consumed} "
              f"retried={retried} dlq={deadletter} dups={duplicates} "
              f"p50={fmt_ms(p50)}{'ms' if p50 is not None else ''} "
              f"p95={fmt_ms(p95)}{'ms' if p95 is not None else ''} "
              f"throughput={throughput:.1f}/s")
        if not args.no_write:
            append_row(results, LOAD_END, row)

        # reset the harness counters only by restarting the harness; the script
        # intentionally leaves that to the operator so stats stay auditable.

    if args.replay_sample > 0:
        if not wait_health(args.replay, "replay", timeout=3):
            print("WARN: replay service unavailable; skipping replay sample", file=sys.stderr)
            return 0
        ids = []
        try:
            entries = json.loads(http_get(
                f"{args.replay}/api/replay/dlq?size={args.replay_sample}&errorType=TRANSIENT"))
            ids = [e["messageId"] for e in entries if e.get("messageId")][: args.replay_sample]
        except Exception as e:
            print(f"WARN: could not read DLQ index: {e}", file=sys.stderr)
        if ids:
            pre_replay = prometheus(args.replay)
            try:
                body = json.loads(http_post_json(
                    f"{args.replay}/api/replay/batch",
                    {"messageIds": ids}, timeout=180))
            except urllib.error.HTTPError as e:
                print(f"WARN: replay batch returned {e.code}: {e.read().decode(errors='replace')}",
                      file=sys.stderr)
                body = {"requested": len(ids), "published": 0, "rejected": len(ids)}
            time.sleep(args.replay_settle)
            post_replay = prometheus(args.replay)
            outcomes = {}
            for n, lab, value in post_replay:
                if n == "replay_requests_total":
                    key = lab.get("outcome", "UNKNOWN")
                    outcomes[key] = outcomes.get(key, 0.0) + value
            for n, lab, value in pre_replay:
                if n == "replay_requests_total":
                    key = lab.get("outcome", "UNKNOWN")
                    outcomes[key] = outcomes.get(key, 0.0) - value
            outcome_text = ", ".join(f"{k}={int(round(v))}" for k, v in sorted(outcomes.items()) if v)
            stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            row = (f"| {stamp} | {body.get('requested', len(ids))} | "
                   f"{body.get('published', 0)} | {body.get('rejected', 0)} | {outcome_text} |")
            print(f"  replay: requested={body.get('requested')} published={body.get('published')} "
                  f"rejected={body.get('rejected')} outcomes={outcome_text or 'n/a'}")
            if not args.no_write:
                append_row(results, REPLAY_END, row)
        else:
            print("WARN: no TRANSIENT DLQ entries to replay; skipping replay sample")

    if not args.no_write:
        print(f"Results appended to {results}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
