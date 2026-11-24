#!/usr/bin/env python3
"""500-record Barclays Kafka demo/load harness. Python stdlib only.

Run from project root: python scripts/seed-loader.py --smoke
Full dataset:          python scripts/seed-loader.py --all
Optional API checks:   python scripts/seed-loader.py --all --verify
No database deletion, topic resets, or automatic DLQ replay.
"""
import argparse
import collections
import datetime as dt
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid

ROOT = pathlib.Path(__file__).resolve().parents[1]
INFRA = ROOT / 'infra'
DATASET = ROOT / 'dataset' / 'trades-500.jsonl'
ENV = pathlib.Path(os.environ.get('INFRA_ENV_FILE', str(INFRA / '.env'))).resolve()
API = os.environ.get('BACKEND_API', 'http://localhost:8080/api/v1').rstrip('/')


def api(path):
    try:
        with urllib.request.urlopen(API + path, timeout=6) as response:
            body = json.load(response)
        return body.get('data', body) if isinstance(body, dict) else body
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return None
        raise


def check_ready():
    if not ENV.is_file():
        raise SystemExit(f'Missing Compose environment file: {ENV}')
    with urllib.request.urlopen('http://localhost:8080/actuator/health/readiness', timeout=8) as response:
        if response.status != 200:
            raise RuntimeError('Backend readiness endpoint did not return HTTP 200')


def load_dataset():
    if not DATASET.is_file():
        raise SystemExit(f'Dataset missing: {DATASET}. Place trades-500.jsonl in project dataset/ directory.')
    with DATASET.open(encoding='utf-8') as f:
        rows = [json.loads(line) for line in f if line.strip()]
    if len(rows) != 493 or len({r['record_no'] for r in rows}) != 493:
        raise SystemExit('Expected exactly 500 uniquely numbered dataset records.')
    return rows


def remap(rows):
    """Fresh IDs each run; duplicate records reuse the EXACT first message bytes."""
    run = uuid.uuid4().hex[:10].upper()
    now = dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat().replace('+00:00', 'Z')
    today = dt.date.today()
    seen = {}
    prepared = []
    for r in rows:
        item = dict(r)
        if r['scenario'] == 'malformed':
            item['kafka_key'] = f'LOAD-BAD-{run}-{r["record_no"]:04d}'
            # Intentionally syntactically invalid JSON; producer CLI may reject it,
            # so this is sent via the Kafka console producer to exercise the raw DLQ path.
            item['payload'] = '{"messageHeader":{"messageId":"BAD-' + run + '-' + str(r['record_no']) + '"},"trade":'
            item['trade_id'] = item['kafka_key']
        else:
            p = json.loads(r['payload'])
            original_mid = p['messageHeader']['messageId']
            if r['scenario'] == 'duplicate':
                if original_mid not in seen:
                    raise RuntimeError(f'Duplicate record {r["record_no"]} has no earlier source')
                p = seen[original_mid]
            else:
                t = p['trade']
                t['tradeId'] = f'LOAD-{run}-{r["record_no"]:04d}'
                t['sourceSystemTradeId'] = f'SRC-{t["tradeId"]}'
                p['messageHeader']['messageId'] = f'LOAD-MSG-{run}-{r["record_no"]:04d}'
                p['messageHeader']['correlationId'] = f'CORR-{t["tradeId"]}'
                if r.get('variation') not in ('invalid_timestamp', 'stale_created_timestamp'):
                    p['messageHeader']['createdTimestamp'] = now
                if r.get('variation') != 'stale_trade_date':
                    t['tradeDate'] = today.isoformat()
                if r.get('variation') != 'late_effective_date':
                    t['effectiveDate'] = (today + dt.timedelta(days=2)).isoformat()
                if r.get('variation') not in ('late_effective_date', 'maturity_before_trade'):
                    t['maturityDate'] = (today + dt.timedelta(days=90)).isoformat()
                seen[original_mid] = p
            item['payload'] = json.dumps(p, separators=(',', ':'))
            item['kafka_key'] = p['trade']['tradeId']
            item['trade_id'] = item['kafka_key']
            item['message_id'] = p['messageHeader']['messageId']
        prepared.append(item)
    return run, prepared


def envelope(item):
    p = json.loads(item['payload'])
    h = p['messageHeader']
    return {'key': item['kafka_key'], 'headers': {k: h[k] for k in
            ('messageId', 'correlationId', 'eventType', 'schemaVersion', 'createdTimestamp')},
            'payload': item['payload'], 'scenario': 'VALID'}


def publish_batch(batch, folder):
    path = folder / 'batch.jsonl'
    path.write_text(''.join(json.dumps(envelope(r), separators=(',', ':')) + '\n' for r in batch), encoding='utf-8')
    cmd = ['docker', 'compose', '--env-file', str(ENV), '-f', str(INFRA / 'docker-compose.yml'),
           'run', '--rm', '--no-deps', '-v', f'{folder.resolve().as_posix()}:/demo:ro',
           'trade-producer', '--spring.main.web-application-type=none',
           '--file=/demo/batch.jsonl', '--output-dir=/tmp/demo-output']
    # Same Compose trade-producer entry point as the existing project demo.
    subprocess.run(cmd, cwd=ROOT, check=True)


def publish_raw_to_kafka(item):
    # Bypass Java CLI parsing for deliberately malformed JSON or timestamps.
    # This publishes the original payload bytes to trade.raw for ingestion/DLQ testing.
    # Console producer does not attach the usual application headers; backend may
    # therefore reject the event for missing headers as well as malformed content.
    cmd = ['docker', 'exec', '-i', 'capstone-kafka', '/opt/kafka/bin/kafka-console-producer.sh',
           '--bootstrap-server', 'localhost:9092', '--topic', 'trade.raw',
           '--property', 'parse.key=true', '--property', 'key.separator=|']
    subprocess.run(cmd, input=item['kafka_key'] + '|' + item['payload'] + '\n',
                   text=True, check=True)


def requires_raw_publish(item):
    """Identify events the Java producer cannot parse before Kafka submission."""
    try:
        payload = json.loads(item['payload'])
        timestamp = payload['messageHeader']['createdTimestamp']
        if not isinstance(timestamp, str):
            return True
        # Java Instant.parse accepts ISO-8601 instants, e.g. 2026-11-23T12:00:00Z.
        dt.datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
        return False
    except (ValueError, TypeError, KeyError, AttributeError, OverflowError):
        return True


def verify_sample(rows, full=False):
    candidates = [r for r in rows if r['scenario'] in ('valid', 'delayed', 'template_issue')]
    if not full:
        candidates = candidates[:12]
    checked = collections.Counter()
    for r in candidates:
        try:
            t = api('/trades/' + r['trade_id'])
            actual = t.get('status', 'UNKNOWN') if isinstance(t, dict) else 'NOT_FOUND'
        except (urllib.error.URLError, TimeoutError, ValueError) as exc:
            actual = 'API_ERROR:' + type(exc).__name__
        checked[(r['scenario'], actual)] += 1
    print('\nObserved API statuses (not inferred outcomes):')
    for (scenario, status), count in sorted(checked.items()):
        print(f'  {scenario:18} {status:18} {count}')
    print('NOTE: Other invalid scenarios require checking validation rules, DLQ and exception APIs.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--smoke', action='store_true', help='5 records: valid, valid, template issue, valid, missing economic data')
    mode.add_argument('--all', action='store_true', help='Publish all 500 dataset records')
    parser.add_argument('--verify', action='store_true', help='Check a sample of trade statuses through API')
    parser.add_argument('--verify-all', action='store_true', help='Check all valid/template-issue records through API')
    parser.add_argument('--batch-size', type=int, default=20, help='Records per trade-producer invocation (default 20)')
    args = parser.parse_args()
    if not 1 <= args.batch_size <= 100:
        parser.error('--batch-size must be between 1 and 100')
    check_ready()
    rows = load_dataset()
    if args.smoke:
        chosen = []
        for scenario in ('valid', 'valid', 'template_issue', 'valid', 'missing_economic_data'):
            row = next(r for r in rows if r['scenario'] == scenario and r not in chosen)
            chosen.append(row)
        rows = chosen
    run, prepared = remap(rows)
    counts = collections.Counter(r['scenario'] for r in prepared)
    print(f'Run ID: {run}; records: {len(prepared)}; scenario counts: {dict(counts)}', flush=True)
    print('Note: expected outcomes are test labels, not proof of backend results.', flush=True)
    sent = collections.Counter()
    with tempfile.TemporaryDirectory(prefix='barclays-500-') as temp:
        folder = pathlib.Path(temp)
        batch = []
        def flush():
            if batch:
                publish_batch(batch, folder)
                for r in batch:
                    sent[r['scenario']] += 1
                print(f'  Published batch of {len(batch)} via trade-producer', flush=True)
                batch.clear()
        for item in prepared:
            if requires_raw_publish(item):
                flush()
                publish_raw_to_kafka(item)
                print(f'  Published raw/invalid record #{item["record_no"]} '
                      f'({item["scenario"]}, {item.get("variation", "")}) directly to trade.raw', flush=True)
                sent[item['scenario']] += 1
            elif item['scenario'] == 'delayed':
                flush()
                time.sleep(item['delay_seconds'])
                publish_batch([item], folder)
                print(f'  Published delayed record #{item["record_no"]}', flush=True)
                sent[item['scenario']] += 1
            else:
                batch.append(item)
                if len(batch) >= args.batch_size:
                    flush()
        flush()
    print(f'\nProducer submission complete: {sum(sent.values())} records; {dict(sent)}')
    print('This does NOT prove 500 successful trade outcomes. Inspect dashboard, DLQ, work items, and metrics.')
    if args.verify or args.verify_all:
        time.sleep(5)
        verify_sample(prepared, full=args.verify_all)
    print('No DLQ replay was performed. Fix malformed events before attempting manual replay.')


if __name__ == '__main__':
    try:
        main()
    except (subprocess.CalledProcessError, urllib.error.URLError, RuntimeError) as exc:
        print(f'\nFAILED: {exc}', file=sys.stderr)
        sys.exit(1)
