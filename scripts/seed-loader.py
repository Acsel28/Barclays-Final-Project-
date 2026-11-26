#!/usr/bin/env python3
"""500-record Barclays Kafka demo/load harness. Python stdlib only.

Run from project root: python scripts/seed-loader.py --smoke
Full dataset:          python scripts/seed-loader.py --all
Optional API checks:   python scripts/seed-loader.py --all --verify
Controlled load test:   python scripts/seed-loader.py --rate-test --rate 30 --fresh-run
No database deletion, topic resets, or automatic DLQ replay.
"""
import argparse
import collections
import csv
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
try:
    from http_session import open_url
except ModuleNotFoundError:
    from scripts.http_session import open_url
import uuid

ROOT = pathlib.Path(__file__).resolve().parents[1]
INFRA = ROOT / 'infra'
DATASET = ROOT / 'dataset' / 'trades-500.jsonl'
ENV = pathlib.Path(os.environ.get('INFRA_ENV_FILE', str(INFRA / '.env'))).resolve()
API = os.environ.get('BACKEND_API', 'http://localhost:8080/api/v1').rstrip('/')


def api(path):
    try:
        with open_url(API + path, timeout=6) as response:
            body = json.load(response)
        return body.get('data', body) if isinstance(body, dict) else body
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return None
        raise


def check_ready():
    if not ENV.is_file():
        raise SystemExit(f'Missing Compose environment file: {ENV}')
    with open_url('http://localhost:8080/actuator/health/readiness', timeout=8) as response:
        if response.status != 200:
            raise RuntimeError('Backend readiness endpoint did not return HTTP 200')


def load_dataset():
    if not DATASET.is_file():
        raise SystemExit(f'Dataset missing: {DATASET}. Place trades-500.jsonl in project dataset/ directory.')
    with DATASET.open(encoding='utf-8') as f:
        rows = [json.loads(line) for line in f if line.strip()]
    if len(rows) != 500 or len({r['record_no'] for r in rows}) != 500:
        raise SystemExit('Expected exactly 500 uniquely numbered dataset records.')
    return rows


def remap(rows, fresh_run=False):
    """Keep original event/business identities unless an explicit fresh workload is requested."""
    run = uuid.uuid4().hex[:10].upper()
    if not fresh_run:
        prepared = []
        for row in rows:
            item = dict(row)
            if row['scenario'] != 'malformed':
                payload = json.loads(row['payload'])
                item['kafka_key'] = payload['trade']['tradeId']
                item['trade_id'] = item['kafka_key']
                item['message_id'] = payload['messageHeader']['messageId']
            prepared.append(item)
        return run, prepared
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



def consumer_lag_snapshot(label):
    """Read Kafka group lag (observational; group may have other topic traffic)."""
    cmd = ['docker', 'exec', 'capstone-kafka',
           '/opt/kafka/bin/kafka-consumer-groups.sh',
           '--bootstrap-server', 'localhost:9092', '--describe', '--all-groups']
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=30, check=True)
        lines = result.stdout.splitlines()
        print(f'\nKafka consumer lag snapshot: {label}', flush=True)
        shown = 0
        for line in lines:
            if 'GROUP' in line and 'LAG' in line:
                print(line)
            elif any(topic in line for topic in ('trade.raw', 'trade.accepted', 'trade.enriched',
                                                  'stp.validated', 'confirmation.generated',
                                                  'exception.created', 'deadletter.trade')):
                print(line)
                shown += 1
        if not shown:
            print('  No matching consumer group rows available; check Kafka UI/Grafana.')
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired, OSError) as exc:
        print(f'  Lag snapshot unavailable: {exc}')


def kafka_console_line(item):
    """Kafka console producer input: headers<TAB>key|raw JSON payload.

    Uses the console producer's standard LineMessageReader properties to attach
    the same application header keys as the existing Java producer.
    """
    try:
        payload = json.loads(item['payload'])
        header = payload.get('messageHeader', {})
    except (ValueError, TypeError, AttributeError):
        header = {}
    values = {
        'messageId': item.get('message_id') or f'BAD-{item["record_no"]}',
        'correlationId': header.get('correlationId') or item['kafka_key'],
        'eventType': header.get('eventType') or 'NEW_TRADE',
        'schemaVersion': header.get('schemaVersion') or 'capstone-fpml-json-1.0',
        'createdTimestamp': header.get('createdTimestamp') or dt.datetime.now(dt.timezone.utc).isoformat().replace('+00:00', 'Z'),
    }
    # The payload is not modified; malformed timestamps remain malformed.
    for key in values:
        if key in header and header[key] is not None:
            values[key] = str(header[key])
    for key, value in values.items():
        if any(c in str(value) for c in ('\t', '\n', ',', ':', '|')) and key != 'createdTimestamp':
            raise RuntimeError(f'Unsupported Kafka console header characters: {key}')
    header_text = ','.join(f'{key}:{value}' for key, value in values.items())
    if any(c in item['kafka_key'] for c in ('\n', '|')) or '\n' in item['payload']:
        raise RuntimeError(f'Unsupported Kafka console payload/key at record {item["record_no"]}')
    return f'{header_text}\t{item["kafka_key"]}|{item["payload"]}\n'


def rate_test(rows, run, rate):
    """Single persistent Kafka producer; pace input at target messages/second."""
    if not (0 < rate <= 10000):
        raise ValueError('--rate must be positive and at most 10000')
    cmd = ['docker', 'exec', '-i', 'capstone-kafka',
           '/opt/kafka/bin/kafka-console-producer.sh',
           '--bootstrap-server', 'localhost:9092', '--topic', 'trade.raw',
           '--property', 'parse.headers=true',
           '--property', 'headers.delimiter=' + chr(9),
           '--property', 'headers.separator=,',
           '--property', 'headers.key.separator=:',
           '--property', 'parse.key=true',
           '--property', 'key.separator=|']
    # Use a literal TAB delimiter between headers and keyed payload.
    # Avoid repeating Docker/Spring startup for every batch.
    report_dir = ROOT / 'nfr-results'
    report_dir.mkdir(exist_ok=True)
    path = report_dir / f'rate-test-{run}.csv'
    stderr_path = report_dir / f'rate-test-{run}-producer.log'
    print(f'\nStarting controlled rate test: {len(rows)} records at {rate:g}/sec', flush=True)
    print(f'Expected injection duration: {len(rows)/rate:.2f} seconds', flush=True)
    consumer_lag_snapshot('BEFORE')
    sent = collections.Counter()
    timestamps = []
    with stderr_path.open('w', encoding='utf-8') as log, \
         path.open('w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(['run_id', 'record_no', 'scenario', 'trade_id', 'message_id',
                         'send_utc', 'elapsed_seconds', 'submission_method'])
        proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=log, stderr=log,
                                text=True, encoding='utf-8', bufsize=1)
        try:
            # Startup cost is outside the measured injection interval.
            time.sleep(2)
            if proc.poll() is not None:
                raise RuntimeError(f'Kafka producer exited during startup ({proc.returncode}). See {stderr_path}')
            start = time.perf_counter()
            for i, item in enumerate(rows):
                due = start + i / rate
                wait = due - time.perf_counter()
                if wait > 0:
                    time.sleep(wait)
                if proc.poll() is not None:
                    raise RuntimeError(f'Kafka producer exited at record {i+1}. See {stderr_path}')
                proc.stdin.write(kafka_console_line(item))
                proc.stdin.flush()
                elapsed = time.perf_counter() - start
                timestamps.append(elapsed)
                writer.writerow([run, item['record_no'], item['scenario'],
                                 item['trade_id'], item.get('message_id', ''),
                                 dt.datetime.now(dt.timezone.utc).isoformat(),
                                 f'{elapsed:.6f}', 'kafka-console-producer'])
                sent[item['scenario']] += 1
                if (i + 1) % 100 == 0:
                    print(f'  Submitted {i+1}/{len(rows)} in {elapsed:.2f}s', flush=True)
            proc.stdin.close()
            code = proc.wait(timeout=90)
            if code != 0:
                raise RuntimeError(f'Kafka console producer exited {code}; inspect {stderr_path}')
        except BaseException:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
            raise
    duration = timestamps[-1] if timestamps else 0.0
    # Count / last timestamp slightly overstates average because the first
    # record is at t~0. Use N-1 intervals for pacing accuracy.
    observed_rate = (len(timestamps)-1)/duration if duration > 0 and len(timestamps)>1 else 0.0
    print('\nRATE TEST SUMMARY')
    print(f'  Records submitted to console producer: {len(timestamps)}')
    print(f'  Submission pacing: {observed_rate:.2f} messages/sec over {duration:.2f}s')
    print(f'  Scenario breakdown: {dict(sent)}')
    print(f'  CSV report: {path}')
    print(f'  Producer log: {stderr_path}')
    print('  This rate is local producer submission, NOT broker acknowledgement or backend completion throughput.')
    print('  The original delayed scenario is paced normally in this test (no extra artificial sleep).')
    print('  Duplicate and malformed records count as Kafka messages, not distinct completed trades.')
    consumer_lag_snapshot('IMMEDIATELY AFTER')
    print('\nWaiting 10 seconds for lag recovery observation...', flush=True)
    time.sleep(10)
    consumer_lag_snapshot('AFTER 10 SECONDS')
    print('\nCheck Grafana p95 end-to-end latency and completed outcomes during this run.')
    print('For full accounting, compare unique trade IDs with terminal confirmations, exceptions and DLQ records.')
    return path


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
    mode.add_argument('--rate-test', action='store_true', help='Pace all 500 Kafka messages through one producer')
    parser.add_argument('--fresh-run', action='store_true', help='Generate fresh IDs/dates intentionally; default preserves dataset events for duplicate testing')
    parser.add_argument('--verify', action='store_true', help='Check a sample of trade statuses through API')
    parser.add_argument('--verify-all', action='store_true', help='Check all valid/template-issue records through API')
    parser.add_argument('--rate', type=float, default=30.0, help='Target Kafka messages/second for --rate-test (default 30)')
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
    run, prepared = remap(rows, fresh_run=args.fresh_run)
    counts = collections.Counter(r['scenario'] for r in prepared)
    print(f'Run ID: {run}; records: {len(prepared)}; scenario counts: {dict(counts)}', flush=True)
    print('Identity mode: ' + ('fresh workload' if args.fresh_run else 'original dataset events; reruns are duplicates'), flush=True)
    print('Note: expected outcomes are test labels, not proof of backend results.', flush=True)
    if args.rate_test:
        if not args.fresh_run:
            print('Duplicate-delivery test: existing outcome timestamps may be historical. Use --fresh-run for a new performance workload.', flush=True)
        rate_test(prepared, run, args.rate)
        if args.verify or args.verify_all:
            verify_sample(prepared, full=args.verify_all)
        return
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
    except (subprocess.CalledProcessError, urllib.error.URLError, RuntimeError, OSError, ValueError) as exc:
        print(f'\nFAILED: {exc}', file=sys.stderr)
        sys.exit(1)
