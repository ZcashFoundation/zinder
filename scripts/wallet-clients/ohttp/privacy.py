"""Check default reader logs and metric labels after each reader serves every probe outcome.

Choose parameters absent from the records and from earlier rounds so unrelated
heights in startup events and histogram bounds cannot be mistaken for requests.
Scan both snapshots so a log rotation or a disappearing label cannot hide
an identifier. Only the pinned build commit and known histogram bounds may
look like identifiers, each on its own metric and label key.
Each round must raise reader counters by at least the calls it sent, since a
gateway cache hit would skip the listener. The gateway picks a reader at random,
so later rounds repeat only the outcomes some reader has not yet served.
"""

from collections import Counter
import hashlib
import re
import secrets
import time

from blocks import OK, decode, encode
from probe import CheckFailed, require
from fleet import READERS, ZINDER_COMMIT
from transport import samples

NOT_FOUND, OUT_OF_RANGE = 5, 11
CODE_LABELS = {OK: 'ok', NOT_FOUND: 'not_found', OUT_OF_RANGE: 'out_of_range'}
REQUESTS = 'zinder_wallet_rpc_requests_total'
SURFACE = 'lightwalletd'
LEVELS = ('TRACE', 'DEBUG', 'INFO', 'WARN', 'ERROR')
PAIRS = (('GetBlock', OK), ('GetTreeState', OK), ('GetTaddressBalance', OK),
         ('GetBlock', OUT_OF_RANGE), ('GetTransaction', NOT_FOUND))
MAX_ROUNDS = 24
SETTLE_SECONDS = 5.0
POLL_SECONDS = 0.05

ANSI = re.compile(r'\x1b\[[0-9;]*m')
LINE = re.compile(r'^\S+\s+(TRACE|DEBUG|INFO|WARN|ERROR)\s')
EVENT = re.compile(r'\bevent="?([a-z_]+)')
UUID = re.compile(r'\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b', re.I)
IDENT = re.compile(r'(?<![0-9a-z])(?=[0-9a-f-]*\d)[0-9a-f-]{16,}(?![0-9a-z])|\d{6,}', re.I)
# Only the pinned reader's histogram bounds that match IDENT need an exception.
DURATION_BOUNDS = ('0.000001', '0.000003')
BUCKET_BOUNDS = {
    'zinder_lightwalletd_block_range_slot_wait_duration_seconds_bucket': DURATION_BOUNDS,
    'zinder_lightwalletd_block_range_stage_duration_seconds_bucket': DURATION_BOUNDS,
    'zinder_forwarded_read_wait_duration_seconds_bucket': DURATION_BOUNDS,
    'zinder_node_request_duration_seconds_bucket': DURATION_BOUNDS,
    'zinder_store_settled_segment_frame_check_duration_seconds_bucket': DURATION_BOUNDS,
    'zinder_store_settled_segment_pread_duration_seconds_bucket': ('0.000001', '0.000005'),
    'zinder_wallet_rpc_block_range_blocks_bucket': ('100000',),
    'zinder_wallet_rpc_duration_seconds_bucket': DURATION_BOUNDS,
}
ID_KEYS = frozenset((
    'request_id', 'req_id', 'call_id', 'correlation_id', 'connection_id', 'conn_id', 'stream_id',
    'session_id', 'trace_id', 'span_id', 'peer', 'peer_addr', 'peer_address', 'remote_addr',
    'remote_address', 'client_addr', 'client_address', 'client_ip', 'forwarded_for',
    'x_forwarded_for', 'x_request_id', 'grpc_request_id', 'x_client_trace_id', 'x_zinder_client_address'))
ID_FIELD = re.compile(r'(?<![\w.-])(?:' + '|'.join(k.replace('_', '[-_]') for k in sorted(ID_KEYS)) + ')=',
                      re.I)

BASE58 = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'
REGTEST_P2PKH = bytes.fromhex('1d25')


def mention(text):
    """Matches `text` as a whole token, so `10.0.0.1` misses `10.0.0.11` and `0.537` misses `537`."""
    return re.compile(r'(?<![\w.])' + re.escape(text) + r'(?!\w|\.\d)', re.I)


def contains(text):
    """Matches a complete hash spelling anywhere, even inside a longer token such as `0x...` or `tx_...`."""
    return re.compile(re.escape(text), re.I)


def txid_spellings(txid):
    """Spells a transaction ID as hex and as the Rust `Debug` byte array, in wire and reversed order."""
    return tuple(t for order in (txid, txid[::-1]) for t in (order.hex(), str(list(order))))


def taddress(payload):
    """Spells a Regtest P2PKH address for a 20-byte key hash."""
    raw = REGTEST_P2PKH + payload
    raw += hashlib.sha256(hashlib.sha256(raw).digest()).digest()[:4]
    number, text = int.from_bytes(raw, 'big'), ''
    while number:
        number, digit = divmod(number, 58)
        text = BASE58[digit] + text
    return text


def _fresh(baseline, draw, spell=lambda v: (str(v),), avoid=(), match=mention):
    for _ in range(64):
        candidate = draw()
        if not any(t in avoid or match(t).search(baseline) for t in spell(candidate)):
            return candidate
    raise CheckFailed('no request parameter absent from the listener records')


def _label(pair):
    return f'{pair[0]} {CODE_LABELS[pair[1]]}'


def _requests(tip, records, pairs, used):
    """Returns (method, body, status, kind, patterns) per pair, adding each spelling to `used`."""
    require(tip >= 300, 'the fixture tip is too low for distinct request heights')
    historical = lambda: 100 + secrets.randbelow(tip - 200)
    above = lambda: tip + 1_000 + secrets.randbelow(8_000)
    calls = []
    for method, status in pairs:
        if method == 'GetTaddressBalance':
            address = _fresh(records, lambda: taddress(secrets.token_bytes(20)), avoid=used)
            call = (encode('AddressList', addresses=[address]), 'a requested transparent address', (address,),
                    mention)
        elif method == 'GetTransaction':
            txid = _fresh(records, lambda: secrets.token_bytes(32), txid_spellings, used, match=contains)
            call = (encode('TxFilter', hash=txid), 'a requested transaction ID', txid_spellings(txid), contains)
        else:
            height = _fresh(records, historical if status == OK else above, avoid=used | {str(tip // 2)})
            call = (encode('BlockID', height=height), 'a requested height', (str(height),), mention)
        body, kind, spellings, match = call
        used.update(spellings)
        calls.append((method, body, status, kind, tuple(map(match, spellings))))
    return calls


def _verify_reply(method, body, status, replies):
    if status != OK:
        require(not replies, f'a refused {method} sent a message')
        return
    require(len(replies) == 1, f'{method} must send one message')
    if method == 'GetTaddressBalance':
        require(decode('Balance', replies[0]).valueZat == 0, 'a fresh address reported a balance')
    else:
        reply = decode('CompactBlock' if method == 'GetBlock' else 'TreeState', replies[0])
        require(reply.height == decode('BlockID', body).height, f'{method} answered another height')


def _log_filter(fleet):
    containers = fleet._containers()
    for name in READERS:
        require(name in containers, f'{name} is not running')
        environment = dict(e.split('=', 1) for e in containers[name]['Config']['Env'])
        require('RUST_LOG' not in environment, f'{name} overrides the default log filter')
        require(not any(k.startswith('ZINDER_OBSERVABILITY__') for k in environment),
                f'{name} overrides the default observability settings')
    return dict(rust_log='unset', default='info', observability_overrides=[])


def _text(logs, metrics):
    return '\n'.join(['\n'.join(lines) for lines in logs] +
                     [v for values in metrics for s in values for v in s.labels.values()])


def _records(fleet):
    logs = [ANSI.sub('', fleet.compose('logs', '--no-log-prefix', '--no-color', name)).splitlines()
            for name in READERS]
    return logs, [samples(url) for url in fleet.ops]


def _calls(metrics):
    """Per reader, the lightwalletd completed-call counter by (method, grpc_code)."""
    totals = []
    for values in metrics:
        reader = Counter()
        for s in values:
            if s.name == REQUESTS and s.labels.get('surface') == SURFACE:
                reader[s.labels.get('method'), s.labels.get('grpc_code')] += s.value
        totals.append(reader)
    return totals


def _scan_logs(lines, mentions):
    levels, events, findings = Counter(), set(), Counter()
    for line in lines:
        match = LINE.match(line)
        level = match[1] if match else 'other'
        levels[level] += 1
        if level == 'INFO':
            events.update(EVENT.findall(line))
        findings.update(f'{level} log line names {kind}' for kind, pattern in mentions if pattern.search(line))
        if ID_FIELD.search(line) or UUID.search(line):
            findings[f'{level} log line carries a per-call identifier'] += 1
    return levels, events, findings


def _pinned(name, key, label):
    """Whether an identifier-shaped label is the build commit or a bucket bound of its own histogram."""
    if name == 'zinder_build_info' and key == 'git_commit':
        return label == ZINDER_COMMIT
    return key == 'le' and label in BUCKET_BOUNDS.get(name, ())


def _scan_labels(values, mentions):
    findings = Counter()
    for s in values:
        for key, label in s.labels.items():
            if key.lower().replace('-', '_') in ID_KEYS:
                findings[f'{s.name} has a per-call identifier label'] += 1
            findings.update(f'a {s.name} label names {kind}' for kind, pattern in mentions
                            if pattern.search(label))
            if (UUID.search(label) or IDENT.search(label)) and not _pinned(s.name, key, label):
                findings[f'a {s.name} label value looks like a per-call identifier'] += 1
    return findings


def _settle(fleet, before, expected):
    """Require a reader to record each outcome requested in this round."""
    deadline = time.monotonic() + SETTLE_SECONDS
    while True:
        after = _calls([samples(url) for url in fleet.ops])
        deltas = [Counter({key: new[key] - old[key] for key in expected}) for old, new in zip(before, after)]
        require(all(n >= 0 for delta in deltas for n in delta.values()), 'reader counter reset')
        change = sum(deltas, Counter())
        missing = sorted(f'{m} {c}' for (m, c), n in expected.items() if change[m, c] < n)
        if not missing or time.monotonic() >= deadline:
            require(not missing, f'readers did not record {missing}')
            return deltas
        time.sleep(POLL_SECONDS)


def _uncovered(fresh):
    return [(name, pair) for name, served in zip(READERS, fresh) for pair in PAIRS
            if served[pair[0], CODE_LABELS[pair[1]]] <= 0]


def _probe(fleet, route, metrics, baseline):
    """Repeat missing outcomes with fresh parameters until both readers have served them."""
    tip, used, requests = int(fleet.tip), set(), []
    fresh, sent = [Counter() for _ in READERS], Counter()
    pending, rounds, records = PAIRS, 0, baseline
    while pending and rounds < MAX_ROUNDS:
        rounds += 1
        if rounds > 1:
            logs, metrics = _records(fleet)
            records = baseline + '\n' + _text(logs, metrics)
        batch = _requests(tip, records, pending, used)
        before = _calls(metrics)
        for method, body, status, _, _ in batch:
            _verify_reply(method, body, status, route.call(method, body, expected=status))
        expected = Counter((method, CODE_LABELS[status]) for method, _, status, _, _ in batch)
        for served, delta in zip(fresh, _settle(fleet, before, expected)):
            served.update(delta)
        sent.update(expected)
        requests += batch
        needed = {pair for _, pair in _uncovered(fresh)}
        pending = [pair for pair in PAIRS if pair in needed]
    missing = [f'{name} {_label(pair)}' for name, pair in _uncovered(fresh)]
    require(not missing, f'readers recorded no fresh calls for {missing} after {rounds} rounds')
    return requests, fresh, sent, rounds


def _scan(name, phase, lines, values, mentions):
    levels, events, found = _scan_logs(lines, mentions)
    require(levels['INFO'] > 0, f'{name} logged nothing at info')
    require(levels['DEBUG'] == levels['TRACE'] == 0, f'{name} logged below info')
    found.update(_scan_labels(values, mentions))
    return levels, events, Counter({f'{name} {phase}: {k}': n for k, n in found.items()})


def check_listener_privacy(fleet, route):
    """Checks reader logs and metric labels against ADR-0025 decision 7 after routed calls."""
    log_filter = _log_filter(fleet)
    initial = _records(fleet)
    baseline = _text(*initial)
    requests, fresh, sent, rounds = _probe(fleet, route, initial[1], baseline)
    logs, metrics = _records(fleet)

    mentions = [('the gateway address', mention(fleet.gateway_ip)),
                ('the synthetic client address', mention('192.0.2.77'))]
    mentions += [(kind, pattern) for _, _, _, kind, patterns in requests for pattern in patterns]
    findings, readers = Counter(), {}
    for name, lines, values in zip(READERS, *initial):
        _, _, found = _scan(name, 'initial', lines, values, mentions)
        findings.update(found)
    for name, lines, values, total, served in zip(READERS, logs, metrics, _calls(metrics), fresh):
        levels, events, found = _scan(name, 'final', lines, values, mentions)
        findings.update(found)
        readers[name] = dict(log_lines=len(lines), levels={k: levels[k] for k in (*LEVELS, 'other')},
                             info_events=sorted(events), label_values=sum(len(s.labels) for s in values),
                             completed_calls=int(sum(total.values())),
                             fresh_calls={_label(p): int(served[p[0], CODE_LABELS[p[1]]]) for p in PAIRS})
    require(not findings, f'listener records break ADR-0025 decision 7: {sorted(findings)}')
    return dict(
        log_filter=log_filter, readers=readers,
        calls=[dict(method=method, status=status) for method, status in PAIRS], rounds=rounds,
        sent={_label(p): int(sent[p[0], CODE_LABELS[p[1]]]) for p in PAIRS},
        recorded={_label(p): int(sum(f[p[0], CODE_LABELS[p[1]]] for f in fresh)) for p in PAIRS},
        parameters_checked=sorted({kind for kind, _ in mentions}),
        parameter_spellings_checked=sum(len(r[4]) for r in requests), findings=0)
