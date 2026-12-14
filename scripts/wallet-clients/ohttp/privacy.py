"""Check default reader logs and metric labels after both readers serve the hedged call.

Choose parameters absent from the baseline so unrelated heights in startup
events and histogram bounds cannot be mistaken for requests. Require every
outcome at a reader, since a gateway cache hit would skip the listener.
"""

from collections import Counter
import hashlib
import re
import secrets
import time

from blocks import OK, decode, encode
from probe import CheckFailed, require
from fleet import READERS
from transport import samples

NOT_FOUND, OUT_OF_RANGE = 5, 11
CODE_LABELS = {OK: 'ok', NOT_FOUND: 'not_found', OUT_OF_RANGE: 'out_of_range'}
REQUESTS = 'zinder_wallet_rpc_requests_total'
SURFACE = 'lightwalletd'
LEVELS = ('TRACE', 'DEBUG', 'INFO', 'WARN', 'ERROR')
SETTLE_SECONDS = 5.0
POLL_SECONDS = 0.05

ANSI = re.compile(r'\x1b\[[0-9;]*m')
LINE = re.compile(r'^\S+\s+(TRACE|DEBUG|INFO|WARN|ERROR)\s')
EVENT = re.compile(r'\bevent="?([a-z_]+)')
UUID = re.compile(r'\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b', re.I)
# A new label value shaped like an identifier: long hex or a long digit run.
IDENT = re.compile(r'^(?=.*\d)[0-9a-f-]{16,}$|\d{6,}', re.I)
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


def taddress(payload):
    """Spells a Regtest P2PKH address for a 20-byte key hash."""
    raw = REGTEST_P2PKH + payload
    raw += hashlib.sha256(hashlib.sha256(raw).digest()).digest()[:4]
    number, text = int.from_bytes(raw, 'big'), ''
    while number:
        number, digit = divmod(number, 58)
        text = BASE58[digit] + text
    return text


def _fresh(baseline, draw, spell=lambda v: (str(v),), avoid=()):
    for _ in range(64):
        candidate = draw()
        if candidate not in avoid and not any(mention(t).search(baseline) for t in spell(candidate)):
            return candidate
    raise CheckFailed('no request parameter absent from the listener records')


def _requests(tip, baseline):
    """Returns (method, body, status, kind, spellings) for each triggered call."""
    require(tip >= 300, 'the fixture tip is too low for distinct request heights')
    historical = lambda: 100 + secrets.randbelow(tip - 200)
    block = _fresh(baseline, historical, avoid={tip // 2})
    tree = _fresh(baseline, historical, avoid={tip // 2, block})
    above = _fresh(baseline, lambda: tip + 1_000 + secrets.randbelow(8_000))
    address = _fresh(baseline, lambda: taddress(secrets.token_bytes(20)))
    txid = _fresh(baseline, lambda: secrets.token_bytes(32), lambda t: (t.hex(), t[::-1].hex()))
    return [
        ('GetBlock', encode('BlockID', height=block), OK, 'a requested height', (str(block),)),
        ('GetTreeState', encode('BlockID', height=tree), OK, 'a requested height', (str(tree),)),
        ('GetTaddressBalance', encode('AddressList', addresses=[address]), OK,
         'a requested transparent address', (address,)),
        ('GetBlock', encode('BlockID', height=above), OUT_OF_RANGE, 'a requested height', (str(above),)),
        ('GetTransaction', encode('TxFilter', hash=txid), NOT_FOUND, 'a requested transaction ID',
         (txid.hex(), txid[::-1].hex())),
    ]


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


def _scan_logs(lines, mentions, baseline):
    levels, events, findings = Counter(), set(), Counter()
    for line in lines:
        match = LINE.match(line)
        level = match[1] if match else 'other'
        levels[level] += 1
        if level == 'INFO':
            events.update(EVENT.findall(line))
        findings.update(f'{level} log line names {kind}' for kind, pattern in mentions if pattern.search(line))
        if ID_FIELD.search(line) or any(u not in baseline for u in UUID.findall(line)):
            findings[f'{level} log line carries a per-call identifier'] += 1
    return levels, events, findings


def _scan_labels(values, mentions, known):
    findings = Counter()
    for s in values:
        for key, label in s.labels.items():
            if key.lower().replace('-', '_') in ID_KEYS:
                findings[f'{s.name} has a per-call identifier label'] += 1
            findings.update(f'a {s.name} label names {kind}' for kind, pattern in mentions
                            if pattern.search(label))
            if label not in known and IDENT.search(label):
                findings[f'a new {s.name} label value looks like a per-call identifier'] += 1
    return findings


def _settle(fleet, before, expected):
    deadline = time.monotonic() + SETTLE_SECONDS
    while True:
        metrics = [samples(url) for url in fleet.ops]
        after = _calls(metrics)
        change = Counter()
        for old, new in zip(before, after):
            change.update({key: new[key] - old[key] for key in expected})
        missing = sorted(f'{m} {c}' for (m, c), n in expected.items() if change[m, c] < n)
        if not missing or time.monotonic() >= deadline:
            require(not missing, f'readers did not record {missing}')
            return after, change
        time.sleep(POLL_SECONDS)


def check_listener_privacy(fleet, route):
    """Checks reader logs and metric labels against ADR-0025 decision 7 after routed calls."""
    log_filter = _log_filter(fleet)
    logs, metrics = _records(fleet)
    baseline = '\n'.join(['\n'.join(lines) for lines in logs] +
                         [v for values in metrics for s in values for v in s.labels.values()])
    known = {v for values in metrics for s in values for v in s.labels.values()}
    before = _calls(metrics)
    requests = _requests(int(fleet.tip), baseline)
    for method, body, status, _, _ in requests:
        _verify_reply(method, body, status, route.call(method, body, expected=status))
    expected = Counter((method, CODE_LABELS[status]) for method, _, status, _, _ in requests)
    after, change = _settle(fleet, before, expected)
    logs, metrics = _records(fleet)

    mentions = [('the gateway address', mention(fleet.gateway_ip)),
                ('the synthetic client address', mention('192.0.2.77'))]
    mentions += [(kind, mention(t)) for _, _, _, kind, spellings in requests for t in spellings]
    findings, readers = Counter(), {}
    for name, lines, values, total in zip(READERS, logs, metrics, after):
        levels, events, found = _scan_logs(lines, mentions, baseline)
        findings.update({f'{name}: {k}': n for k, n in found.items()})
        findings.update({f'{name}: {k}': n for k, n in _scan_labels(values, mentions, known).items()})
        require(levels['INFO'] > 0, f'{name} logged nothing at info')
        require(levels['DEBUG'] == levels['TRACE'] == 0, f'{name} logged below info')
        served = sum(total.values())
        require(served > 0, f'{name} recorded no compatibility calls')
        readers[name] = dict(log_lines=len(lines), levels={k: levels[k] for k in (*LEVELS, 'other')},
                             info_events=sorted(events), label_values=sum(len(s.labels) for s in values),
                             completed_calls=int(served))
    require(not findings, f'listener records break ADR-0025 decision 7: {sorted(findings)}')
    return dict(
        log_filter=log_filter, readers=readers,
        calls=[dict(method=method, status=status) for method, _, status, _, _ in requests],
        recorded={f'{m} {c}': int(change[m, c]) for m, c in sorted(expected)},
        parameters_checked=sorted({kind for kind, _ in mentions}), findings=0)
