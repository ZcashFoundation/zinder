"""Measure concurrent range reads and duplicate sends through the isolated OHTTP route.

Each wave keeps per-status counts and counter deltas even when a call fails
or the clients miss their concurrency target. Payloads and unknown metric
labels stay out of the report.
"""

from collections import Counter
import math

from blocks import GATEWAY_MAX_SPAN, OK, decode, encode
from probe import CheckFailed, known_failure, require
from transactions import ALREADY_IN_CHAIN
from transport import (RANGE_IDLE_NS, RANGE_TOTAL_NS, READS, SEALED_TARGET, SEND_TOTAL_NS, range_idle_ns,
                       samples)

WAVE_CLIENTS = (32, 128)
PERCENTILES = (50, 90, 99)
METHODS = frozenset(READS) | {'SendTransaction'}
# The gRPC code names Zinder's `zinder_wallet_rpc_requests_total{grpc_code}` uses, by number.
GRPC_CODES = ('ok', 'cancelled', 'unknown', 'invalid_argument', 'deadline_exceeded', 'not_found',
              'already_exists', 'permission_denied', 'resource_exhausted', 'failed_precondition',
              'aborted', 'out_of_range', 'unimplemented', 'internal', 'unavailable', 'data_loss',
              'unauthenticated')

# Label values of the pinned gateway (zodl-ohttp ecf9134b, gateway/src/health.rs and callers).
GATEWAY_STATUSES = frozenset((
    'body_unreadable config_error decrypt_error disabled freshness gateway_busy '
    'invalid_content_type lwd_busy lwd_error parse_error policy_denied range_error replay '
    'replay_unavailable request_too_large success unauthorized upstream_error').split())
CACHE_RESULTS = frozenset((
    'hit miss bypass store prefetched pinned_hit pinned_miss semaphore_full not_indexed '
    'not_positioned unvalidated validated_stale follower_tip').split())
HEDGE_EVENTS = frozenset((
    'started won no_permit rate_limited loser_skipped loser_detached loser_cancelled '
    'loser_expired').split())
SEND_RESULTS = frozenset((
    'accepted duplicate mined expired double_spend fee invalid malformed unavailable cancelled '
    'other no_answer').split())

# (report key, counter, grouping labels, their vocabularies, required label values)
GATEWAY_COUNTERS = (
    ('requests', 'ohttp_requests_total', ('status',), (GATEWAY_STATUSES,), {}),
    ('lwd_shed', 'ohttp_lwd_shed_total', ('class',), ({'heavy', 'general'},), {}),
    ('upstream_calls', 'ohttp_upstream_calls_total', ('rpc',), (METHODS,), {}),
    ('singleflight_joins', 'ohttp_singleflight_joins_total', ('rpc',), (METHODS,), {}),
    ('cache', 'ohttp_cache_requests_total', ('rpc', 'result'), (METHODS, CACHE_RESULTS), {}),
    ('block_cache_hits', 'ohttp_block_cache_hits_total', (), (), {}),
    ('block_cache_misses', 'ohttp_block_cache_misses_total', (), (), {}),
    ('upstream_blocks', 'ohttp_upstream_blocks_total', (), (), {}),
    ('hedges', 'ohttp_lwd_hedges_total', ('event',), (HEDGE_EVENTS,), {}),
    ('read_retries', 'ohttp_lwd_read_retries_total', ('reason',), ({'error', 'timeout'},), {}),
    ('lwd_timeouts', 'ohttp_lwd_timeouts_total', ('class', 'phase'),
     ({'unary', 'stream', 'send'}, {'head', 'body', 'gap'}), {}),
    ('send_results', 'ohttp_send_tx_results_total', ('result',), (SEND_RESULTS,), {}),
    ('replay_write_waits', 'ohttp_replay_write_wait_total', ('result',), ({'ok', 'failed'},), {}),
)
# Zinder reader counters (crates/zinder-runtime, plugins/zinder-lightwalletd).
READER_COUNTERS = (
    ('requests', 'zinder_wallet_rpc_requests_total', ('method', 'grpc_code'),
     (METHODS, GRPC_CODES), {'surface': 'lightwalletd'}),
    ('readiness_refusals', 'zinder_wallet_rpc_readiness_refusals_total', ('method',), (METHODS,),
     {'surface': 'lightwalletd'}),
    ('range_admission_refusals', 'zinder_grpc_block_range_admission_refusals_total', ('reason',),
     ({'client_quota', 'client_capacity', 'scheduling_delay'},), {}),
    ('range_stream_refusals', 'zinder_lightwalletd_block_range_stream_refusals_total', ('reason',),
     ({'waiters_full', 'wait_timeout'},), {}),
    ('receive_refusals', 'zinder_grpc_request_receive_refusals_total', ('pool',),
     ({'request', 'client_stream'},), {}),
    ('receive_timeouts', 'zinder_grpc_request_receive_timeouts_total', ('pool',),
     ({'request', 'client_stream'},), {}),
    ('stale_tip_refusals', 'zinder_lightwalletd_stale_tip_refusals_total', ('method',),
     ({'get_latest_block', 'get_lightd_info'},), {}),
    ('send_stalls', 'zinder_grpc_response_send_stalls_total', (), (), {}),
)


def _tally(values, metric, labels, vocabularies, required):
    tally = Counter()
    for sample in values:
        if sample.name != metric or any(sample.labels.get(k) != v for k, v in required.items()):
            continue
        key = '/'.join(sample.labels.get(label) if sample.labels.get(label) in vocabulary else 'other'
                       for label, vocabulary in zip(labels, vocabularies, strict=True))
        tally[key or 'total'] += sample.value
    return tally


def _deltas(counters, before, after, violations):
    """Nonzero counter changes per closed label key; an unlabeled counter gives one number."""
    report = {}
    for key, metric, labels, vocabularies, required in counters:
        pre, post = (_tally(values, metric, labels, vocabularies, required) for values in (before, after))
        changes = {}
        for label_key in sorted(pre.keys() | post.keys()):
            change = post[label_key] - pre[label_key]
            if change < 0:
                violations.add('counter_reset')
            elif change:
                changes[label_key] = int(change)
        report[key] = changes if labels else changes.get('total', 0)
    return report


def _refusals_by_source(gateway, readers):
    def total(key):
        return sum(sum(reader[key].values()) for reader in readers)

    return dict(gateway_busy=gateway['requests'].get('gateway_busy', 0),
                gateway_lwd_shed=sum(gateway['lwd_shed'].values()),
                reader_receive=total('receive_refusals'),
                reader_range_admission=total('range_admission_refusals'),
                reader_range_stream=total('range_stream_refusals'),
                reader_readiness=total('readiness_refusals'),
                reader_stale_tip=total('stale_tip_refusals'))


def _ms(nanoseconds):
    return round(nanoseconds / 1e6, 3)


def _latency(nanoseconds):
    ordered = sorted(nanoseconds)
    if not ordered:
        return dict(count=0)
    count = len(ordered)
    picks = {f'p{p}': _ms(ordered[max(math.ceil(p * count / 100) - 1, 0)]) for p in PERCENTILES}
    return dict(count=count, **picks, max=_ms(ordered[-1]))


def peak_in_flight(rows):
    """The most calls open at once, from each call's dispatch to its end (half-open)."""
    events = sorted(event for row in rows if row['total_ns'] > 0
                    for event in ((row['start_ns'], 1), (row['start_ns'] + row['total_ns'], -1)))
    open_calls = peak = 0
    for _, step in events:
        open_calls += step
        peak = max(peak, open_calls)
    return peak


def _ok(row):
    return 'error' not in row and row['status'] == OK


def _status(row):
    return GRPC_CODES[row['status']] if 0 <= row['status'] < len(GRPC_CODES) else 'other'


def _error(row):
    category = row['error']
    return category if known_failure(category) else 'other'


def _summary(rows, clients, succeeded):
    require(len(rows) == clients, 'the probe answered another number of calls')
    require(all('start_ns' in row and 'grpc_bytes' in row for row in rows),
            'probe rows lack dispatch times or gRPC byte counts')
    good = [row for row, success in zip(rows, succeeded, strict=True) if success]
    starts = [row['start_ns'] for row in rows]
    peak = peak_in_flight(rows)
    return dict(
        clients=clients, attempted=len(rows), successes=len(good),
        statuses=dict(sorted(Counter(_status(row) for row in rows if 'error' not in row).items())),
        errors=dict(sorted(Counter(_error(row) for row in rows if 'error' in row).items())),
        concurrency=dict(target=clients, peak_in_flight=peak, reached_target=peak >= clients,
                         dispatch_spread_ms=_ms(max(starts) - min(starts))),
        bytes=dict(sealed=sum(row['sealed_bytes'] for row in rows),
                   grpc=sum(row['grpc_bytes'] for row in rows),
                   max_sealed=max(row['sealed_bytes'] for row in rows),
                   successful_sealed=sum(row['sealed_bytes'] for row in good),
                   successful_grpc=sum(row['grpc_bytes'] for row in good)),
        latency_ms=dict(all=_latency(row['total_ns'] for row in rows),
                        successful=_latency(row['total_ns'] for row in good)),
        pushback=sum(row.get('pushback_ms') is not None for row in rows))


def _wave(route, requests, judge, *, summary):
    """Sends one wave between two metric reads; `judge(row, replies, violations)` marks a success.

    An OK call whose sealed response reaches `SEALED_TARGET` fails whatever the judge says.
    """
    gateway_before = samples(route.gateway)
    readers_before = [samples(url) for url in route.fleet.ops]
    rows, replies = route.probe(requests, summary=summary)
    gateway_after = samples(route.gateway)
    readers_after = [samples(url) for url in route.fleet.ops]
    violations = set()
    succeeded = []
    for row, reply in zip(rows, replies, strict=True):
        success = judge(row, reply, violations)
        if _ok(row) and row['sealed_bytes'] >= SEALED_TARGET:
            violations.add('sealed_target')
            success = False
        succeeded.append(success)
    report = _summary(rows, len(requests), succeeded)
    gateway = _deltas(GATEWAY_COUNTERS, gateway_before, gateway_after, violations)
    readers = [_deltas(READER_COUNTERS, before, after, violations)
               for before, after in zip(readers_before, readers_after, strict=True)]
    report.update(gateway=gateway, readers=readers,
                  refusals_by_source=_refusals_by_source(gateway, readers),
                  violations=sorted(violations))
    return report


def _require_clients(clients):
    require(clients in WAVE_CLIENTS, f'a wave has {" or ".join(map(str, WAVE_CLIENTS))} clients')


def range_wave(route, clients, first_height, blocks):
    """Streams `clients` overlapping ranges of `blocks` blocks at once, client `i` from `first_height + i`.

    A call succeeds when it ends with OK after exactly `blocks` messages, within
    the single-call idle and total limits. `max_idle_ms` is the longest idle
    wait of any OK range, or None when no range ended with OK.
    """
    _require_clients(clients)
    require(first_height >= 0 and 1 <= blocks <= GATEWAY_MAX_SPAN, 'the range is out of bounds')
    requests = [('GetBlockRange', '-',
                 encode('BlockRange', start=dict(height=first_height + index),
                        end=dict(height=first_height + index + blocks - 1)))
                for index in range(clients)]

    idle = []

    def judge(row, _replies, violations):
        if not _ok(row):
            return False
        idle.append(range_idle_ns(row))
        failed = {name for name, reached in (('range_block_count', row['messages'] != blocks),
                                             ('range_idle_limit', idle[-1] >= RANGE_IDLE_NS),
                                             ('range_total_limit', row['total_ns'] >= RANGE_TOTAL_NS))
                  if reached}
        violations.update(failed)
        return not failed

    report = _wave(route, requests, judge, summary=True)
    return dict(kind='range', blocks=blocks, first_height=first_height,
                last_height=first_height + clients + blocks - 2,
                max_idle_ms=_ms(max(idle)) if idle else None, **report)


def send_wave(route, clients, raw):
    """Sends `clients` separately sealed copies of `raw`, a transaction the chain already holds.

    Keep each OK answer in the tally. Only a single duplicate refusal below
    the client time and size targets counts as a success.
    """
    _require_clients(clients)
    require(raw, 'the send wave needs a mined transaction')
    body = encode('RawTransaction', data=raw)
    answers = Counter()

    def judge(row, replies, violations):
        if not _ok(row):
            return False
        try:
            code = decode('SendResponse', replies[0]).errorCode if len(replies) == 1 else None
        except CheckFailed:
            code = None
        answer = {ALREADY_IN_CHAIN: 'duplicate', 0: 'accepted'}.get(code, 'other')
        answers[answer] += 1
        failed = {name for name, reached in (('send_not_duplicate', answer != 'duplicate'),
                                             ('send_total_limit', row['total_ns'] >= SEND_TOTAL_NS))
                  if reached}
        violations.update(failed)
        return not failed

    report = _wave(route, [('SendTransaction', '-', body)] * clients, judge, summary=False)
    return dict(kind='send', transaction_bytes=len(raw), answers=dict(sorted(answers.items())),
                **report)
