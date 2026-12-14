"""Hedged-read and unary-deadline checks through an OHTTP gateway.

`check_deadlines` first pauses both disposable readers while one uncached
`GetTreeState` at a fixed historical height crosses the gateway, so its first
attempt has no response head by the hedge delay whichever reader it picked.
The check requires one upstream call and cache miss, a started hedge, exactly
one `GetTreeState` at each reader, and no retry, so neither a cache hit, a
retry, nor a follower call can pass for the hedge. The relayed winning reply
must equal both readers' direct answers before and after, at an unchanged tip.

Delayed `Ping` calls check the 9-second listener cap and a shorter client
deadline. The client must receive the refusal before its deadline expires.
"""

import threading
import time

from blocks import OK, decode, direct, encode
from probe import require
from fleet import READERS
from transport import HEDGE_MS, count, samples

UNAVAILABLE = 14
CLIENT_TIMEOUT_SECONDS = 2
# Ping intervals, client timeout, expected status, and the earliest end in seconds.
PINGS = (('completion', 8_000_000, '-', OK, 8.0),
         ('listener cap', 12_000_000, '-', UNAVAILABLE, 9.0),
         ('client deadline', 12_000_000, f'{CLIENT_TIMEOUT_SECONDS}S', UNAVAILABLE, 1.75))
LATE_SECONDS = 0.5
PUSHBACK_MS = range(500, 1_501)
# Readers stay paused at most this long, well inside the 10-second head deadline.
PAUSE_LIMIT_SECONDS = 5.0
SETTLE_SECONDS = 5.0
POLL_SECONDS = 0.02


def _tip(fleet):
    tip = (int(fleet.rpc('getblockcount', [])), bytes.fromhex(fleet.rpc('getbestblockhash', []))[::-1])
    for reader in fleet.readers:
        replies = direct(reader, 'GetLatestBlock', encode('ChainSpec'))
        require(len(replies) == 1, 'GetLatestBlock must send one message')
        latest = decode('BlockID', replies[0])
        require((latest.height, latest.hash) == tip, 'a reader tip differs from the node tip')
    return tip


def _direct_states(fleet, body):
    answers = [direct(reader, 'GetTreeState', body) for reader in fleet.readers]
    require(len(answers[0]) == 1 and all(a == answers[0] for a in answers),
            'the readers sent different GetTreeState bytes')
    return answers[0]


def _counts(fleet, route):
    gateway = route.gateway_count
    return dict(
        started=gateway('ohttp_lwd_hedges_total', event='started'),
        upstream=gateway('ohttp_upstream_calls_total', rpc='GetTreeState'),
        misses=gateway('ohttp_cache_requests_total', rpc='GetTreeState', result='miss'),
        hits=gateway('ohttp_cache_requests_total', rpc='GetTreeState', result='hit'),
        retries=sum(gateway(name) for name in ('ohttp_lwd_read_retries_total',
                                               'ohttp_lwd_connect_retries_total',
                                               'ohttp_lwd_unsent_retries_total')),
        readers=[count(samples(url), 'zinder_wallet_rpc_requests_total', method='GetTreeState')
                 for url in fleet.ops])


def _changes(before, after):
    return {k: [b - a for a, b in zip(v, after[k])] if k == 'readers' else after[k] - v
            for k, v in before.items()}


def _hold(route, before, worker):
    """Waits for the call upstream and its hedge, then two hedge delays more."""
    limit = time.monotonic() + PAUSE_LIMIT_SECONDS
    upstream_at = None
    while worker.is_alive() and time.monotonic() < limit:
        gateway = route.gateway_count
        if upstream_at is None and gateway('ohttp_upstream_calls_total', rpc='GetTreeState') > before['upstream']:
            upstream_at = time.monotonic()
        if (upstream_at is not None and gateway('ohttp_lwd_hedges_total', event='started') > before['started']
                and time.monotonic() >= upstream_at + 2 * HEDGE_MS / 1000):
            break
        time.sleep(POLL_SECONDS)


def _hedged_read(fleet, route):
    height = fleet.tip // 2
    body = encode('BlockID', height=height)
    tip = _tip(fleet)
    expected = _direct_states(fleet, body)
    state = decode('TreeState', expected[0])
    require(state.height == height and state.hash == fleet.rpc('getblockhash', [height]),
            'the readers sent the tree state of another block')
    before = _counts(fleet, route)
    outcome = {}

    def run():
        try:
            outcome['replies'] = route.call('GetTreeState', body)
        except Exception as error:  # noqa: BLE001 - re-raised on the checking thread
            outcome['error'] = error

    worker = threading.Thread(target=run, daemon=True)
    try:
        fleet.compose('pause', *READERS)
        worker.start()
        _hold(route, before, worker)
    finally:
        fleet.compose('unpause', *READERS)
    worker.join(130)
    require(not worker.is_alive(), 'the hedged read did not finish')
    if 'error' in outcome:
        raise outcome['error']
    settle = time.monotonic() + SETTLE_SECONDS
    while (min(_changes(before, _counts(fleet, route))['readers']) < 1
           and time.monotonic() < settle):
        time.sleep(POLL_SECONDS)
    change = _changes(before, _counts(fleet, route))
    require(change['upstream'] == 1 and change['misses'] == 1 and change['hits'] == 0,
            'the read was not one uncached upstream call')
    require(change['started'] >= 1, 'the gateway started no hedge')
    require(change['retries'] == 0, 'the gateway retried instead of hedging')
    require(change['readers'] == [1] * len(fleet.ops),
            f"readers received {change['readers']} GetTreeState calls, expected one each")
    require(outcome['replies'] == expected, 'the relayed reply differs from the direct readers')
    require(_direct_states(fleet, body) == expected, 'the direct readers changed their answer')
    require(_tip(fleet) == tip, 'the tip moved during the hedged read')
    return dict(height=height, tip_height=tip[0], tip_stable=True, message_bytes=len(expected[0]),
                hedges_started=int(change['started']), upstream_calls=1, cache_hits=0, retries=0,
                reader_requests=change['readers'],
                end_seconds=round(route.calls[-1]['total_ns'] / 1e9, 3))


def _ping(route, label, interval_us, timeout, status, bound):
    replies = route.call('Ping', encode('Duration', intervalUs=interval_us), timeout=timeout,
                         expected=status)
    result = route.calls[-1]
    head, end = result['head_ns'] / 1e9, result['total_ns'] / 1e9
    require(bound <= head <= end <= bound + LATE_SECONDS,
            f'{label}: head {head:.3f} s, end {end:.3f} s, expected within {LATE_SECONDS} s after {bound} s')
    if timeout != '-':
        require(result['total_ns'] < CLIENT_TIMEOUT_SECONDS * 1_000_000_000,
                f"{label}: end {result['total_ns']} ns, expected before the {timeout} client deadline")
    if status == OK:
        require(len(replies) == 1 and decode('PingResponse', replies[0]).entry >= 1,
                f'{label}: Ping must send one response')
        require(result['pushback_ms'] is None, f'{label}: a completed call carried retry pushback')
    else:
        require(not replies, f'{label}: a refused call sent a message')
        require(result['pushback_ms'] in PUSHBACK_MS, f'{label}: the listener retry pushback is missing')
    return dict(status=status, interval_seconds=interval_us / 1e6, grpc_timeout=timeout,
                bound_seconds=bound, head_seconds=head, end_seconds=end,
                pushback_ms=result['pushback_ms'])


def check_deadlines(fleet, route):
    """Checks one hedged read across paused readers, then the unary deadlines with `Ping`."""
    hedge = _hedged_read(fleet, route)
    pings = {case[0]: _ping(route, *case) for case in PINGS}
    return dict(hedged_read=hedge, unary_deadlines=pings)
