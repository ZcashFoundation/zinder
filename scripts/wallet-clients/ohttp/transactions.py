"""Send and mempool checks through an OHTTP gateway on an isolated Regtest fleet.

`check_transactions` spends the fleet's fixed public Regtest coinbases with
the test signer. With the security store's replica stopped, the gateway must
refuse one sealed SendTransaction before it reaches Zinder while reads still
work. With the replica back, the same transaction must go upstream once and
reach the node unchanged. A GetMempoolStream through the relay must then show
the pending bytes, stay open until a block is mined, end because of that block,
and after the new tip show only a second pending transaction. Results carry
counts, heights, sizes, and relative durations only, never transaction ids,
addresses, payloads, or clock readings.
"""

import json
from pathlib import Path
import re
import subprocess
import time

from blocks import decode, direct, encode
from probe import CheckFailed, require
from fleet import MINER_ADDRESS, ROOT

UNAVAILABLE = 14
ALREADY_IN_CHAIN = -27
COINBASE_MATURITY = 100
SIGN_TIMEOUT_SECONDS = 600
# The gateway also ends an idle poll with OK after LONG_POLL_IDLE_SECS (default 3).
# Leave half a second between the measured end and that cutoff.
HOLD_SECONDS = 0.2
END_LIMIT_SECONDS = 2.5
TXID = re.compile('[0-9a-f]{64}')


def build_signers():
    """Locate both Regtest examples in Cargo's selected target directory."""
    build = subprocess.run(
        ['cargo', 'build', '--locked', '-p', 'zinder-testkit', '--example', 'sign_test_spend',
         '--example', 'sign_conflicting_spends', '--message-format=json-render-diagnostics'],
        cwd=ROOT, check=True, text=True, stdout=subprocess.PIPE)
    examples = {}
    for line in build.stdout.splitlines():
        item = json.loads(line)
        if (item['reason'] == 'compiler-artifact' and item.get('executable')
                and 'example' in item['target']['kind']):
            examples[item['target']['name']] = Path(item['executable'])
    signer = examples.get('sign_test_spend')
    spends = examples.get('sign_conflicting_spends')
    require(signer and signer.is_file() and spends == signer.with_name('sign_conflicting_spends')
            and spends.is_file(), 'Cargo did not build both Regtest signers together')
    return signer


def mature_outputs(fleet):
    """Returns the node's unspent miner coinbase outputs that the next block can spend, oldest first."""
    spend_height = int(fleet.rpc('getblockcount', [])) + 1
    outputs = fleet.rpc('getaddressutxos', [dict(addresses=[MINER_ADDRESS])])
    return sorted((output for output in outputs
                   if int(output['height']) + COINBASE_MATURITY <= spend_height),
                  key=lambda output: (int(output['height']), int(output['outputIndex'])))


def sign(fleet, signer, utxo, pool='transparent'):
    """Signs a spend of one test-key output for the next block and returns the raw transaction."""
    try:
        signed = subprocess.run(
            [str(signer), fleet.node, pool, utxo['txid'], str(utxo['outputIndex']),
             str(utxo['satoshis'])],
            capture_output=True, text=True, timeout=SIGN_TIMEOUT_SECONDS, check=False)
    except subprocess.TimeoutExpired:
        raise CheckFailed('the test signer did not finish') from None
    require(signed.returncode == 0, f'the test signer exited with status {signed.returncode}')
    try:
        raw = bytes.fromhex(signed.stdout.strip())
    except ValueError:
        raise CheckFailed('the test signer printed no transaction hex') from None
    require(raw, 'the test signer printed no transaction hex')
    return raw


def _counts(route):
    gateway, reader = route.gateway_count, route.reader_count
    ends = 'ohttp_mempool_upstream_streams_total'
    return dict(
        waits_failed=gateway('ohttp_replay_write_wait_total', result='failed'),
        waits_ok=gateway('ohttp_replay_write_wait_total', result='ok'),
        upstream_sends=gateway('ohttp_upstream_calls_total', rpc='SendTransaction'),
        accepted=gateway('ohttp_send_tx_results_total', result='accepted'),
        reader_sends=reader('zinder_wallet_rpc_requests_total', method='SendTransaction'),
        reader_sends_ok=reader('zinder_wallet_rpc_requests_total', method='SendTransaction',
                               grpc_code='ok'),
        upstream_streams=gateway('ohttp_upstream_calls_total', rpc='GetMempoolStream'),
        block_ends=gateway(ends, reason='new_block') + gateway(ends, reason='upstream_end'),
        error_ends=gateway(ends, reason='error') + gateway(ends, reason='stream_error'))


def _expect_changes(before, route, label, **expected):
    after = _counts(route)
    for name, change in expected.items():
        observed = after[name] - before[name]
        require(observed == change, f'{label}: {name} changed by {observed:g}, expected {change}')


def _pending(fleet):
    return fleet.rpc('getrawmempool', [])


def _withheld_send(fleet, route, body, height):
    before = _counts(route)
    route.compose('stop', 'replica')
    try:
        route.wait_replica(False)
        require(not route.call('SendTransaction', body, expected=UNAVAILABLE),
                'the gateway answered a send it could not decide')
        _expect_changes(before, route, 'withheld replica', waits_failed=1, waits_ok=0,
                        upstream_sends=0, accepted=0, reader_sends=0)
        require(not _pending(fleet), 'a refused send reached the node')
        request = encode('ChainSpec')
        latest = route.call('GetLatestBlock', request)
        require(len(latest) == 1 and decode('BlockID', latest[0]).height == height,
                'reads stopped while the replica was withheld')
        require(latest == direct(fleet.readers[0], 'GetLatestBlock', request),
                'the gateway and a direct reader sent different GetLatestBlock bytes')
    finally:
        route.compose('start', 'replica')
        route.wait_replica(True)
    return dict(status=UNAVAILABLE, write_waits_failed=1, upstream_sends=0, reader_sends=0,
                node_pending=0, read_height=height)


def _accepted_send(fleet, route, raw, body):
    before = _counts(route)
    replies = route.call('SendTransaction', body)
    require(len(replies) == 1, 'SendTransaction must send one message')
    answer = decode('SendResponse', replies[0])
    require(answer.errorCode == 0, f'the send was refused with code {answer.errorCode}')
    txid = answer.errorMessage
    require(TXID.fullmatch(txid), 'the accepted send did not name a transaction id')
    _expect_changes(before, route, 'accepted send', waits_ok=1, waits_failed=0, upstream_sends=1,
                    accepted=1, reader_sends=1, reader_sends_ok=1)
    require(_pending(fleet) == [txid], 'the node does not hold exactly the sent transaction')
    require(fleet.rpc('getrawtransaction', [txid, 0]) == raw.hex(),
            'the node holds other bytes under the returned transaction id')
    return txid, dict(error_code=0, txid_matches_node=True, write_waits_ok=1, upstream_sends=1,
                      reader_sends=1, node_pending=1, transaction_bytes=len(raw))


def _stream_across_block(fleet, route, raw, txid, label):
    """Requires the stream to send `raw` pending, stay open until mining, and end at the block.

    The callback runs when the host reads the probe's record, which may lag the
    probe, so the stream may already have ended. After a hold it mines only if
    the gateway still has one subscriber on a new upstream session that has not
    ended. The host clock starts before the probe dispatches the call, so a
    probe total above the host time through `generate` places the
    authenticated end after mining without comparing the two clocks' epochs.
    """
    expected = encode('RawTransaction', data=raw, height=0)
    height = int(fleet.rpc('getblockcount', [])) + 1
    mined, mining_ns = None, None
    before = _counts(route)

    def on_message(payload):
        nonlocal mined, mining_ns
        require(mined is None and payload == expected,
                f'{label}: the stream sent other bytes than the one pending transaction')
        time.sleep(HOLD_SECONDS)
        require(route.gateway_count('ohttp_mempool_subscribers') == 1,
                f'{label}: the gateway did not hold one mempool subscriber before mining')
        _expect_changes(before, route, f'{label} before mining', upstream_streams=1, block_ends=0,
                        error_ends=0)
        mined = fleet.rpc('generate', [1])
        mining_ns = time.monotonic_ns() - start

    start = time.monotonic_ns()
    replies = route.call('GetMempoolStream', encode('Empty'), on_message=on_message)
    result = route.calls[-1]
    require(replies == [expected] and mined and len(mined) == 1 and result['method'] == 'GetMempoolStream',
            f'{label}: the stream ended without the pending transaction')
    _expect_changes(before, route, label, upstream_streams=1, block_ends=1, error_ends=0)
    gap = (result['total_ns'] - result['last_ns']) / 1e9
    require(gap >= HOLD_SECONDS, f'{label}: the stream ended {gap:.3f} s after the transaction, inside the hold')
    require(gap < END_LIMIT_SECONDS,
            f'{label}: the stream ended {gap:.2f} s after the transaction, too close to the idle cut')
    require(result['total_ns'] > mining_ns, f'{label}: the probe cannot place the stream end after mining')
    route.wait_tip(height)
    block = fleet.rpc('getblock', [str(height), 1])
    require(block['hash'] == mined[0] and txid in block['tx'],
            f'{label}: the mined block does not hold the pending transaction')
    require(not _pending(fleet), f'{label}: the mined transaction is still pending')
    return dict(messages=1, height=0, message_bytes=len(expected), end_seconds=round(gap, 3),
                upstream_streams=1, block_ends=1, mined_height=height, hold_seconds=HOLD_SECONDS,
                subscribers_before_mining=1,
                end_after_mining_min_seconds=(result['total_ns'] - mining_ns) / 1e9)


def check_transactions(fleet, route, signer):
    """Checks a refused and an accepted send, then the mempool stream across two blocks.

    `route` reaches the gateway through the relay and controls the security
    store's replica; `fleet` names the node and direct readers; `signer` is the
    built `sign_test_spend` example. The node must start with an empty mempool
    and ends with one again, two blocks higher. Keep the mined spend for the
    optional load check separate from the redacted report.
    """
    start = int(fleet.rpc('getblockcount', []))
    require(not _pending(fleet), 'the node mempool is not empty')
    outputs = mature_outputs(fleet)
    require(outputs, 'no mature test coinbase output')
    raw = sign(fleet, signer, outputs[0])
    body = encode('RawTransaction', data=raw)
    withheld = _withheld_send(fleet, route, body, start)
    txid, accepted = _accepted_send(fleet, route, raw, body)
    observed = _stream_across_block(fleet, route, raw, txid, 'first mempool stream')

    outputs = mature_outputs(fleet)
    require(outputs, 'no second mature test coinbase output')
    second = sign(fleet, signer, outputs[0])
    second_txid = fleet.rpc('sendrawtransaction', [second.hex()])
    require(second != raw and _pending(fleet) == [second_txid],
            'the node does not hold exactly the second transaction')
    reopened = _stream_across_block(fleet, route, second, second_txid, 'reopened mempool stream')
    final = int(fleet.rpc('getblockcount', []))
    require(final == start + 2 and not _pending(fleet), 'the node is not clean two blocks higher')
    report = dict(start_height=start, final_height=final, node_pending=0,
                  send=dict(withheld_replica=withheld, accepted=accepted),
                  mempool=dict(observed=observed,
                               reopened=dict(reopened, first_transaction_absent=True)))
    return report, raw
