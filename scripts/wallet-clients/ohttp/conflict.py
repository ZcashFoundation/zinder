"""Duplicate-nullifier rejection through an OHTTP gateway on an isolated Regtest fleet.

`check_conflict` funds one Ironwood note of the broadcast test key, signs two
distinct transactions that spend it, and mines the first. The node then
rejects the second in two variants: a fresh validation and, while it is
cached, the cached rejection. Every sealed SendTransaction of the second must
reach one reader and carry exactly the code and UTF-8 message bytes the node
gives at that moment, so a replayed sealed request, a cached gateway answer,
or a rewritten message fails. A resend of the mined first transaction must
come back as already in the chain. Results carry codes, counts, heights, and
sizes only, never transactions, transaction ids, or message text.
"""

import json
import subprocess

from blocks import decode, direct, encode
from probe import CheckFailed, require
from transactions import SIGN_TIMEOUT_SECONDS, mature_outputs, sign

DUPLICATE_NULLIFIER = 'duplicate nullifier'
ALREADY_IN_CHAIN = -27


def _pending(fleet):
    return fleet.rpc('getrawmempool', [])


def _mine(fleet, route, raw, label):
    """Mines `raw` alone in the next block and waits for the route to serve that tip."""
    try:
        txid = fleet.rpc('sendrawtransaction', [raw.hex()])
    except RuntimeError:
        raise CheckFailed(f'the node refused the {label}') from None
    require(_pending(fleet) == [txid], f'the node does not hold exactly the {label}')
    fleet.rpc('generate', [1])
    height = int(fleet.rpc('getblockcount', []))
    require(txid in fleet.rpc('getblock', [str(height), 1])['tx'],
            f'the next block does not hold the {label}')
    route.wait_tip(height)
    return height


def _ironwood_commitments(fleet, tip):
    replies = direct(fleet.readers[0], 'GetBlockRange',
                     encode('BlockRange', start=dict(height=1), end=dict(height=tip)))
    blocks = [decode('CompactBlock', payload) for payload in replies]
    require([block.height for block in blocks] == list(range(1, tip + 1)),
            'the direct range did not send every height from 1 to the tip in order')
    commitments = [action.cmx for block in blocks for tx in block.vtx
                   for action in tx.ironwoodActions]
    require(commitments and all(len(cmx) == 32 for cmx in commitments),
            'the direct range sent no well-formed Ironwood commitment')
    return commitments


def _sign_spends(signer, node, funding, commitments):
    request = json.dumps(dict(funding=funding.hex(), commitments=[c.hex() for c in commitments]))
    try:
        signed = subprocess.run([str(signer.with_name('sign_conflicting_spends')), node], input=request,
                                capture_output=True, text=True, timeout=SIGN_TIMEOUT_SECONDS,
                                check=False)
    except subprocess.TimeoutExpired:
        raise CheckFailed('the conflicting-spend signer did not finish') from None
    require(signed.returncode == 0,
            f'the conflicting-spend signer exited with status {signed.returncode}')
    try:
        spends = json.loads(signed.stdout)
        first, second = bytes.fromhex(spends['first']), bytes.fromhex(spends['second'])
    except (ValueError, KeyError, TypeError):
        raise CheckFailed('the conflicting-spend signer printed no transaction pair') from None
    require(first and second and first != second,
            'the conflicting-spend signer did not print two distinct transactions')
    return first, second


def _node_rejection(fleet, raw):
    """Returns the node's direct rejection of `raw` as (code, UTF-8 message bytes)."""
    try:
        error = fleet.rpc_error('sendrawtransaction', [raw.hex()])
    except RuntimeError:
        raise CheckFailed('the node accepted the conflicting spend') from None
    code, text = error.get('code'), error.get('message')
    require(isinstance(code, int) and isinstance(text, str), 'the node rejection is malformed')
    message = text.encode()
    require(code not in (0, ALREADY_IN_CHAIN) and DUPLICATE_NULLIFIER in text.lower(),
            f'the node rejected the conflicting spend with code {code} '
            'and no duplicate-nullifier text')
    require(not _pending(fleet), 'the node holds a transaction after a rejection')
    return code, message


def _counts(route):
    return dict(
        upstream_sends=route.gateway_count('ohttp_upstream_calls_total', rpc='SendTransaction'),
        reader_sends=route.reader_count('zinder_wallet_rpc_requests_total',
                                        method='SendTransaction'),
        double_spend=route.gateway_count('ohttp_send_tx_results_total', result='double_spend'),
        mined=route.gateway_count('ohttp_send_tx_results_total', result='mined'))


def _gateway_send(route, raw, label):
    """Sends `raw` in a fresh sealed request; returns (code, UTF-8 message, counter changes)."""
    before = _counts(route)
    replies = route.call('SendTransaction', encode('RawTransaction', data=raw))
    require(len(replies) == 1, f'{label}: SendTransaction must send one message')
    answer = decode('SendResponse', replies[0])
    changes = {name: int(count - before[name]) for name, count in _counts(route).items()}
    require(changes['upstream_sends'] == 1 and changes['reader_sends'] == 1,
            f'{label}: the send reached {changes["reader_sends"]} readers over '
            f'{changes["upstream_sends"]} upstream calls, expected one')
    return answer.errorCode, answer.errorMessage.encode(), changes


def _require_same(gateway, node, label):
    code, message, _ = gateway
    require(code == node[0], f'{label}: the gateway sent code {code}, the node {node[0]}')
    require(message == node[1], f'{label}: the gateway message bytes differ from the node')


def _variant(code, message, changes=None):
    return dict(code=code, message_bytes=len(message), **({'counters': changes} if changes else {}))


def check_conflict(fleet, route, signer):
    """Checks that the gateway relays both node rejections of a conflicting spend unchanged.

    `route` reaches the gateway through the relay and reads its counters;
    `fleet` names the node, its direct readers, and `rpc_error`, which returns
    the node's JSON error object for a call it rejects. `signer` is the built
    `sign_test_spend` example, beside `sign_conflicting_spends`. The node must
    start with an empty mempool and ends with one again, three blocks higher.
    """
    start = int(fleet.rpc('getblockcount', []))
    require(not _pending(fleet), 'the node mempool is not empty')
    outputs = mature_outputs(fleet)
    require(outputs, 'no mature test coinbase output')
    funding = sign(fleet, signer, outputs[0], pool='ironwood')
    funded = _mine(fleet, route, funding, 'Ironwood funding')
    commitments = _ironwood_commitments(fleet, funded)
    first, second = _sign_spends(signer, fleet.node, funding, commitments)
    spent = _mine(fleet, route, first, 'first spend')

    fresh = _node_rejection(fleet, second)
    cached = _node_rejection(fleet, second)
    require(fresh != cached, 'the node rejected the second spend twice with the same code and text')
    through_cache = _gateway_send(route, second, 'second spend at the spending tip')
    _require_same(through_cache, cached, 'second spend at the spending tip')
    require(not _pending(fleet), 'the node holds a transaction after a gateway rejection')

    fleet.rpc('generate', [1])
    cleared = int(fleet.rpc('getblockcount', []))
    route.wait_tip(cleared)
    through_fresh = _gateway_send(route, second, 'second spend one block later')
    _require_same(through_fresh, fresh, 'second spend one block later')
    require(through_fresh[2]['double_spend'] == 1,
            'second spend one block later: the gateway did not count a double spend')

    resent = _gateway_send(route, first, 'resent first spend')
    require(resent[0] == ALREADY_IN_CHAIN,
            f'resent first spend: the gateway sent code {resent[0]}, expected {ALREADY_IN_CHAIN}')
    final = int(fleet.rpc('getblockcount', []))
    require(final == start + 3 and not _pending(fleet), 'the node is not clean three blocks higher')
    return dict(
        start_height=start, funding_height=funded, spend_height=spent, cleared_height=cleared,
        final_height=final, node_pending=0, ironwood_commitments=len(commitments),
        transaction_bytes=dict(funding=len(funding), first=len(first), second=len(second)),
        node=dict(fresh=_variant(*fresh), cached=_variant(*cached)),
        gateway=dict(cached=_variant(*through_cache), fresh=_variant(*through_fresh),
                     resent_first=_variant(*resent)),
        identical_bytes=dict(cached=True, fresh=True))
