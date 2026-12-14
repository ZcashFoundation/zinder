#!/usr/bin/env python3
"""Synthetic checks for transactions.py: no node, signer, gateway, relay, or Zinder runs.

`Sim` keeps one fake node, gateway counters, and replica state in memory. The
fake route behaves as a correct gateway unless a test turns on one fault,
such as a refused send that still goes upstream, a hedged send, a cached or
stale mempool stream, a stream that ends before mining, or a stream cut by the
idle timer. Each fault must fail. `Clock` is the host clock: it moves only on a
sleep or a fake delay, and the fake probe measures from a dispatch after the
call starts, so stream timings are exact.
The signer tests run a stand-in signer script as a real subprocess.
"""
import hashlib
import json
import stat
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import transactions  # noqa: E402
from blocks import decode, encode  # noqa: E402
from probe import CheckFailed  # noqa: E402

TIP = 1_100
READER = '127.0.0.1:19067'
MS = 1_000_000
IDLE_NS = 3_000 * MS


def txid_of(raw):
    return hashlib.sha256(raw).hexdigest()


class Sim:
    """One fake node and route; `faults` names the misbehavior under test."""

    readers = (READER,)
    node = 'http://127.0.0.1:1'

    def __init__(self, *faults):
        self.faults = set(faults)
        self.tip = TIP
        self.height = TIP
        self.pending = {}
        self.blocks = {}
        self.utxos = [dict(txid=f'{h:064x}', outputIndex=0, satoshis=625_000_000, height=h,
                           address=transactions.MINER_ADDRESS) for h in (12, 11, 1_050)]
        self.spent = {}
        self.replica = True
        self.compose_calls, self.replica_waits, self.tip_waits = [], [], []
        self.metrics = {}
        self.stale = []
        self.signed = {}
        self.clock = Clock()
        self.calls = []
        # Host delays: call start to probe dispatch, dispatch to the frame, the
        # frame to its callback, generate, its return to the stream end, and the
        # end to the host reading the probe's final record.
        self.dispatch_ns, self.frame_ns, self.consume_ns = 5 * MS, 2 * MS, 1 * MS
        self.mine_ns, self.end_ns, self.drain_ns = 40 * MS, 20 * MS, 0
        self.generated_at = None

    # Fake node ------------------------------------------------------------

    def rpc(self, method, params):
        if method == 'getblockcount':
            return self.height
        if method == 'getrawmempool':
            return list(self.pending)
        if method == 'getaddressutxos':
            return [u for u in self.utxos if u['txid'] not in self.spent.values()]
        if method == 'getrawtransaction':
            raw = self.pending[params[0]]
            return (raw + b'!').hex() if 'other node bytes' in self.faults else raw.hex()
        if method == 'sendrawtransaction':
            return self.accept(bytes.fromhex(params[0]))
        if method == 'generate':
            self.clock.now += self.mine_ns
            block_hash = self.mine()
            self.generated_at = self.clock.now
            return [block_hash]
        if method == 'getblock':
            return self.blocks[int(params[0])]
        raise AssertionError(method)

    def accept(self, raw):
        txid = txid_of(raw)
        self.pending[txid] = raw
        return txid

    def mine(self):
        self.height += 1
        block_hash = f'{self.height:064x}'
        self.blocks[self.height] = dict(hash=block_hash, tx=['coinbase'] + list(self.pending))
        self.spent.update({txid: self.signed[raw] for txid, raw in self.pending.items()})
        self.stale.extend(self.pending.values())
        self.pending.clear()
        return block_hash

    def sign(self, fleet, signer, utxo, pool='transparent'):
        assert fleet is self and pool == 'transparent'
        raw = b'spend of ' + utxo['txid'].encode()
        self.signed[raw] = utxo['txid']
        return raw

    # Fake route -----------------------------------------------------------

    def count(self, name, value=1):
        self.metrics[name] = self.metrics.get(name, 0) + value

    def gateway_count(self, metric, **labels):
        key = {('ohttp_replay_write_wait_total', 'failed'): 'waits_failed',
               ('ohttp_replay_write_wait_total', 'ok'): 'waits_ok',
               ('ohttp_upstream_calls_total', 'SendTransaction'): 'upstream_sends',
               ('ohttp_upstream_calls_total', 'GetMempoolStream'): 'upstream_streams',
               ('ohttp_send_tx_results_total', 'accepted'): 'accepted',
               ('ohttp_mempool_upstream_streams_total', 'new_block'): 'new_block',
               ('ohttp_mempool_upstream_streams_total', 'upstream_end'): 'upstream_end',
               ('ohttp_mempool_upstream_streams_total', 'error'): 'error',
               ('ohttp_mempool_upstream_streams_total', 'stream_error'): 'stream_error',
               ('ohttp_mempool_subscribers', None): 'subscribers'}
        label = labels.get('result') or labels.get('rpc') or labels.get('reason')
        return float(self.metrics.get(key[(metric, label)], 0))

    def reader_count(self, metric, **labels):
        assert metric == 'zinder_wallet_rpc_requests_total' and labels['method'] == 'SendTransaction'
        return float(self.metrics.get('reader_sends_ok' if 'grpc_code' in labels else 'reader_sends', 0))

    def compose(self, *args):
        self.compose_calls.append(args)
        self.replica = args == ('start', 'replica')
        return ''

    def wait_replica(self, connected):
        assert connected == self.replica
        self.replica_waits.append(connected)

    def wait_tip(self, height):
        assert height == self.height
        self.tip_waits.append(height)

    def call(self, method, body=b'', *, timeout='-', expected=0, on_message=None):
        if method != 'GetMempoolStream':
            self.calls.append(dict(method=method))
        if method == 'GetLatestBlock':
            assert expected == 0
            return [encode('BlockID', height=self.height, hash=b'\x01' * 32)]
        if method == 'SendTransaction':
            return self.send(decode('RawTransaction', body).data, expected)
        if method == 'GetMempoolStream':
            return self.stream(on_message)
        raise AssertionError(method)

    def send(self, raw, expected):
        if not self.replica:
            self.count('waits_failed')
            if 'refusal goes upstream' in self.faults:
                self.count('upstream_sends')
            assert expected == transactions.UNAVAILABLE
            return []
        assert expected == 0
        self.count('waits_ok')
        self.count('upstream_sends')
        self.count('reader_sends', 2 if 'hedged send' in self.faults else 1)
        self.count('reader_sends_ok')
        txid = self.accept(raw)
        self.count('accepted')
        named = txid_of(b'other') if 'wrong txid' in self.faults else txid
        return [encode('SendResponse', errorCode=0, errorMessage=named)]

    def stream(self, on_message):
        dispatched = self.clock.now + self.dispatch_ns
        frame_at = dispatched + self.frame_ns
        consume = self.consume_ns
        if 'cached stream' not in self.faults:
            self.count('upstream_streams')
        self.count('subscribers')
        frames = list(self.pending.values())
        if 'stale stream' in self.faults:
            frames = self.stale + frames
        if 'duplicate frame' in self.faults:
            frames = frames * 2
        ended_at = None
        if 'snapshot end' in self.faults:
            # The upstream session ends after the snapshot, before the host reads
            # it, and the subscriber's own drop is not yet recorded.
            ended_at = frame_at + MS
            self.count('upstream_end')
            self.count('subscribers')
        elif 'subscriber gone' in self.faults:
            ended_at = frame_at + MS
        elif 'buffered idle eof' in self.faults:
            # The frame and the idle cut's end are both buffered before the callback runs.
            ended_at = frame_at + IDLE_NS
            consume = IDLE_NS + 500 * MS
        if ended_at is not None:
            self.count('subscribers', -1)
        self.clock.now = frame_at + consume
        sent = []
        for raw in frames:
            payload = encode('RawTransaction', data=raw, height=0)
            sent.append(payload)
            on_message(payload)
        if ended_at is None:
            self.count('subscribers', -1)
            if 'idle cut' in self.faults:
                ended_at = frame_at + IDLE_NS
            else:
                ended_at = self.generated_at + self.end_ns
                self.count('new_block' if len(self.stale) % 2 else 'upstream_end')
        self.clock.now = max(self.clock.now, ended_at) + self.drain_ns
        self.calls.append(dict(method='GetMempoolStream', status=0, messages=len(sent),
                               first_ns=frame_at - dispatched, last_ns=frame_at - dispatched,
                               total_ns=ended_at - dispatched))
        return sent


class Clock:
    """Host monotonic time in nanoseconds; reading it does not advance it."""

    def __init__(self):
        self.now = 0

    def monotonic_ns(self):
        return self.now

    def sleep(self, seconds):
        self.now += round(seconds * 1e9)


class CheckTransactionsTests(unittest.TestCase):
    def run_check(self, sim):
        with patch.object(transactions, 'sign', sim.sign), \
                patch.object(transactions, 'direct', lambda *_args, **_kw: sim.call('GetLatestBlock')), \
                patch.object(transactions, 'time', sim.clock):
            return transactions.check_transactions(sim, sim, Path('/unused/sign_test_spend'))

    def refused(self, sim, pattern):
        with self.assertRaisesRegex(CheckFailed, pattern):
            self.run_check(sim)

    def refused_before_mining(self, sim, pattern):
        self.refused(sim, pattern)
        self.assertEqual((sim.height, len(sim.pending), len(sim.blocks)), (TIP, 1, 0))

    def test_correct_route_passes_and_leaves_a_clean_node_two_blocks_higher(self):
        sim = Sim()
        report, mined = self.run_check(sim)
        self.assertEqual(mined, sim.stale[0])
        self.assertEqual((report['start_height'], report['final_height']), (TIP, TIP + 2))
        self.assertEqual(sim.pending, {})
        self.assertEqual(sim.compose_calls, [('stop', 'replica'), ('start', 'replica')])
        self.assertEqual(sim.replica_waits, [False, True])
        self.assertEqual(sim.tip_waits, [TIP + 1, TIP + 2])
        self.assertEqual(report['send']['withheld_replica']['status'], 14)
        self.assertEqual(report['mempool']['observed']['mined_height'], TIP + 1)
        self.assertEqual(report['mempool']['reopened']['mined_height'], TIP + 2)
        self.assertEqual(sim.metrics['upstream_sends'], 1)
        self.assertEqual((sim.metrics['new_block'], sim.metrics['upstream_end']), (1, 1))
        for stream in ('observed', 'reopened'):
            receipt = report['mempool'][stream]
            # The callback's delay, the hold, generate, and the end after it.
            self.assertEqual(receipt['end_seconds'], 0.261)
            self.assertEqual(receipt['end_after_mining_min_seconds'], 0.015)
            self.assertEqual((receipt['hold_seconds'], receipt['subscribers_before_mining']), (0.2, 1))
            self.assertEqual((receipt['messages'], receipt['block_ends']), (1, 1))

    def test_late_read_of_a_valid_probe_finish_passes(self):
        sim = Sim()
        sim.drain_ns = 10_000 * MS
        report, _ = self.run_check(sim)
        self.assertEqual(report['final_height'], TIP + 2)

    def test_stream_ending_with_its_snapshot_fails_without_mining(self):
        self.refused_before_mining(Sim('snapshot end'),
                                   'first mempool stream before mining: block_ends changed by 1')

    def test_subscriber_already_gone_fails_without_mining(self):
        self.refused_before_mining(Sim('subscriber gone'), 'did not hold one mempool subscriber')

    def test_frame_and_idle_end_buffered_before_the_callback_fail_without_mining(self):
        self.refused_before_mining(Sim('buffered idle eof'), 'did not hold one mempool subscriber')

    def test_end_during_mining_fails(self):
        sim = Sim()
        sim.end_ns = -10 * MS
        self.refused(sim, 'first mempool stream: the probe cannot place the stream end after mining')

    def test_end_equal_to_the_host_time_through_mining_fails(self):
        sim = Sim()
        # The probe dispatch delay is unknown to the check, so an end this soon is unproven.
        sim.end_ns = sim.dispatch_ns
        self.refused(sim, 'first mempool stream: the probe cannot place the stream end after mining')
        sim = Sim()
        sim.end_ns = sim.dispatch_ns + 1
        report, _ = self.run_check(sim)
        self.assertEqual(report['mempool']['observed']['end_after_mining_min_seconds'], 1e-9)

    def test_result_carries_no_transaction_ids_addresses_or_payloads(self):
        sim = Sim()
        report, _ = self.run_check(sim)
        text = json.dumps(report)
        secrets = [transactions.MINER_ADDRESS] + [u['txid'] for u in sim.utxos]
        for block in sim.blocks.values():
            secrets += [block['hash']] + block['tx'][1:]
        secrets += [raw.hex() for raw in sim.stale]
        for secret in secrets:
            self.assertNotIn(secret, text)

    def test_refused_send_that_still_goes_upstream_fails_and_restores_the_replica(self):
        sim = Sim('refusal goes upstream')
        self.refused(sim, 'withheld replica: upstream_sends changed by 1')
        self.assertEqual(sim.compose_calls[-1], ('start', 'replica'))
        self.assertEqual(sim.replica_waits, [False, True])

    def test_hedged_send_reaching_two_readers_fails(self):
        self.refused(Sim('hedged send'), 'accepted send: reader_sends changed by 2')

    def test_returned_txid_that_the_node_does_not_hold_fails(self):
        self.refused(Sim('wrong txid'), 'does not hold exactly the sent transaction')

    def test_node_bytes_that_differ_from_the_signed_spend_fail(self):
        self.refused(Sim('other node bytes'), 'other bytes under the returned transaction id')

    def test_stream_cut_by_the_idle_timer_fails(self):
        self.refused(Sim('idle cut'), 'first mempool stream: block_ends changed by 0')

    def test_stream_ending_after_the_idle_window_fails_despite_a_block_end(self):
        sim = Sim()
        sim.end_ns = IDLE_NS
        self.refused(sim, r'ended 3\.24 s after the transaction, too close to the idle cut')

    def test_idle_margin_is_strict(self):
        sim = Sim()
        sim.end_ns = 2_500 * MS - sim.consume_ns - 200 * MS - sim.mine_ns
        self.refused(sim, 'too close to the idle cut')
        sim = Sim()
        sim.end_ns = 2_500 * MS - sim.consume_ns - 200 * MS - sim.mine_ns - 1
        report, _ = self.run_check(sim)
        self.assertEqual(report['final_height'], TIP + 2)

    def test_cached_stream_without_an_upstream_call_fails_without_mining(self):
        sim = Sim('cached stream')
        self.refused(sim, 'first mempool stream before mining: upstream_streams changed by 0')
        self.assertEqual(sim.height, TIP)

    def test_reopened_stream_that_replays_the_mined_transaction_fails(self):
        sim = Sim('stale stream')
        self.refused(sim, 'reopened mempool stream: the stream sent other bytes')
        self.assertEqual(sim.height, TIP + 1)

    def test_duplicate_frame_fails(self):
        self.refused(Sim('duplicate frame'), 'first mempool stream: the stream sent other bytes')

    def test_pending_transaction_at_the_start_fails_before_any_send(self):
        sim = Sim()
        sim.pending['00' * 32] = b'foreign'
        self.refused(sim, 'mempool is not empty')
        self.assertEqual(sim.compose_calls, [])

    def test_no_mature_coinbase_fails(self):
        sim = Sim()
        sim.height = 100
        self.refused(sim, 'no mature test coinbase output')


class MatureOutputTests(unittest.TestCase):
    def test_only_outputs_the_next_block_can_spend_oldest_first(self):
        sim = Sim()
        sim.height = 1_148
        self.assertEqual([u['height'] for u in transactions.mature_outputs(sim)], [11, 12])
        sim.height = 1_149
        self.assertEqual([u['height'] for u in transactions.mature_outputs(sim)], [11, 12, 1_050])


class SignTests(unittest.TestCase):
    def signer(self, body):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / 'sign_test_spend'
        path.write_text(f'#!{sys.executable}\nimport sys\n{body}\n')
        path.chmod(path.stat().st_mode | stat.S_IXUSR)
        return path

    def test_build_requires_both_artifacts_even_if_an_old_binary_exists(self):
        signer = self.signer("print('00')")
        pair = signer.with_name('sign_conflicting_spends')
        pair.touch()

        def artifact(path):
            return json.dumps(dict(reason='compiler-artifact', executable=str(path),
                                   target=dict(name=path.name, kind=['example'])))

        with patch.object(transactions.subprocess, 'run') as build:
            build.return_value.stdout = artifact(signer)
            with self.assertRaisesRegex(CheckFailed, 'both Regtest signers'):
                transactions.build_signers()
            build.return_value.stdout += '\n' + artifact(pair)
            self.assertEqual(transactions.build_signers(), signer)
            pair.unlink()
            with self.assertRaisesRegex(CheckFailed, 'both Regtest signers'):
                transactions.build_signers()

    def test_passes_node_pool_and_outpoint_and_returns_the_printed_bytes(self):
        signer = self.signer("print(' '.join(sys.argv[1:]).encode().hex())")
        utxo = dict(txid='ab' * 32, outputIndex=1, satoshis=5)
        raw = transactions.sign(Sim(), signer, utxo, pool='ironwood')
        self.assertEqual(raw, f'{Sim.node} ironwood {"ab" * 32} 1 5'.encode())

    def test_failing_signer_reports_only_its_status(self):
        signer = self.signer("print('secret', file=sys.stderr); sys.exit(3)")
        with self.assertRaisesRegex(CheckFailed, r'^the test signer exited with status 3$'):
            transactions.sign(Sim(), signer, dict(txid='ab', outputIndex=0, satoshis=1))

    def test_signer_without_hex_fails(self):
        for body in ("print('not hex')", "print()"):
            with self.assertRaisesRegex(CheckFailed, 'no transaction hex'):
                transactions.sign(Sim(), self.signer(body), dict(txid='ab', outputIndex=0, satoshis=1))


if __name__ == '__main__':
    unittest.main()
