#!/usr/bin/env python3
"""Synthetic checks for conflict.py: no node, signer, gateway, relay, or Zinder runs.

`Sim` keeps one fake node that rejects a spend of a spent note fresh, then from
its cache until the next block, and one fake route that relays each send to
it. `refills` makes the node keep its cache across that many blocks, as
Zebra's resubmission of a queued rejection does. The route behaves as a
correct gateway and the node as the pinned Zebra unless a test turns on one
fault, such as a replayed answer, rewritten text, a hedged send, or drifted
node codes or text. Each fault must fail. A stand-in `sign_conflicting_spends`
script runs as a real subprocess.
"""
import json
import stat
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import conflict  # noqa: E402
from blocks import decode, encode  # noqa: E402
from probe import CheckFailed  # noqa: E402

TIP = 1_100
FUNDING, FIRST, SECOND = b'funding note', b'first spend', b'second spend'
CMX = bytes(range(32))
FRESH = (-25, 'failed to validate: duplicate nullifier ‘n’')
CACHED = (-1, 'transaction rejected: duplicate nullifier ‘n’')
SIGNER = """import json, sys
request = json.load(sys.stdin)
assert sys.argv[1:] == ['http://127.0.0.1:1']
assert request == dict(funding={funding!r}, commitments=[{cmx!r}])
print(json.dumps(dict(first={first!r}, second={second!r})))
"""


class Sim:
    """One fake node and route; `faults` names the misbehavior under test."""

    readers = ('127.0.0.1:19067',)
    node = 'http://127.0.0.1:1'

    def __init__(self, *faults, refills=0):
        self.faults = set(faults)
        self.refills = refills
        self.height = TIP
        self.pending, self.blocks, self.mined = {}, {}, set()
        self.note_spent = False
        self.blocks_after_spend = 0
        self.rejected = set()
        self.cached_answers = 0
        self.metrics = {}
        self.answers = {}
        self.tip_waits = []
        self.events = []

    def after_spend(self):
        """Events since the first spend was mined, as (kind, height or transaction)."""
        return self.events[self.events.index(('generate', TIP + 2)) + 1:]

    # Fake node ------------------------------------------------------------

    def rpc(self, method, params):
        if method == 'getblockcount':
            return self.height
        if method == 'getrawmempool':
            return list(self.pending)
        if method == 'getaddressutxos':
            return [dict(txid='ab' * 32, outputIndex=0, satoshis=625_000_000, height=1)]
        if method == 'sendrawtransaction':
            error, txid = self.submit(bytes.fromhex(params[0]))
            if error:
                raise RuntimeError(f'node sendrawtransaction failed: {error}')
            return txid
        if method == 'generate':
            return [self.mine()]
        if method == 'getblock':
            return self.blocks[int(params[0])]
        raise AssertionError(method)

    def rpc_error(self, method, params):
        assert method == 'sendrawtransaction'
        self.events.append(('direct', bytes.fromhex(params[0])))
        error, txid = self.submit(bytes.fromhex(params[0]))
        if not error:
            raise RuntimeError(f'node accepted {txid}')
        return error

    def submit(self, raw):
        txid = raw.hex()
        if raw in self.mined:
            return dict(code=-27, message=f'transaction {txid} is already in state'), None
        if raw == SECOND and self.note_spent and 'node accepts' not in self.faults:
            if raw in self.rejected and 'no node cache' not in self.faults:
                return self.rejection('cached', *CACHED), None
            self.rejected.add(raw)
            return self.rejection('fresh', *FRESH), None
        self.pending[txid] = raw
        return None, txid

    def rejection(self, variant, code, message):
        if f'{variant} code drift' in self.faults:
            code -= 1
        if f'{variant} text drift' in self.faults and self.blocks_after_spend:
            message += ' (drifted)'
        if variant == 'cached' and 'cached text varies' in self.faults:
            self.cached_answers += 1
            message += f' #{self.cached_answers}'
        return dict(code=code, message=message)

    def mine(self):
        self.height += 1
        self.events.append(('generate', self.height))
        self.blocks[self.height] = dict(tx=list(self.pending))
        self.mined.update(self.pending.values())
        self.blocks_after_spend += self.note_spent
        self.note_spent |= FIRST in self.pending.values()
        self.pending.clear()
        if self.rejected and self.refills:
            self.refills -= 1
        else:
            self.rejected.clear()
        return f'{self.height:064x}'

    def sign(self, fleet, signer, utxo, pool='transparent'):
        assert fleet is self and pool == 'ironwood'
        return FUNDING

    def direct(self, reader, method, body):
        assert (reader, method) == (self.readers[0], 'GetBlockRange')
        assert decode('BlockRange', body).end.height == self.height
        cmx_height = min(height for height, block in self.blocks.items() if block['tx'])
        return [encode('CompactBlock', height=height,
                       vtx=[dict(ironwoodActions=[dict(cmx=CMX)])] if height == cmx_height else [])
                for height in range(1, self.height + 1)]

    # Fake route -----------------------------------------------------------

    def count(self, name, value=1):
        self.metrics[name] = self.metrics.get(name, 0) + value

    def gateway_count(self, metric, **labels):
        return float(self.metrics.get(labels.get('rpc') or labels['result'], 0))

    def reader_count(self, metric, **labels):
        assert labels == dict(method='SendTransaction')
        return float(self.metrics.get('reader', 0))

    def wait_tip(self, height):
        assert height == self.height
        self.tip_waits.append(height)
        self.events.append(('wait', height))

    def call(self, method, body=b'', *, timeout='-', expected=0, on_message=None):
        assert method == 'SendTransaction' and expected == 0
        self.events.append(('send', decode('RawTransaction', body).data))
        if 'replayed answer' in self.faults and body in self.answers:
            return self.answers[body]
        self.count('SendTransaction')
        self.count('reader', 2 if 'hedged send' in self.faults else 1)
        error, txid = self.submit(decode('RawTransaction', body).data)
        code, message = (error['code'], error['message']) if error else (0, txid)
        if 'rewritten text' in self.faults or ('rewritten fresh' in self.faults
                                               and body not in self.answers):
            message = message.encode('ascii', 'replace').decode()
        if 'duplicate nullifier' in message and 'no classifier' not in self.faults:
            self.count('double_spend')
        if code == -27:
            self.count('mined')
        self.answers[body] = [encode('SendResponse', errorCode=code, errorMessage=message)]
        return self.answers[body]


class CheckConflictTests(unittest.TestCase):
    def signer(self, body=None):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / 'sign_conflicting_spends'
        path.write_text(f'#!{sys.executable}\n' + (body or SIGNER.format(
            funding=FUNDING.hex(), cmx=CMX.hex(), first=FIRST.hex(),
            second=SECOND.hex())))
        path.chmod(path.stat().st_mode | stat.S_IXUSR)
        return path.with_name('sign_test_spend')

    def run_check(self, sim, signer=None):
        with patch.object(conflict, 'sign', sim.sign), patch.object(conflict, 'direct', sim.direct):
            return conflict.check_conflict(sim, sim, signer or self.signer())

    def refused(self, sim, pattern, signer=None):
        with self.assertRaisesRegex(CheckFailed, pattern) as failure:
            self.run_check(sim, signer)
        return str(failure.exception)

    def assert_relayed(self, report, control_blocks):
        self.assertEqual(report['direct_control_blocks'], control_blocks)
        self.assertEqual((report['start_height'], report['final_height']),
                         (TIP, TIP + 2 + control_blocks))
        sizes = {variant: len(text.encode()) for variant, (_, text) in
                 dict(fresh=FRESH, cached=CACHED).items()}
        variants = {name: dict(code=code, message_bytes=sizes[name])
                    for name, (code, _) in dict(fresh=FRESH, cached=CACHED).items()}
        self.assertEqual(report['node'], variants)
        for name, variant in variants.items():
            self.assertLessEqual(variant.items(), report['gateway'][name].items())
        self.assertEqual(report['gateway']['fresh']['counters']['double_spend'], 1)
        self.assertEqual(report['gateway']['resent_first']['code'], -27)

    def test_correct_route_relays_both_node_variants_and_leaves_a_clean_node(self):
        sim = Sim()
        self.assert_relayed(self.run_check(sim), 1)
        self.assertEqual(sim.tip_waits, [TIP + 1, TIP + 2, TIP + 3])
        self.assertEqual(sim.after_spend(), [
            ('wait', TIP + 2), ('send', SECOND), ('direct', SECOND), ('send', SECOND),
            ('generate', TIP + 3), ('direct', SECOND), ('wait', TIP + 3), ('send', FIRST)])
        self.assertEqual(sim.pending, {})

    def test_one_cache_refill_earns_exactly_one_more_empty_block(self):
        sim = Sim(refills=1)
        self.assert_relayed(self.run_check(sim), 2)
        self.assertEqual(sim.tip_waits, [TIP + 1, TIP + 2, TIP + 4])
        self.assertEqual(sim.after_spend(), [
            ('wait', TIP + 2), ('send', SECOND), ('direct', SECOND), ('send', SECOND),
            ('generate', TIP + 3), ('direct', SECOND), ('generate', TIP + 4), ('direct', SECOND),
            ('wait', TIP + 4), ('send', FIRST)])

    def test_persistent_node_cache_fails_after_the_second_empty_block(self):
        sim = Sim(refills=2)
        self.refused(sim, '^empty block 2 after the spend: the gateway sent code -25, the node -1')
        self.assertEqual(sim.height, TIP + 4)
        self.assertEqual(sim.tip_waits, [TIP + 1, TIP + 2])
        self.assertEqual([event for event in sim.after_spend() if event[0] == 'send'],
                         [('send', SECOND)] * 2)

    def test_result_carries_no_transactions_ids_or_message_text(self):
        for sim in (Sim(), Sim(refills=1)):
            text = json.dumps(self.run_check(sim))
            for secret in (FUNDING, FIRST, SECOND, CMX):
                self.assertNotIn(secret.hex(), text)
            for secret in ('duplicate', 'already', 'ab' * 32):
                self.assertNotIn(secret, text)

    def test_replayed_gateway_answer_fails(self):
        self.refused(Sim('replayed answer'), '^second conflicting send: the send reached 0 readers')

    def test_rewritten_message_bytes_fail(self):
        self.refused(Sim('rewritten text'),
                     '^second conflicting send: the gateway message bytes differ')

    def test_rewritten_fresh_message_fails_at_the_direct_comparator(self):
        sim = Sim('rewritten fresh')
        self.refused(sim, '^empty block 1 after the spend: the gateway message bytes differ')
        self.assertEqual(sim.tip_waits, [TIP + 1, TIP + 2])

    def test_hedged_send_fails(self):
        self.refused(Sim('hedged send'), '^first conflicting send: the send reached 2 readers')

    def test_unclassified_double_spend_fails(self):
        self.refused(Sim('no classifier'),
                     '^first conflicting send: the gateway did not count a double spend$')

    def test_node_without_a_cached_variant_fails(self):
        self.refused(Sim('no node cache'),
                     '^direct second spend at the spending tip: code -25, expected -1$')

    def test_drifted_fresh_code_fails_on_the_gateway_leg(self):
        self.refused(Sim('fresh code drift'), '^first conflicting send: code -26, expected -25$')

    def test_drifted_cached_code_fails_on_the_direct_leg(self):
        self.refused(Sim('cached code drift'),
                     '^direct second spend at the spending tip: code -2, expected -1$')

    def test_cached_text_that_differs_between_legs_fails(self):
        self.refused(Sim('cached text varies'),
                     '^second conflicting send: the gateway message bytes differ')

    def test_fresh_text_drift_after_a_block_fails_without_another_block(self):
        sim = Sim('fresh text drift')
        self.refused(sim, '^empty block 1 after the spend: the gateway message bytes differ')
        self.assertEqual(sim.height, TIP + 3)

    def test_cached_text_drift_fails_without_a_second_block(self):
        sim = Sim('cached text drift', refills=1)
        self.refused(sim, '^empty block 1 after the spend: the gateway sent code -25, the node -1')
        self.assertEqual(sim.height, TIP + 3)
        self.assertEqual(sim.tip_waits, [TIP + 1, TIP + 2])

    def test_node_accepting_the_conflict_fails_without_naming_it(self):
        message = self.refused(Sim('node accepts'),
                               '^first conflicting send: the node accepted the conflicting spend$')
        self.assertNotIn(SECOND.hex(), message)

    def test_pending_transaction_at_the_start_fails_before_signing(self):
        sim = Sim()
        sim.pending['00'] = b'foreign'
        self.refused(sim, 'mempool is not empty')
        self.assertEqual(sim.tip_waits, [])

    def test_failing_signer_reports_only_its_status(self):
        signer = self.signer("import sys\nprint('secret', file=sys.stderr)\nsys.exit(3)")
        self.refused(Sim(), r'^the conflicting-spend signer exited with status 3$', signer)

    def test_signer_printing_identical_spends_fails(self):
        body = f"print('{{\"first\": \"{FIRST.hex()}\", \"second\": \"{FIRST.hex()}\"}}')"
        self.refused(Sim(), 'did not print two distinct transactions', self.signer(body))

    def test_signer_printing_no_pair_fails(self):
        self.refused(Sim(), 'printed no transaction pair', self.signer("print('not json')"))


if __name__ == '__main__':
    unittest.main()
