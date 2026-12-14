#!/usr/bin/env python3
"""Synthetic checks for conflict.py: no node, signer, gateway, relay, or Zinder runs.

`Sim` keeps one fake node that rejects a spend of a spent note fresh, then from
its cache until the next block, and one fake route that relays each send to
it. The route behaves as a correct gateway unless a test turns on one fault,
such as a replayed answer, rewritten text, or a hedged send. Each fault must
fail. A stand-in `sign_conflicting_spends` script runs as a real subprocess.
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

    def __init__(self, *faults):
        self.faults = set(faults)
        self.height = TIP
        self.pending, self.blocks, self.mined = {}, {}, set()
        self.note_spent = False
        self.rejected = set()
        self.metrics = {}
        self.answers = {}
        self.tip_waits = []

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
                return dict(code=CACHED[0], message=CACHED[1]), None
            self.rejected.add(raw)
            return dict(code=FRESH[0], message=FRESH[1]), None
        self.pending[txid] = raw
        return None, txid

    def mine(self):
        self.height += 1
        self.blocks[self.height] = dict(tx=list(self.pending))
        self.mined.update(self.pending.values())
        self.note_spent |= FIRST in self.pending.values()
        self.pending.clear()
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

    def call(self, method, body=b'', *, timeout='-', expected=0, on_message=None):
        assert method == 'SendTransaction' and expected == 0
        if 'replayed answer' in self.faults and body in self.answers:
            return self.answers[body]
        self.count('SendTransaction')
        self.count('reader', 2 if 'hedged send' in self.faults else 1)
        error, txid = self.submit(decode('RawTransaction', body).data)
        code, message = (error['code'], error['message']) if error else (0, txid)
        if 'rewritten text' in self.faults:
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

    def test_correct_route_relays_both_node_variants_and_leaves_a_clean_node(self):
        sim = Sim()
        report = self.run_check(sim)
        self.assertEqual((report['start_height'], report['final_height']), (TIP, TIP + 3))
        self.assertEqual(sim.tip_waits, [TIP + 1, TIP + 2, TIP + 3])
        sizes = {variant: len(text.encode()) for variant, (_, text) in
                 dict(fresh=FRESH, cached=CACHED).items()}
        self.assertEqual(report['node'], {name: dict(code=code, message_bytes=sizes[name])
                                          for name, (code, _) in
                                          dict(fresh=FRESH, cached=CACHED).items()})
        self.assertEqual(report['gateway']['cached']['code'], CACHED[0])
        self.assertEqual(report['gateway']['fresh']['message_bytes'], sizes['fresh'])
        self.assertEqual(report['gateway']['fresh']['counters']['double_spend'], 1)
        self.assertEqual(report['gateway']['resent_first']['code'], -27)
        self.assertEqual(sim.pending, {})

    def test_result_carries_no_transactions_ids_or_message_text(self):
        text = json.dumps(self.run_check(Sim()))
        for secret in (FUNDING, FIRST, SECOND, CMX):
            self.assertNotIn(secret.hex(), text)
        for secret in ('duplicate', 'already', 'ab' * 32):
            self.assertNotIn(secret, text)

    def test_replayed_gateway_answer_fails(self):
        self.refused(Sim('replayed answer'), 'one block later: the send reached 0 readers')

    def test_rewritten_message_bytes_fail(self):
        self.refused(Sim('rewritten text'), 'spending tip: the gateway message bytes differ')

    def test_hedged_send_fails(self):
        self.refused(Sim('hedged send'), 'spending tip: the send reached 2 readers')

    def test_unclassified_double_spend_fails(self):
        self.refused(Sim('no classifier'), 'did not count a double spend')

    def test_node_without_a_cached_variant_fails(self):
        self.refused(Sim('no node cache'), 'twice with the same code and text')

    def test_node_accepting_the_conflict_fails_without_naming_it(self):
        message = self.refused(Sim('node accepts'), '^the node accepted the conflicting spend$')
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
