#!/usr/bin/env python3
"""Synthetic checks for privacy.py: no Docker, gateway, relay, node, or Zinder runs.

`Sim` is one fake fleet and route whose readers log in the release's ANSI text
format, including the readiness tip and hash at `info`. Earlier phases left every
probe outcome in both readers' lifetime counters. The gateway alternates readers
unless `picks` routes each call. It behaves as a compliant listener unless a test
turns on one fault, which must fail the check. Its metrics carry the pinned build
commit and identifier-shaped bucket bounds that the check must accept.
"""
from collections import Counter
import hashlib
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import privacy  # noqa: E402
from blocks import OK, decode, encode  # noqa: E402
from probe import CheckFailed, require  # noqa: E402
from fleet import MINER_ADDRESS, READERS, ZINDER_COMMIT  # noqa: E402

TIP = 1_100
GATEWAY = '10.0.0.11'
OPS = ('http://10.0.0.1:9108', 'http://10.0.0.2:9108')
TIP_HASH = 'ab' * 32
STAMP = '\x1b[2m2026-12-13T10:00:00.537123Z\x1b[0m'
UUID = '1b4e28ba-2fa1-11d2-883f-0016d3cca427'
OPAQUE = 'a1b2c3d4e5f60718'


def line(level, message, **fields):
    rendered = ' '.join(f'\x1b[3m{k}\x1b[0m\x1b[2m=\x1b[0m{v}' for k, v in fields.items())
    return f'{STAMP} \x1b[32m{level:>5}\x1b[0m \x1b[2mzinder::compat\x1b[0m\x1b[2m:\x1b[0m {message} {rendered}'


def startup(listen):
    return [line('INFO', 'compatibility listener started', event='"compat_started"', visible_height=TIP,
                 listen_addr=f'{listen}:9067', storage_engine='"postgres"'),
            line('INFO', 'light-wallet generation published', event='"light_wallet_serving_published"',
                 height=TIP, block_hash=TIP_HASH, duration_seconds='0.000537')]


def exposition(counts, extra):
    rows = ['# TYPE zinder_wallet_rpc_requests_total counter']
    rows += [f'zinder_wallet_rpc_requests_total{{surface="lightwalletd",method="{m}",grpc_code="{c}",'
             f'error_class="none"}} {n}' for (m, c), n in sorted(counts.items())]
    rows += ['# TYPE zinder_build_info gauge',
             f'zinder_build_info{{service="query",version="0.40.1",git_commit="{ZINDER_COMMIT}",'
             'network="zcash-regtest"} 1',
             '# TYPE zinder_lightwalletd_visible_height gauge', f'zinder_lightwalletd_visible_height {TIP}',
             '# TYPE zinder_node_request_duration_seconds histogram',
             'zinder_node_request_duration_seconds_bucket{method="getblock",le="0.000001"} 0',
             'zinder_node_request_duration_seconds_bucket{method="getblock",le="0.000003"} 0',
             'zinder_node_request_duration_seconds_bucket{method="getblock",le="+Inf"} 1',
             'zinder_node_request_duration_seconds_count{method="getblock"} 1',
             'zinder_node_request_duration_seconds_sum{method="getblock"} 0.002',
             '# TYPE zinder_store_settled_segment_pread_duration_seconds histogram',
             'zinder_store_settled_segment_pread_duration_seconds_bucket{le="0.000005"} 0',
             'zinder_store_settled_segment_pread_duration_seconds_bucket{le="+Inf"} 1',
             'zinder_store_settled_segment_pread_duration_seconds_count 1',
             'zinder_store_settled_segment_pread_duration_seconds_sum 0.0001',
             '# TYPE zinder_wallet_rpc_block_range_blocks histogram',
             'zinder_wallet_rpc_block_range_blocks_bucket{surface="lightwalletd",le="1000"} 1',
             'zinder_wallet_rpc_block_range_blocks_bucket{surface="lightwalletd",le="100000"} 1',
             'zinder_wallet_rpc_block_range_blocks_bucket{surface="lightwalletd",le="+Inf"} 1',
             'zinder_wallet_rpc_block_range_blocks_count{surface="lightwalletd"} 1',
             'zinder_wallet_rpc_block_range_blocks_sum{surface="lightwalletd"} 1000', *extra]
    return '\n'.join(rows) + '\n'


class Sim:
    """One fake fleet and route; `faults` names the misbehavior under test."""

    readers, ops, tip, gateway_ip = ('10.0.0.1:9067', '10.0.0.2:9067'), OPS, TIP, GATEWAY

    def __init__(self, *faults, picks=None, labels=()):
        self.faults = set(faults)
        self.picks = picks or (lambda turn, method: turn % 2)
        self.logs = {name: startup(f'10.0.0.{n}') for n, name in enumerate(READERS, 1)}
        if self.faults & {'startup uuid', 'rotated uuid'}:
            for lines in self.logs.values():
                lines.append(line('INFO', 'reader ready', stage=UUID))
        prior = Counter({privacy._label(pair): 1 for pair in privacy.PAIRS})
        self.counts = [Counter({tuple(k.split()): n for k, n in prior.items()}) for _ in READERS]
        self.labels = [list(labels), list(labels)]
        self.env = ['PATH=/usr/bin', 'ZINDER_LIGHTWALLETD__LISTEN_ADDR=10.0.0.1:9067']
        if 'debug filter' in self.faults:
            self.env.append('RUST_LOG=debug')
        if 'explicit info' in self.faults:
            self.env.append('RUST_LOG=info')
        if 'sampling' in self.faults:
            self.env.append('ZINDER_OBSERVABILITY__WALLET_RPC_LOG_SAMPLING_RATE=1')
        self.turn = 0
        self.spellings = [GATEWAY]
        self.txids = []
        self.sent = []

    def compose(self, *args):
        require(args[:3] == ('logs', '--no-log-prefix', '--no-color') and len(args) == 4, 'unexpected compose')
        return '' if 'no logs' in self.faults else ''.join(f'{x}\n' for x in self.logs[args[3]])

    def _containers(self):
        return {name: {'Config': {'Env': list(self.env)}} for name in READERS}

    def metrics(self, url):
        reader = OPS.index(url.removesuffix('/metrics'))
        return '' if 'no metrics' in self.faults else exposition(self.counts[reader], self.labels[reader])

    def call(self, method, body=b'', *, expected=OK):
        if method in ('GetBlock', 'GetTreeState'):
            height = decode('BlockID', body).height
            self.spellings.append(str(height))
            status = OK if height <= TIP else privacy.OUT_OF_RANGE
            if 'wrong reply' in self.faults:
                height -= 1
            reply = encode('CompactBlock' if method == 'GetBlock' else 'TreeState', height=height)
        elif method == 'GetTaddressBalance':
            leaked = decode('AddressList', body).addresses[0]
            self.spellings.append(leaked)
            status, reply = OK, encode('Balance', valueZat=0)
        else:
            txid = decode('TxFilter', body).hash
            self.txids.append(txid)
            self.spellings += [s for b in (txid, txid[::-1]) for s in (b.hex(), repr(list(b)))]
            status, reply, leaked = privacy.NOT_FOUND, b'', txid[::-1].hex()
        require(status == expected, f'{method} ended with {status}, expected {expected}')
        reader = self._pick(method)
        self.sent.append((method, privacy.CODE_LABELS[status]))
        if not self._cached(status):
            self.counts[reader][method, privacy.CODE_LABELS[status]] += 2 if self._surplus() else 1
        self._leak(READERS[reader], method, status, body)
        self.turn += 1
        return [reply] if status == OK else []

    def _pick(self, method):
        if 'one reader' in self.faults or ('pinned' in self.faults and method == 'GetTransaction'):
            return 0
        return self.picks(self.turn, method)

    def _cached(self, status):
        """A first round of five calls precedes any later round."""
        return ('cache hit' in self.faults or ('no refusal' in self.faults and status != OK) or
                ('surplus' in self.faults and self.turn >= 5))

    def _surplus(self):
        return 'surplus' in self.faults and self.turn < 5

    def _leak(self, name, method, status, body):
        logs, faults = self.logs[name], self.faults
        if 'rotated uuid' in faults:
            for lines in self.logs.values():
                lines[:] = [x for x in lines if UUID not in x]
        if 'vanishing' in faults:
            self.labels = [[], []]
        logs.append(line('INFO', 'light-wallet generation unchanged', height=TIP))
        if self.turn >= 5 and 'earlier leak' in faults:
            logs.append(line('WARN', 'slow read', height=self.spellings[1]))
        if self.turn >= 5 and 'later leak' in faults and method == 'GetTaddressBalance':
            logs.append(line('INFO', 'balance read', address=decode('AddressList', body).addresses[0]))
        if method == 'GetBlock' and status == OK:
            height = decode('BlockID', body).height
            if 'height log' in faults:
                logs.append(line('INFO', 'block served', height=height))
            if 'height label' in faults:
                self.labels[READERS.index(name)].append(
                    f'zinder_lightwalletd_tip_wait_total{{method="get_block",blocks_ahead="{height}"}} 1')
            if 'address log' in faults:
                logs.append(line('WARN', f'forwarded read refused from {GATEWAY}:53412'))
            if 'forwarded address' in faults:
                logs.append(line('INFO', 'request from 192.0.2.77'))
            if 'forwarded label' in faults:
                self.labels[READERS.index(name)].append('zinder_lightwalletd_calls{source="192.0.2.77"} 1')
            if 'gateway id' in faults:
                logs.append(line('INFO', 'grpc-request-id=7'))
            if 'request id' in faults:
                logs.append(line('INFO', 'wallet RPC completed', event='"wallet_rpc_completed"', request_id=7))
            if 'uuid' in faults:
                logs.append(line('ERROR', 'call failed 1b4e28ba-2fa1-11d2-883f-0016d3cca427'))
            if 'debug lines' in faults:
                logs.append(line('DEBUG', 'reading block', height=height))
            if 'peer label' in faults:
                self.labels[READERS.index(name)].append('zinder_lightwalletd_calls{peer="gateway"} 1')
            if 'ident label' in faults:
                self.labels[READERS.index(name)].append('zinder_lightwalletd_calls{call="a1b2c3d4e5f60718"} 1')
        if method == 'GetTaddressBalance' and 'transparent log' in faults:
            logs.append(line('WARN', 'balance read slow', address=decode('AddressList', body).addresses[0]))
        if method == 'GetTransaction' and 'txid log' in faults:
            logs.append(line('INFO', 'transaction missing', txid=decode('TxFilter', body).hash[::-1].hex()))
        if method == 'GetTransaction' and 'txid array log' in faults:
            wire = list(decode('TxFilter', body).hash)
            logs.append(line('INFO', f'request=TxFilter {{ block: None, index: 0, hash: {wire} }}'))
        if method == 'GetTransaction' and 'txid array label' in faults:
            self.labels[READERS.index(name)].append(
                f'zinder_lightwalletd_calls{{detail="{list(decode("TxFilter", body).hash[::-1])}"}} 1')
        if self.turn >= 5 and 'earlier txid' in faults:
            logs.append(line('WARN', 'slow lookup', hash=list(self.txids[0])))


def failure(sim):
    """Runs a check that must fail and returns its message, which must not echo a parameter or label."""
    try:
        run(sim)
    except CheckFailed as caught:
        message = str(caught)
    else:
        raise AssertionError('the check passed')
    leaked = [s for s in sim.spellings if privacy.mention(s).search(message)]
    leaked += [s for s in (UUID[:8], OPAQUE, ZINDER_COMMIT[:8]) if privacy.contains(s).search(message)]
    require(not leaked, 'the failure names a recorded value')
    return message


def run(sim):
    with patch('transport.fetch', side_effect=sim.metrics), patch.object(privacy, 'SETTLE_SECONDS', 0):
        return privacy.check_listener_privacy(sim, sim)


def base58check(text):
    number = 0
    for char in text:
        number = number * 58 + privacy.BASE58.index(char)
    raw = number.to_bytes(26, 'big')
    require(hashlib.sha256(hashlib.sha256(raw[:-4]).digest()).digest()[:4] == raw[-4:], 'bad checksum')
    return raw[:-4]


class CompliantTests(unittest.TestCase):
    def test_compliant_listener_passes_with_redacted_receipt(self):
        sim = Sim()
        receipt = run(sim)
        self.assertEqual(receipt['findings'], 0)
        self.assertEqual(receipt['log_filter']['default'], 'info')
        pairs = [privacy._label(p) for p in privacy.PAIRS]
        self.assertEqual(receipt['rounds'], 2)
        self.assertEqual(receipt['sent'], dict.fromkeys(pairs, 2))
        self.assertEqual(receipt['recorded'], dict.fromkeys(pairs, 2))
        self.assertEqual(receipt['parameter_spellings_checked'], 16)
        for name in READERS:
            reader = receipt['readers'][name]
            self.assertGreater(reader['levels']['INFO'], 0)
            self.assertEqual(reader['levels']['DEBUG'], 0)
            self.assertIn('compat_started', reader['info_events'])
            self.assertEqual(reader['fresh_calls'], dict.fromkeys(pairs, 1))
            self.assertEqual(reader['completed_calls'], 10)
        text = json.dumps(receipt)
        for spelling in sim.spellings:
            self.assertIsNone(privacy.mention(spelling).search(text), 'the receipt names a parameter')

    def test_rounds_repeat_only_missing_pairs_with_fresh_parameters(self):
        route = [0] * 5 + [1, 1, 1, 0, 0] + [1, 1]
        sim = Sim(picks=lambda turn, method: route[turn])
        receipt = run(sim)
        self.assertEqual(receipt['rounds'], 3)
        self.assertEqual(sim.sent[10:], [('GetBlock', 'out_of_range'), ('GetTransaction', 'not_found')])
        self.assertEqual(receipt['sent'], {'GetBlock ok': 2, 'GetTreeState ok': 2, 'GetTaddressBalance ok': 2,
                                           'GetBlock out_of_range': 3, 'GetTransaction not_found': 3})
        self.assertEqual(receipt['readers'][READERS[0]]['fresh_calls']['GetBlock out_of_range'], 2)
        self.assertEqual(receipt['readers'][READERS[1]]['fresh_calls']['GetBlock out_of_range'], 1)
        parameters = sim.spellings[1:]
        self.assertEqual(len(parameters), len(set(parameters)))

    def test_parameters_avoid_the_tip_and_existing_records(self):
        sim = Sim()
        run(sim)
        heights = [int(s) for s in sim.spellings[1:] if s.isdigit()]
        self.assertEqual(len(heights), 6)
        self.assertEqual(len(set(heights)), 6)
        self.assertNotIn(TIP, heights)
        self.assertNotIn(TIP // 2, heights)
        self.assertTrue(all(h != TIP and len(str(h)) >= 3 for h in heights))

    def test_fresh_skips_spellings_already_recorded(self):
        draws = iter([537, 550, 612])
        chosen = privacy._fresh('height=537 elapsed', lambda: next(draws), avoid={'550'})
        self.assertEqual(chosen, 612)

    def test_fresh_rejects_a_txid_with_any_recorded_or_used_spelling(self):
        draws = iter([b'\x01\xc4\x00', b'\x02\x00\x00', b'\x03\x00\x00'])
        chosen = privacy._fresh('key=tx_000002 seen', lambda: next(draws), privacy.txid_spellings,
                                {'[0, 196, 1]'}, privacy.contains)
        self.assertEqual(chosen, b'\x03\x00\x00')

    def test_txid_spellings_match_whole_hashes_inside_text(self):
        spellings = privacy.txid_spellings(b'\x01\xc4\x00')
        self.assertEqual(spellings, ('01c400', '[1, 196, 0]', '00c401', '[0, 196, 1]'))
        carries = lambda text: any(privacy.contains(t).search(text) for t in spellings)
        for text in ('hash=0x01C400,', 'TxFilter { hash: [1, 196, 0] }', 'tx_00c401_missing', 'id:[0, 196, 1]'):
            self.assertTrue(carries(text), text)
        for text in ('01c4', '[1, 196]', '[196, 0]', '1, 196, 0', '[1, 196, 0, 7]'):
            self.assertFalse(carries(text), text)

    def test_mention_matches_whole_tokens_only(self):
        address = privacy.mention('10.0.0.1')
        self.assertTrue(address.search('peer 10.0.0.1:9067'))
        self.assertTrue(address.search('trusted 10.0.0.1/32'))
        self.assertFalse(address.search('listen_addr=10.0.0.11:9067'))
        self.assertFalse(address.search('110.0.0.1'))
        height = privacy.mention('537')
        self.assertTrue(height.search('height=537'))
        self.assertTrue(height.search('at block 537.'))
        self.assertFalse(height.search('duration_seconds=0.000537'))
        self.assertFalse(height.search('5370 537.5 x537'))

    def test_generated_address_is_regtest_p2pkh(self):
        payload = bytes(range(20))
        self.assertEqual(base58check(privacy.taddress(payload)), privacy.REGTEST_P2PKH + payload)
        self.assertEqual(base58check(MINER_ADDRESS)[:2], privacy.REGTEST_P2PKH)


class FaultTests(unittest.TestCase):
    def assertFails(self, fault, reason):
        message = failure(Sim(fault))
        self.assertIn(reason, message)
        return message

    def test_leaks_in_logs_and_labels_fail_without_echoing_them(self):
        cases = {'height log': 'INFO log line names a requested height',
                 'address log': 'WARN log line names the gateway address',
                 'forwarded address': 'INFO log line names the synthetic client address',
                 'forwarded label': 'zinder_lightwalletd_calls label names the synthetic client address',
                 'gateway id': 'INFO log line carries a per-call identifier',
                 'request id': 'INFO log line carries a per-call identifier',
                 'uuid': 'ERROR log line carries a per-call identifier',
                 'transparent log': 'WARN log line names a requested transparent address',
                 'txid log': 'INFO log line names a requested transaction ID',
                 'txid array log': 'INFO log line names a requested transaction ID',
                 'txid array label': 'zinder_lightwalletd_calls label names a requested transaction ID',
                 'height label': 'zinder_lightwalletd_tip_wait_total label names a requested height',
                 'peer label': 'has a per-call identifier label',
                 'ident label': 'label value looks like a per-call identifier'}
        for fault, reason in cases.items():
            with self.subTest(fault=fault):
                message = self.assertFails(fault, reason)
                self.assertNotIn(GATEWAY, message)
                self.assertNotIn('192.0.2.77', message)
                self.assertNotIn('1b4e28ba', message)

    def test_log_level_must_stay_at_the_default(self):
        self.assertFails('debug filter', 'overrides the default log filter')
        self.assertFails('explicit info', 'overrides the default log filter')
        self.assertFails('sampling', 'overrides the default observability settings')
        self.assertFails('debug lines', 'logged below info')

    def test_missing_observations_fail(self):
        self.assertFails('no logs', 'logged nothing at info')
        self.assertFails('no metrics', 'readers did not record')
        self.assertFails('cache hit', 'readers did not record')
        self.assertFails('no refusal', "readers did not record ['GetBlock out_of_range', "
                                       "'GetTransaction not_found']")

    def test_reader_without_fresh_calls_fails_despite_positive_baselines(self):
        message = self.assertFails('one reader', 'after 24 rounds')
        for pair in privacy.PAIRS:
            self.assertIn(f'reader2 {privacy._label(pair)}', message)
        self.assertNotIn('reader1', message)

    def test_one_pair_missing_at_a_reader_fails_after_the_bound(self):
        sim = Sim('pinned')
        with self.assertRaises(CheckFailed) as caught:
            run(sim)
        self.assertEqual(str(caught.exception),
                         "readers recorded no fresh calls for ['reader2 GetTransaction not_found'] after 24 rounds")
        self.assertEqual(len(sim.sent), 5 + 5 + 22)
        self.assertEqual(Counter(sim.sent)['GetTransaction', 'not_found'], 24)

    def test_earlier_surplus_does_not_mask_a_later_cache_hit(self):
        self.assertFails('surplus', "readers did not record ['GetBlock ok', 'GetBlock out_of_range', "
                                    "'GetTaddressBalance ok', 'GetTransaction not_found', 'GetTreeState ok']")

    def test_leak_of_an_earlier_or_later_round_parameter_fails(self):
        self.assertFails('earlier leak', 'WARN log line names a requested height')
        self.assertFails('later leak', 'INFO log line names a requested transparent address')
        self.assertFails('earlier txid', 'WARN log line names a requested transaction ID')

    def test_wrong_reply_fails(self):
        self.assertFails('wrong reply', 'answered another height')


class SnapshotTests(unittest.TestCase):
    """Identifiers fail in either snapshot, whether they persist, disappear, or move."""

    def test_identifiers_fail_whether_they_persist_or_disappear(self):
        persisting = failure(Sim('startup uuid'))
        self.assertIn('reader1 initial: INFO log line carries a per-call identifier', persisting)
        self.assertIn('reader1 final: INFO log line carries a per-call identifier', persisting)
        rotated = failure(Sim('rotated uuid'))
        self.assertIn('reader2 initial: INFO log line carries a per-call identifier', rotated)
        self.assertNotIn('final: INFO log line', rotated)
        label = f'zinder_lightwalletd_calls{{call="{OPAQUE}"}} 1'
        kept = failure(Sim(labels=[label]))
        self.assertIn('reader1 final: a zinder_lightwalletd_calls label value looks like a per-call identifier', kept)
        vanished = failure(Sim('vanishing', labels=[label]))
        self.assertIn('reader1 initial: a zinder_lightwalletd_calls label value looks like a per-call identifier',
                      vanished)
        self.assertNotIn('final:', vanished)

    def test_build_hash_and_bucket_bounds_pass_only_on_their_own_metric_and_key(self):
        near_misses = {
            'commit on another metric': f'zinder_lightwalletd_calls{{git_commit="{ZINDER_COMMIT}"}} 1',
            'commit under another key': f'zinder_build_info{{version="0.40.1",source="{ZINDER_COMMIT}"}} 1',
            'commit on a near metric name': f'zinder_build_info_extra{{git_commit="{ZINDER_COMMIT}"}} 1',
            'upper-case commit': f'zinder_build_info{{git_commit="{ZINDER_COMMIT.upper()}"}} 1',
            'altered commit': f'zinder_build_info{{git_commit="{ZINDER_COMMIT[:-1]}7"}} 1',
            'commit in a longer value': f'zinder_lightwalletd_calls{{build="v0.40.1-{ZINDER_COMMIT}"}} 1',
            'uuid under a plain key': f'zinder_lightwalletd_calls{{stage="{UUID}"}} 1',
            'uuid without digits': 'zinder_lightwalletd_calls{stage="aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"} 1',
            'pread bound on another histogram': 'zinder_node_request_duration_seconds_bucket{le="0.000005"} 1',
            'duration bound on the blocks histogram': 'zinder_wallet_rpc_block_range_blocks_bucket{le="0.000001"} 1',
            'blocks bound on a duration histogram': 'zinder_node_request_duration_seconds_bucket{le="100000"} 1',
            'invented duration metric': 'unknown_duration_seconds_bucket{le="0.000001"} 1',
            'bound outside a bucket sample': 'zinder_wallet_rpc_block_range_blocks_count{le="100000"} 1',
            'bound under another key': 'zinder_wallet_rpc_block_range_blocks_bucket{bound="100000"} 1',
            'respelled bound': 'zinder_node_request_duration_seconds_bucket{le="0.0000010"} 1'}
        for case, extra in near_misses.items():
            with self.subTest(case=case):
                metric = extra.split('{')[0]
                message = failure(Sim(labels=[extra]))
                self.assertIn(f'initial: a {metric} label value looks like a per-call identifier', message)
                self.assertIn(f'final: a {metric} label value looks like a per-call identifier', message)

    def test_clean_metadata_carries_identifier_shaped_values_that_pass(self):
        text = exposition(Counter(), [])
        shaped = [v for v in ('0.000001', '0.000003', '0.000005', '100000', ZINDER_COMMIT) if f'"{v}"' in text]
        self.assertEqual(len(shaped), 5)
        self.assertTrue(all(privacy.IDENT.search(v) for v in shaped))
        self.assertEqual(run(Sim())['findings'], 0)


if __name__ == '__main__':
    unittest.main()
