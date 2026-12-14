#!/usr/bin/env python3
"""Synthetic checks for privacy.py: no Docker, gateway, relay, node, or Zinder runs.

`Sim` is one fake fleet and route whose readers log in the release's ANSI text
format, including the readiness tip and hash at `info`. It behaves as a
compliant listener unless a test turns on one fault, which must fail the check.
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
from fleet import MINER_ADDRESS, READERS  # noqa: E402

TIP = 1_100
GATEWAY = '10.0.0.11'
OPS = ('http://10.0.0.1:9108', 'http://10.0.0.2:9108')
TIP_HASH = 'ab' * 32
STAMP = '\x1b[2m2026-12-13T10:00:00.537123Z\x1b[0m'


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
             'zinder_build_info{version="0.40.1",git_commit="dd5747e0bfe677c2a8966a5b3d7f47cd534847a6"} 1',
             '# TYPE zinder_compat_visible_height gauge', f'zinder_compat_visible_height {TIP}',
             '# TYPE zinder_wallet_rpc_block_range_blocks histogram',
             'zinder_wallet_rpc_block_range_blocks_bucket{surface="lightwalletd",le="1000.0"} 1',
             'zinder_wallet_rpc_block_range_blocks_bucket{surface="lightwalletd",le="+Inf"} 1',
             'zinder_wallet_rpc_block_range_blocks_count{surface="lightwalletd"} 1',
             'zinder_wallet_rpc_block_range_blocks_sum{surface="lightwalletd"} 1000', *extra]
    return '\n'.join(rows) + '\n'


class Sim:
    """One fake fleet and route; `faults` names the misbehavior under test."""

    readers, ops, tip, gateway_ip = ('10.0.0.1:9067', '10.0.0.2:9067'), OPS, TIP, GATEWAY

    def __init__(self, *faults):
        self.faults = set(faults)
        self.logs = {name: startup(f'10.0.0.{n}') for n, name in enumerate(READERS, 1)}
        # The hedge check left one GetTreeState at each reader.
        self.counts = [Counter({('GetTreeState', 'ok'): 1}), Counter()]
        if 'one reader' not in self.faults:
            self.counts[1]['GetTreeState', 'ok'] = 1
        self.labels = [[], []]
        self.env = ['PATH=/usr/bin', 'ZINDER_COMPAT__LISTEN_ADDR=10.0.0.1:9067']
        if 'debug filter' in self.faults:
            self.env.append('RUST_LOG=debug')
        if 'explicit info' in self.faults:
            self.env.append('RUST_LOG=info')
        if 'sampling' in self.faults:
            self.env.append('ZINDER_OBSERVABILITY__WALLET_RPC_LOG_SAMPLING_RATE=1')
        self.turn = 0
        self.spellings = [GATEWAY]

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
            self.spellings += [txid.hex(), txid[::-1].hex()]
            status, reply, leaked = privacy.NOT_FOUND, b'', txid[::-1].hex()
        require(status == expected, f'{method} ended with {status}, expected {expected}')
        reader = 0 if 'one reader' in self.faults else self.turn % 2
        self.turn += 1
        if 'cache hit' not in self.faults and not ('no refusal' in self.faults and status != OK):
            self.counts[reader][method, privacy.CODE_LABELS[status]] += 1
        self._leak(READERS[reader], method, status, body)
        return [reply] if status == OK else []

    def _leak(self, name, method, status, body):
        logs, faults = self.logs[name], self.faults
        logs.append(line('INFO', 'light-wallet generation unchanged', height=TIP))
        if method == 'GetBlock' and status == OK:
            height = decode('BlockID', body).height
            if 'height log' in faults:
                logs.append(line('INFO', 'block served', height=height))
            if 'height label' in faults:
                self.labels[READERS.index(name)].append(
                    f'zinder_compat_tip_wait_total{{method="get_block",blocks_ahead="{height}"}} 1')
            if 'address log' in faults:
                logs.append(line('WARN', f'forwarded read refused from {GATEWAY}:53412'))
            if 'forwarded address' in faults:
                logs.append(line('INFO', 'request from 192.0.2.77'))
            if 'forwarded label' in faults:
                self.labels[READERS.index(name)].append('zinder_compat_calls{source="192.0.2.77"} 1')
            if 'gateway id' in faults:
                logs.append(line('INFO', 'grpc-request-id=7'))
            if 'request id' in faults:
                logs.append(line('INFO', 'wallet RPC completed', event='"wallet_rpc_completed"', request_id=7))
            if 'uuid' in faults:
                logs.append(line('ERROR', 'call failed 1b4e28ba-2fa1-11d2-883f-0016d3cca427'))
            if 'debug lines' in faults:
                logs.append(line('DEBUG', 'reading block', height=height))
            if 'peer label' in faults:
                self.labels[READERS.index(name)].append('zinder_compat_calls{peer="gateway"} 1')
            if 'ident label' in faults:
                self.labels[READERS.index(name)].append('zinder_compat_calls{call="a1b2c3d4e5f60718"} 1')
        if method == 'GetTaddressBalance' and 'transparent log' in faults:
            logs.append(line('WARN', 'balance read slow', address=decode('AddressList', body).addresses[0]))
        if method == 'GetTransaction' and 'txid log' in faults:
            logs.append(line('INFO', 'transaction missing', txid=decode('TxFilter', body).hash[::-1].hex()))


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
        self.assertEqual(receipt['recorded'], {'GetBlock ok': 1, 'GetBlock out_of_range': 1,
                                               'GetTaddressBalance ok': 1, 'GetTransaction not_found': 1,
                                               'GetTreeState ok': 1})
        for name in READERS:
            reader = receipt['readers'][name]
            self.assertGreater(reader['levels']['INFO'], 0)
            self.assertEqual(reader['levels']['DEBUG'], 0)
            self.assertIn('compat_started', reader['info_events'])
            self.assertGreater(reader['completed_calls'], 0)
        text = json.dumps(receipt)
        for spelling in sim.spellings:
            self.assertIsNone(privacy.mention(spelling).search(text), 'the receipt names a parameter')

    def test_parameters_avoid_the_tip_and_existing_records(self):
        sim = Sim()
        run(sim)
        heights = [int(s) for s in sim.spellings[1:] if s.isdigit()]
        self.assertEqual(len(heights), 3)
        self.assertNotIn(TIP, heights)
        self.assertNotIn(TIP // 2, heights)
        self.assertTrue(all(h != TIP and len(str(h)) >= 3 for h in heights))

    def test_fresh_skips_spellings_already_recorded(self):
        draws = iter([537, 550, 612])
        chosen = privacy._fresh('height=537 elapsed', lambda: next(draws), avoid={550})
        self.assertEqual(chosen, 612)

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
        with self.assertRaises(CheckFailed) as caught:
            run(Sim(fault))
        self.assertIn(reason, str(caught.exception))
        return str(caught.exception)

    def test_leaks_in_logs_and_labels_fail_without_echoing_them(self):
        cases = {'height log': 'INFO log line names a requested height',
                 'address log': 'WARN log line names the gateway address',
                 'forwarded address': 'INFO log line names the synthetic client address',
                 'forwarded label': 'zinder_compat_calls label names the synthetic client address',
                 'gateway id': 'INFO log line carries a per-call identifier',
                 'request id': 'INFO log line carries a per-call identifier',
                 'uuid': 'ERROR log line carries a per-call identifier',
                 'transparent log': 'WARN log line names a requested transparent address',
                 'txid log': 'INFO log line names a requested transaction ID',
                 'height label': 'zinder_compat_tip_wait_total label names a requested height',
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
        self.assertFails('one reader', 'reader2 recorded no compatibility calls')

    def test_wrong_reply_fails(self):
        self.assertFails('wrong reply', 'answered another height')


if __name__ == '__main__':
    unittest.main()
