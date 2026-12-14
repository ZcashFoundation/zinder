#!/usr/bin/env python3
"""Synthetic checks for deadlines.py: no Docker, gateway, relay, node, or Zinder runs.

`Sim` is one fake fleet and route. Its readers block a `GetTreeState` until
they are unpaused and count every request, direct ones included. It behaves as
a correct gateway unless a test turns on one fault, which must fail the check.
"""
import sys
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import deadlines  # noqa: E402
from blocks import decode, encode  # noqa: E402
from probe import CheckFailed  # noqa: E402

TIP = 1_100
READERS = ('10.0.0.1:9067', '10.0.0.2:9067')
OPS = ('http://10.0.0.1:9108', 'http://10.0.0.2:9108')


def block_hash(height, fork=0):
    return f'{height + fork:064x}'


def tree_state(height, fork=0):
    return encode('TreeState', network='regtest', height=height, hash=block_hash(height),
                  time=height + fork)


class Sim:
    """One fake fleet and route; `faults` names the misbehavior under test."""

    readers, ops, tip = READERS, OPS, TIP

    def __init__(self, *faults, client_end_ns=None):
        self.faults = set(faults)
        self.client_end_ns = client_end_ns
        self.calls, self.compose_calls = [], []
        self.gateway = dict(started=0, upstream=0, miss=0, hit=0, retries=0)
        self.requests = [0, 0]
        self.released = threading.Event()
        self.released.set()
        self.tip_reads = 0

    def rpc(self, method, params):
        if method == 'getblockcount':
            return TIP
        if method == 'getbestblockhash':
            self.tip_reads += 1
            return block_hash(TIP, int('tip moves' in self.faults and self.tip_reads > 1))
        if method == 'getblockhash':
            return block_hash(params[0])
        raise AssertionError(method)

    def compose(self, *args):
        self.compose_calls.append(args)
        assert args[1:] == ('reader1', 'reader2')
        (self.released.clear if args[0] == 'pause' else self.released.set)()
        return ''

    def direct(self, reader, method, body, **_):
        index = READERS.index(reader)
        if method == 'GetLatestBlock':
            fork = int('reader skew' in self.faults and index == 1)
            return [encode('BlockID', height=TIP, hash=bytes.fromhex(block_hash(TIP, fork))[::-1])]
        assert method == 'GetTreeState' and self.released.is_set()
        self.requests[index] += 1
        return [tree_state(decode('BlockID', body).height, int('tree skew' in self.faults and index))]

    def samples(self, url):
        return [SimpleNamespace(name='zinder_wallet_rpc_requests_total', value=self.requests[OPS.index(url)],
                                labels=dict(surface='lightwalletd', method='GetTreeState', grpc_code='ok'))]

    def gateway_count(self, name, **labels):
        key = dict(ohttp_lwd_hedges_total='started', ohttp_upstream_calls_total='upstream',
                   ohttp_cache_requests_total=labels.get('result')).get(name, 'retries')
        if key == 'retries':
            return float(self.gateway['retries']) if name == 'ohttp_lwd_read_retries_total' else 0.0
        return float(self.gateway[key])

    def call(self, method, body=b'', *, timeout='-', expected=0):
        if method == 'GetTreeState':
            return self.tree_state(body)
        return self.ping(decode('Duration', body).intervalUs, timeout, expected)

    def tree_state(self, body):
        if 'call fails' in self.faults:
            raise CheckFailed('GetTreeState transport failed (relay)')
        if 'cache hit' in self.faults:
            self.gateway['hit'] += 1
        else:
            self.gateway['upstream'] += 1
            self.gateway['miss'] += 1
            first = 1 if 'retry' in self.faults else 0
            self.requests[first] += 1
            if 'no hedge' not in self.faults:
                self.gateway['started'] += 1
            if 'retry' in self.faults:
                self.gateway['retries'] += 1
                self.requests[0] += 1
            elif not self.faults & {'no hedge', 'follower hedge'}:
                self.requests[1 - first] += 1
        assert self.released.wait(5)
        self.calls.append(dict(status=0, head_ns=200_000_000, total_ns=210_000_000, pushback_ms=None))
        height = decode('BlockID', body).height
        return [tree_state(height, int('relay bytes' in self.faults))]

    def ping(self, interval_us, timeout, expected):
        if interval_us < 9_000_000:
            status, end, pushback = 0, interval_us / 1e6 + 0.02, None
        elif timeout == '2S':
            status, end, pushback = (4, 2.01, None) if 'deadline exceeded' in self.faults else (14, 1.77, 900)
        else:
            status, end, pushback = (14, 10.02, None) if 'gateway cut' in self.faults else (14, 9.02, 900)
        if 'no pushback' in self.faults and status:
            pushback = None
        head_ns, total_ns = int(end * 1e9) - 5_000, int(end * 1e9)
        if timeout == '2S' and self.client_end_ns is not None:
            head_ns, total_ns = 1_770_000_000, self.client_end_ns
        self.calls.append(dict(status=status, head_ns=head_ns, total_ns=total_ns, pushback_ms=pushback))
        if status != expected:
            raise CheckFailed(f'Ping ended with {status}, expected {expected}')
        return [encode('PingResponse', entry=1, exit=0)] if status == 0 else []


class DeadlineChecks(unittest.TestCase):
    def check(self, sim):
        with patch.object(deadlines, 'direct', sim.direct), patch.object(deadlines, 'samples', sim.samples), \
                patch.object(deadlines, 'PAUSE_LIMIT_SECONDS', 1.0), patch.object(deadlines, 'SETTLE_SECONDS', 0.2):
            return deadlines.check_deadlines(sim, sim)

    def fails(self, fault, reason):
        sim = Sim(fault)
        with self.assertRaisesRegex(CheckFailed, reason):
            self.check(sim)
        self.assertTrue(sim.released.is_set(), 'a failed check left the readers paused')
        return sim

    def test_correct_gateway_passes_and_reports_only_counts_and_times(self):
        sim = Sim()
        report = self.check(sim)
        hedge = report['hedged_read']
        self.assertEqual(hedge['reader_requests'], [1, 1])
        self.assertEqual((hedge['height'], hedge['hedges_started'], hedge['retries']), (TIP // 2, 1, 0))
        self.assertEqual(sim.compose_calls, [('pause', 'reader1', 'reader2'), ('unpause', 'reader1', 'reader2')])
        self.assertEqual({k: v['status'] for k, v in report['unary_deadlines'].items()},
                         {'completion': 0, 'listener cap': 14, 'client deadline': 14})
        self.assertEqual(report['unary_deadlines']['client deadline']['bound_seconds'], 1.75)
        self.assertNotRegex(repr(report), r'10\.0\.0\.|[0-9a-f]{32}')

    def test_no_hedge_fails(self):
        self.fails('no hedge', 'started no hedge')

    def test_follower_hedge_without_a_second_read_fails(self):
        self.fails('follower hedge', r'received \[1, 0\] GetTreeState')

    def test_retry_instead_of_hedge_fails(self):
        self.fails('retry', 'retried instead of hedging')

    def test_cache_hit_fails(self):
        self.fails('cache hit', 'not one uncached upstream call')

    def test_skewed_readers_relay_or_tip_fail(self):
        self.fails('reader skew', 'reader tip differs')
        self.fails('tree skew', 'different GetTreeState bytes')
        self.fails('relay bytes', 'relayed reply differs')
        self.fails('tip moves', 'reader tip differs')

    def test_failed_call_still_unpauses_the_readers(self):
        sim = self.fails('call fails', 'transport failed')
        self.assertEqual([args[0] for args in sim.compose_calls], ['pause', 'unpause'])

    def test_wrong_deadline_timing_status_or_pushback_fails(self):
        self.fails('gateway cut', r'listener cap: head 10\.0')
        self.fails('deadline exceeded', 'ended with 4, expected 14')
        self.fails('no pushback', 'retry pushback is missing')

    def test_client_deadline_must_end_strictly_before_two_seconds(self):
        report = self.check(Sim(client_end_ns=1_999_999_999))['unary_deadlines']['client deadline']
        self.assertEqual((report['status'], report['head_seconds'], report['pushback_ms']), (14, 1.77, 900))
        self.assertEqual(report['end_seconds'], 1.999999999)
        for end_ns in (2_000_000_000, 2_100_000_000):
            with self.subTest(end_ns=end_ns):
                with self.assertRaisesRegex(CheckFailed, 'expected before the 2S client deadline'):
                    self.check(Sim(client_end_ns=end_ns))


if __name__ == '__main__':
    unittest.main()
