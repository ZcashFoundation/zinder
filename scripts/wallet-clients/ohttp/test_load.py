#!/usr/bin/env python3
"""Synthetic checks for load.py: no Docker, gateway, relay, node, or Zinder runs.

`Route` stands in for the transport route. Its probe returns prepared rows and
bumps in-memory gateway and reader counters, so each test controls the wave's
outcome and the counter changes the wave must report.
"""
import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import load  # noqa: E402
from blocks import decode, encode  # noqa: E402
from probe import CheckFailed  # noqa: E402

GATEWAY = 'http://10.9.0.2:9090'
OPS = ('http://10.9.0.3:9108', 'http://10.9.0.4:9108')
SECRET = 'relay-secret-name'
RAW = bytes.fromhex('0400008085202f89') * 8


def done(index, *, status=0, start=0, total=1_000_000, messages=10, sealed=1_000, grpc=900, pushback=None,
         first=2, gap=3, tail=0):
    return dict(method='M', status=status, head_ns=1, first_ns=first, max_gap_ns=gap, last_ns=total - tail,
                total_ns=total, sealed_bytes=sealed, grpc_bytes=grpc, messages=messages,
                pushback_ms=pushback, start_ns=start + index)


def failed(index, category, *, start=0, total=2_000_000, sealed=0, grpc=0, first=0, gap=0):
    return dict(method='M', error=category, head_ns=0, first_ns=first, max_gap_ns=gap, last_ns=first + gap,
                total_ns=total, sealed_bytes=sealed, messages=0, grpc_bytes=grpc, start_ns=start + index)


def sample(name, value, **labels):
    return SimpleNamespace(name=name, value=float(value), labels=labels)


class Route:
    """A fake route: `rows` and `replies` are what the probe returns, `bumps` what it counts."""

    def __init__(self, rows, replies=None, bumps=()):
        self.rows, self.bumps = rows, bumps
        self.replies = replies if replies is not None else [[] for _ in rows]
        self.gateway = GATEWAY
        self.fleet = SimpleNamespace(ops=OPS)
        self.metrics = {GATEWAY: [sample('ohttp_requests_total', 5, status='success', relay=SECRET)],
                        OPS[0]: [], OPS[1]: []}
        self.probes, self.reads = [], []

    def samples(self, url):
        self.reads.append(url)
        return list(self.metrics[url])

    def probe(self, requests, *, summary=False):
        self.probes.append((requests, summary))
        for url, metric in self.bumps:
            self.metrics[url] = self.metrics[url] + [metric]
        return self.rows, self.replies


def run(route, wave, *args):
    with patch.object(load, 'samples', route.samples):
        report = wave(route, *args)
    json.dumps(report)
    return report


class RangeWave(unittest.TestCase):
    def test_full_wave_reaches_target_and_sends_distinct_unfiltered_ranges(self):
        rows = [done(i, messages=10, total=50_000_000) for i in range(32)]
        route = Route(rows)
        report = run(route, load.range_wave, 32, 100, 10)
        (requests, summary), = route.probes
        self.assertTrue(summary)
        ranges = [decode('BlockRange', body) for _, _, body in requests]
        self.assertEqual([(r.start.height, r.end.height) for r in ranges],
                         [(100 + i, 109 + i) for i in range(32)])
        self.assertTrue(all(not r.poolTypes for r in ranges))
        self.assertEqual({method for method, _, _ in requests}, {'GetBlockRange'})
        self.assertEqual((report['attempted'], report['successes'], report['statuses']), (32, 32, {'ok': 32}))
        self.assertEqual(report['concurrency'], dict(target=32, peak_in_flight=32, reached_target=True,
                                                     dispatch_spread_ms=0.0))
        self.assertEqual(report['bytes'], dict(sealed=32_000, grpc=28_800, max_sealed=1_000,
                                               successful_sealed=32_000, successful_grpc=28_800))
        self.assertEqual((report['first_height'], report['last_height'], report['violations']),
                         (100, 140, []))
        self.assertEqual(report['max_idle_ms'], 0.0)
        self.assertEqual(route.reads, [GATEWAY, *OPS, GATEWAY, *OPS])

    def test_refusals_and_transport_failures_stay_visible_without_aborting(self):
        rows = [done(i, messages=10) for i in range(29)]
        rows += [done(29, status=14, messages=0, grpc=0, pushback=1_000, total=9_000_000),
                 failed(30, 'outer_503', grpc=0), failed(31, 'secret peer text', grpc=55, sealed=70)]
        report = run(Route(rows), load.range_wave, 32, 1, 10)
        self.assertEqual(report['successes'], 29)
        self.assertEqual(report['statuses'], {'ok': 29, 'unavailable': 1})
        self.assertEqual(report['errors'], {'other': 1, 'outer_503': 1})
        self.assertEqual(report['pushback'], 1)
        self.assertEqual(report['bytes']['grpc'], 29 * 900 + 55)
        self.assertEqual(report['bytes']['sealed'], 30 * 1_000 + 70)
        self.assertEqual(report['latency_ms']['all']['max'], 9.0)
        self.assertEqual(report['latency_ms']['successful'],
                         dict(count=29, p50=1.0, p90=1.0, p99=1.0, max=1.0))
        self.assertEqual(report['violations'], [])
        self.assertNotIn('secret peer text', json.dumps(report))

    def test_wrong_block_count_is_a_violation_not_a_success(self):
        rows = [done(i, messages=10) for i in range(31)] + [done(31, messages=9)]
        report = run(Route(rows), load.range_wave, 32, 1, 10)
        self.assertEqual((report['successes'], report['violations']), (31, ['range_block_count']))

    def test_concurrency_miss_is_reported(self):
        rows = [done(i, start=i * 1_000_000, total=1_000_000) for i in range(128)]
        report = run(Route(rows), load.range_wave, 128, 1, 10)
        self.assertEqual(report['concurrency']['peak_in_flight'], 1)
        self.assertFalse(report['concurrency']['reached_target'])
        self.assertEqual(report['successes'], 128)

    def test_controls_refuse_unsupported_waves(self):
        rows = [done(i) for i in range(32)]
        for args in ((64, 1, 10), (32, 1, 0), (32, -1, 10), (32, 1, 10_001)):
            with self.subTest(args=args), self.assertRaises(CheckFailed):
                run(Route(rows), load.range_wave, *args)
        bare = [{k: v for k, v in row.items() if k != 'start_ns'} for row in rows]
        with self.assertRaisesRegex(CheckFailed, 'dispatch times'):
            run(Route(bare), load.range_wave, 32, 1, 10)


IDLE, TOTAL, SEALED, SEND = load.RANGE_IDLE_NS, load.RANGE_TOTAL_NS, load.SEALED_TARGET, load.SEND_TOTAL_NS


def range_report(last, *, clients=32):
    """A range wave whose last call is `last` and whose others pass."""
    return run(Route([done(i) for i in range(clients - 1)] + [last]), load.range_wave, clients, 1, 10)


class RangeProfile(unittest.TestCase):
    def assert_fails(self, report, violation):
        self.assertEqual((report['successes'], report['violations']), (31, [violation]))
        self.assertEqual(report['statuses'], {'ok': 32})
        self.assertEqual(report['latency_ms']['successful']['count'], 31)
        self.assertEqual((report['bytes']['successful_sealed'], report['bytes']['successful_grpc']),
                         (31 * 1_000, 31 * 900))

    def test_sealed_target_is_a_violation_and_not_successful_bytes(self):
        report = range_report(done(31, sealed=SEALED))
        self.assert_fails(report, 'sealed_target')
        self.assertEqual((report['bytes']['sealed'], report['bytes']['max_sealed']),
                         (31 * 1_000 + SEALED, SEALED))

    def test_each_idle_wait_at_the_limit_is_a_violation(self):
        total = IDLE + 1_000
        for name, last in (('first message', done(31, total=total, first=IDLE)),
                           ('message gap', done(31, total=total, gap=IDLE)),
                           ('stream end', done(31, total=total, tail=IDLE))):
            with self.subTest(name):
                report = range_report(last)
                self.assert_fails(report, 'range_idle_limit')
                self.assertEqual(report['max_idle_ms'], _ms(IDLE))

    def test_total_time_at_the_limit_is_a_violation(self):
        report = range_report(done(31, total=TOTAL))
        self.assert_fails(report, 'range_total_limit')
        self.assertEqual(report['latency_ms']['all']['max'], _ms(TOTAL))

    def test_one_call_reports_every_limit_it_reaches(self):
        report = range_report(done(31, total=TOTAL, first=IDLE, sealed=SEALED, messages=9))
        self.assertEqual(report['successes'], 31)
        self.assertEqual(report['violations'],
                         ['range_block_count', 'range_idle_limit', 'range_total_limit', 'sealed_target'])

    def test_just_under_every_limit_passes(self):
        last = done(31, total=TOTAL - 1, first=IDLE - 1, gap=IDLE - 1, tail=IDLE - 1, sealed=SEALED - 1)
        report = range_report(last)
        self.assertEqual((report['successes'], report['violations']), (32, []))
        self.assertEqual(report['bytes']['successful_sealed'], 31 * 1_000 + SEALED - 1)
        self.assertEqual(report['max_idle_ms'], _ms(IDLE - 1))

    def test_refusals_and_failed_exchanges_past_the_limits_neither_pass_nor_violate(self):
        rows = [done(i) for i in range(30)]
        rows += [done(30, status=8, messages=0, total=TOTAL, first=IDLE, sealed=SEALED, grpc=0),
                 failed(31, 'secret peer text', total=TOTAL, first=IDLE, gap=IDLE, sealed=SEALED, grpc=7)]
        report = run(Route(rows), load.range_wave, 32, 1, 10)
        self.assertEqual((report['successes'], report['violations']), (30, []))
        self.assertEqual((report['statuses'], report['errors']), ({'ok': 30, 'resource_exhausted': 1},
                                                                  {'other': 1}))
        self.assertEqual(report['bytes'], dict(sealed=30 * 1_000 + 2 * SEALED, grpc=30 * 900 + 7,
                                               max_sealed=SEALED, successful_sealed=30 * 1_000,
                                               successful_grpc=30 * 900))
        self.assertEqual(report['max_idle_ms'], 0.0)
        self.assertNotIn('secret peer text', json.dumps(report))

    def test_no_ok_range_reports_no_idle(self):
        rows = [done(i, status=14, messages=0) for i in range(32)]
        report = run(Route(rows), load.range_wave, 32, 1, 10)
        self.assertEqual((report['successes'], report['max_idle_ms'], report['violations']), (0, None, []))


def _ms(nanoseconds):
    return round(nanoseconds / 1e6, 3)


class Concurrency(unittest.TestCase):
    def test_peak_counts_half_open_intervals(self):
        rows = [dict(start_ns=0, total_ns=10), dict(start_ns=10, total_ns=10), dict(start_ns=5, total_ns=10),
                dict(start_ns=7, total_ns=0)]
        self.assertEqual(load.peak_in_flight(rows), 2)

    def test_percentiles_use_nearest_rank(self):
        values = [n * 1_000_000 for n in range(1, 101)]
        self.assertEqual(load._latency(values), dict(count=100, p50=50.0, p90=90.0, p99=99.0, max=100.0))
        self.assertEqual(load._latency([]), dict(count=0))


class CounterDeltas(unittest.TestCase):
    BUMPS = (
        (GATEWAY, sample('ohttp_requests_total', 2, status='gateway_busy', relay=SECRET)),
        (GATEWAY, sample('ohttp_requests_total', 30, status='success', relay=SECRET)),
        (GATEWAY, sample('ohttp_requests_total', 1, status='leaky-status', relay=SECRET)),
        (GATEWAY, sample('ohttp_lwd_shed_total', 3, network='regtest', **{'class': 'heavy'})),
        (GATEWAY, sample('ohttp_upstream_calls_total', 32, network='regtest', rpc='GetBlockRange')),
        (GATEWAY, sample('ohttp_lwd_hedges_total', 1, network='regtest', event='started')),
        (GATEWAY, sample('ohttp_cache_requests_total', 4, network='regtest', rpc='GetBlockRange',
                         result='miss')),
        (GATEWAY, sample('ohttp_block_cache_misses_total', 320, network='regtest')),
        (OPS[0], sample('zinder_wallet_rpc_requests_total', 20, surface='lightwalletd',
                        method='GetBlockRange', grpc_code='ok', error_class='none')),
        (OPS[0], sample('zinder_wallet_rpc_requests_total', 9, surface='wallet_query',
                        method='GetBlockRange', grpc_code='ok', error_class='none')),
        (OPS[1], sample('zinder_wallet_rpc_requests_total', 12, surface='lightwalletd',
                        method='GetBlockRange', grpc_code='resource_exhausted', error_class='none')),
        (OPS[1], sample('zinder_grpc_block_range_admission_refusals_total', 12, surface='x',
                        reason='client_quota')),
        (OPS[1], sample('zinder_grpc_request_receive_refusals_total', 1, pool='request')),
    )

    def test_wave_reports_closed_label_deltas_per_source(self):
        route = Route([done(i) for i in range(32)], bumps=self.BUMPS)
        report = run(route, load.range_wave, 32, 1, 10)
        gateway = report['gateway']
        self.assertEqual(gateway['requests'], {'gateway_busy': 2, 'other': 1, 'success': 30})
        self.assertEqual(gateway['lwd_shed'], {'heavy': 3})
        self.assertEqual(gateway['upstream_calls'], {'GetBlockRange': 32})
        self.assertEqual(gateway['hedges'], {'started': 1})
        self.assertEqual(gateway['cache'], {'GetBlockRange/miss': 4})
        self.assertEqual((gateway['block_cache_misses'], gateway['block_cache_hits']), (320, 0))
        first, second = report['readers']
        self.assertEqual(first['requests'], {'GetBlockRange/ok': 20})
        self.assertEqual(second['requests'], {'GetBlockRange/resource_exhausted': 12})
        self.assertEqual(second['range_admission_refusals'], {'client_quota': 12})
        self.assertEqual(report['refusals_by_source'],
                         dict(gateway_busy=2, gateway_lwd_shed=3, reader_receive=1, reader_range_admission=12,
                              reader_range_stream=0, reader_readiness=0, reader_stale_tip=0))
        text = json.dumps(report)
        for hidden in (SECRET, 'leaky-status', 'wallet_query', *OPS, '10.9.0'):
            self.assertNotIn(hidden, text)

    def test_stale_tip_refusals_keep_reader_method_labels(self):
        metric = 'zinder_lightwalletd_stale_tip_refusals_total'
        route = Route([done(i) for i in range(32)], bumps=(
            (OPS[0], sample(metric, 3, method='get_latest_block')),
            (OPS[0], sample(metric, 2, method='get_lightd_info')),
            (OPS[1], sample(metric, 1, method=SECRET)),
        ))
        report = run(route, load.range_wave, 32, 1, 10)
        first, second = report['readers']
        self.assertEqual(first['stale_tip_refusals'], {'get_latest_block': 3, 'get_lightd_info': 2})
        self.assertEqual(second['stale_tip_refusals'], {'other': 1})
        self.assertEqual(report['refusals_by_source']['reader_stale_tip'], 6)
        self.assertNotIn(SECRET, json.dumps(report))

    def test_counter_reset_is_a_violation(self):
        route = Route([done(i) for i in range(32)])
        route.metrics[GATEWAY] = [sample('ohttp_upstream_calls_total', 50, rpc='GetBlockRange')]
        route.bumps = ((GATEWAY, sample('ohttp_upstream_calls_total', -60, rpc='GetBlockRange')),)
        report = run(route, load.range_wave, 32, 1, 10)
        self.assertEqual(report['violations'], ['counter_reset'])
        self.assertEqual(report['gateway']['upstream_calls'], {})


def send_reply(code, message='node text with a txid 00ff'):
    return [encode('SendResponse', errorCode=code, errorMessage=message)]


class SendWave(unittest.TestCase):
    def test_duplicate_answers_succeed_and_nothing_private_is_reported(self):
        rows = [done(i, messages=1) for i in range(128)]
        route = Route(rows, [send_reply(-27) for _ in rows])
        report = run(route, load.send_wave, 128, RAW)
        (requests, summary), = route.probes
        self.assertFalse(summary)
        self.assertEqual(len(requests), 128)
        body = encode('RawTransaction', data=RAW)
        self.assertTrue(all(r == ('SendTransaction', '-', body) for r in requests))
        self.assertEqual((report['kind'], report['successes'], report['answers']),
                         ('send', 128, {'duplicate': 128}))
        self.assertEqual((report['transaction_bytes'], report['violations']), (len(RAW), []))
        text = json.dumps(report)
        for hidden in ('node text', '00ff', RAW.hex(), RAW.hex()[:16]):
            self.assertNotIn(hidden, text)

    def test_unexpected_success_fails_while_refusals_only_count(self):
        rows = [done(i, messages=1) for i in range(30)]
        rows += [done(30, status=14, messages=0), failed(31, 'timeout')]
        replies = [send_reply(-27) for _ in range(29)] + [send_reply(0), [], []]
        report = run(Route(rows, replies), load.send_wave, 32, RAW)
        self.assertEqual(report['answers'], {'accepted': 1, 'duplicate': 29})
        self.assertEqual(report['successes'], 29)
        self.assertEqual(report['statuses'], {'ok': 30, 'unavailable': 1})
        self.assertEqual(report['errors'], {'timeout': 1})
        self.assertEqual(report['violations'], ['send_not_duplicate'])

    def test_malformed_or_missing_answer_is_other(self):
        rows = [done(i, messages=1) for i in range(32)]
        replies = [send_reply(-27) for _ in range(30)] + [[b'\xff\xff'], []]
        report = run(Route(rows, replies), load.send_wave, 32, RAW)
        self.assertEqual(report['answers'], {'duplicate': 30, 'other': 2})
        self.assertEqual(report['violations'], ['send_not_duplicate'])

    def test_ok_send_at_the_sealed_target_is_a_violation_even_when_duplicate(self):
        for sealed, code, violations in ((SEALED, -27, ['sealed_target']),
                                         (SEALED, 0, ['send_not_duplicate', 'sealed_target']),
                                         (SEALED - 1, -27, [])):
            with self.subTest(sealed=sealed, code=code):
                rows = [done(i, messages=1) for i in range(31)] + [done(31, messages=1, sealed=sealed)]
                replies = [send_reply(-27) for _ in range(31)] + [send_reply(code)]
                report = run(Route(rows, replies), load.send_wave, 32, RAW)
                passed = not violations
                self.assertEqual(sorted(report['violations']), sorted(violations))
                self.assertEqual(report['successes'], 31 + passed)
                self.assertEqual(report['bytes']['successful_sealed'], 31 * 1_000 + passed * sealed)
                self.assertEqual(report['bytes']['max_sealed'], sealed)
                self.assertNotIn('max_idle_ms', report)

    def test_refused_send_past_the_sealed_target_is_not_a_violation(self):
        rows = [done(i, messages=1) for i in range(31)] + [done(31, status=14, messages=0, sealed=SEALED)]
        replies = [send_reply(-27) for _ in range(31)] + [[]]
        report = run(Route(rows, replies), load.send_wave, 32, RAW)
        self.assertEqual((report['successes'], report['violations']), (31, []))
        self.assertEqual(report['bytes']['max_sealed'], SEALED)

    def test_send_total_limit_boundary(self):
        for total, violations in ((SEND - 1, []), (SEND, ['send_total_limit']), (SEND + 1, ['send_total_limit'])):
            with self.subTest(total=total):
                rows = [done(i, messages=1) for i in range(31)] + [done(31, messages=1, total=total)]
                report = run(Route(rows, [send_reply(-27) for _ in rows]), load.send_wave, 32, RAW)
                passed = not violations
                self.assertEqual(report['violations'], violations)
                self.assertEqual(report['answers'], {'duplicate': 32})
                self.assertEqual(report['statuses'], {'ok': 32})
                self.assertEqual(report['successes'], 31 + passed)
                self.assertEqual(report['latency_ms']['all']['max'], _ms(total))
                self.assertEqual(report['latency_ms']['successful']['count'], 31 + passed)
                self.assertEqual(report['bytes']['sealed'], 32 * 1_000)
                self.assertEqual(report['bytes']['successful_sealed'], (31 + passed) * 1_000)

    def test_late_send_reports_every_limit_it_reaches(self):
        for sealed, code, violations in (
                (1_000, 0, ['send_not_duplicate', 'send_total_limit']),
                (SEALED, -27, ['sealed_target', 'send_total_limit']),
                (SEALED, 0, ['sealed_target', 'send_not_duplicate', 'send_total_limit'])):
            with self.subTest(sealed=sealed, code=code):
                rows = [done(i, messages=1) for i in range(31)]
                rows.append(done(31, messages=1, total=SEND, sealed=sealed))
                replies = [send_reply(-27) for _ in range(31)] + [send_reply(code)]
                report = run(Route(rows, replies), load.send_wave, 32, RAW)
                self.assertEqual(report['violations'], violations)
                self.assertEqual(report['successes'], 31)
                self.assertEqual(sum(report['answers'].values()), 32)

    def test_refused_or_failed_send_past_the_total_limit_is_not_a_violation(self):
        rows = [done(i, messages=1) for i in range(30)]
        rows += [done(30, status=4, messages=0, total=SEND + 1), failed(31, 'timeout', total=SEND + 1)]
        replies = [send_reply(-27) for _ in range(30)] + [[], []]
        report = run(Route(rows, replies), load.send_wave, 32, RAW)
        self.assertEqual((report['successes'], report['violations']), (30, []))
        self.assertEqual(report['answers'], {'duplicate': 30})
        self.assertEqual((report['statuses'], report['errors']), ({'deadline_exceeded': 1, 'ok': 30},
                                                                  {'timeout': 1}))
        self.assertEqual(report['latency_ms']['all']['max'], _ms(SEND + 1))

    def test_gateway_send_timeouts_keep_their_class(self):
        bumps = ((GATEWAY, sample('ohttp_lwd_timeouts_total', 2, network='regtest',
                                  phase='head', **{'class': 'send'})),
                 (GATEWAY, sample('ohttp_lwd_timeouts_total', 1, network='regtest',
                                  phase='body', **{'class': 'unary'})),
                 (GATEWAY, sample('ohttp_lwd_timeouts_total', 3, network='regtest',
                                  phase='head', **{'class': 'novel'})))
        rows = [done(i, messages=1) for i in range(32)]
        report = run(Route(rows, [send_reply(-27) for _ in rows], bumps), load.send_wave, 32, RAW)
        self.assertEqual(report['gateway']['lwd_timeouts'], {'other/head': 3, 'send/head': 2, 'unary/body': 1})
        self.assertEqual(report['violations'], [])

    def test_controls(self):
        with self.assertRaises(CheckFailed):
            run(Route([done(0)]), load.send_wave, 1, RAW)
        with self.assertRaises(CheckFailed):
            run(Route([done(i) for i in range(32)]), load.send_wave, 32, b'')


if __name__ == '__main__':
    unittest.main()
