"""Exercise the Regtest command without starting containers or downloading tools."""

from contextlib import redirect_stderr
from io import StringIO
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import regtest


class Command(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.output = Path(temp.name) / 'result.json'
        self.args = ['--output', str(self.output)]

    def test_existing_result_is_preserved_before_build(self):
        self.output.write_text('earlier')
        with patch.object(regtest, 'run') as check, redirect_stderr(StringIO()), self.assertRaises(SystemExit):
            regtest.main(self.args)
        check.assert_not_called()
        self.assertEqual(self.output.read_text(), 'earlier')

    def test_build_failure_cannot_disclose_process_output_or_claim_a_cold_start(self):
        errors = StringIO()
        with patch.object(regtest.probe, 'build', side_effect=RuntimeError('sensitive')), redirect_stderr(errors):
            self.assertEqual(regtest.main(self.args), 1)
        result = json.loads(self.output.read_text())
        self.assertEqual((result['stage'], result['outcome']), ('build', 'failed'))
        self.assertNotIn('gateway', result)
        self.assertNotIn('sensitive', self.output.read_text() + errors.getvalue())

    def test_mining_failure_identifies_the_step_and_redacts_the_command(self):
        def fail_mining(result, *, include_load):
            result['stage'] = 'readers'
            raise regtest.fleet.MiningFailed(7, 'sensitive endpoint', output='sensitive payload')

        errors = StringIO()
        with patch.object(regtest, 'run', side_effect=fail_mining), redirect_stderr(errors):
            self.assertEqual(regtest.main(self.args), 1)
        self.assertIn('miner exit status 7', errors.getvalue())
        self.assertNotIn('sensitive', self.output.read_text() + errors.getvalue())

    def test_teardown_failure_keeps_observations_and_fails_the_run(self):
        def finish(result, *, include_load):
            self.assertFalse(include_load)
            result.update(stage='teardown', calls=[dict(method='GetBlock', status=0)])
            raise RuntimeError('sensitive')

        with patch.object(regtest, 'run', side_effect=finish), redirect_stderr(StringIO()):
            self.assertEqual(regtest.main(self.args), 1)
        result = json.loads(self.output.read_text())
        self.assertEqual(result['outcome'], 'failed')
        self.assertEqual(result['calls'][0]['method'], 'GetBlock')

    def invoke(self, *args, fault=None):
        routes = []
        requests = []

        def new_route(readers, binaries, *, pool):
            route = MagicMock()
            route.__enter__.return_value = route
            route.ingress.side_effect = lambda *, expected: {'observed': expected}
            routes.append((pool, route))
            return route

        def wave(route, clients, raw=None, *, first_height=None, blocks=None):
            pool, latest = routes[-1]
            self.assertIs(route, latest)
            if raw is None:
                self.assertEqual((first_height, blocks), (1, 1000))
                kind, method, count = 'range', 'GetBlockRange', 3
            else:
                self.assertEqual(raw, b'mined')
                kind, method, count = 'send', 'SendTransaction', clients
            requests.append((clients, kind, pool))
            report = dict(kind=kind, blocks=blocks, attempted=clients, successes=clients,
                          errors={}, violations=[], concurrency={'reached_target': True},
                          readers=[{'requests': {f'{method}/ok': count}}],
                          gateway=dict(requests={'success': clients}, upstream_calls={method: count},
                                       replay_write_waits={'ok': clients},
                                       block_cache_hits=clients * 1000 - 20, block_cache_misses=20))
            if fault:
                fault(report)
            return report

        with patch.object(regtest.probe, 'SCRATCH', self.output.parent), \
                patch.object(regtest.probe, 'build'), patch.object(regtest.transactions, 'build_signers'), \
                patch.object(regtest.fleet, 'Fleet') as fleet, \
                patch.object(regtest, 'check_route', return_value=b'mined'), \
                patch.object(regtest.transport, 'Route', side_effect=new_route), \
                patch.object(regtest.load, 'send_wave', side_effect=wave), \
                patch.object(regtest.load, 'range_wave', side_effect=wave), redirect_stderr(StringIO()):
            fleet.return_value.__enter__.return_value.receipt = {}
            status = regtest.main([*self.args, *args])
        for _, route in routes:
            route.__exit__.assert_called_once()
        self.assertNotIn('mined', self.output.read_text())
        return status, json.loads(self.output.read_text()), requests

    def test_load_is_opt_in(self):
        status, result, requests = self.invoke()
        self.assertEqual((status, requests), (0, []))
        self.assertNotIn('load', result)

    def test_load_uses_a_fresh_route_for_each_wave(self):
        status, result, requests = self.invoke('--load')
        self.assertEqual((status, result['outcome']), (0, 'passed'))
        self.assertEqual(requests, [(n, kind, pool) for n in (32, 128)
                                    for kind in ('send', 'range') for pool in (False, True)])
        self.assertEqual([(w['relay_headers']['observed'], w['kind'], w['connection_pool'])
                          for w in result['load']], requests)

    def test_failed_waves_keep_all_observations(self):
        for fault in (
                lambda w: w.update(successes=0),
                lambda w: w['violations'].append('counter_reset'),
                lambda w: w['concurrency'].update(reached_target=False),
                lambda w: w['gateway']['requests'].clear(),
                lambda w: w['gateway']['replay_write_waits'].clear(),
                lambda w: w['gateway']['upstream_calls'].pop('SendTransaction', None),
                lambda w: w['readers'][0]['requests'].pop('SendTransaction/ok', None),
                lambda w: w['readers'][0]['requests'].pop('GetBlockRange/ok', None),
                lambda w: w['gateway'].update(block_cache_misses=0)):
            with self.subTest(fault=fault):
                status, result, _ = self.invoke('--load', fault=fault)
                self.assertEqual((status, result['stage'], result['outcome']), (1, 'load', 'failed'))
                self.assertEqual(len(result['load']), 8)
                self.output.unlink()


if __name__ == '__main__':
    unittest.main()
