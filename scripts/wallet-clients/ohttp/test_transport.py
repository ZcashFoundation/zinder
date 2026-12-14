"""Contract checks for the disposable OHTTP route and its streaming probe."""

import io
import json
from pathlib import Path
import subprocess
import tempfile
import tomllib
from types import SimpleNamespace
import unittest
import urllib.error
from unittest.mock import patch

from blocks import SERVICE, _METHODS, encode
from fleet import COMMAND_TIMEOUT
from probe import CheckFailed
import transport
from transport import Route, check_relay_headers, composition, settings


class Measurements(unittest.TestCase):
    def test_range_bounds_cover_the_first_message_each_gap_and_the_end(self):
        route = Route(SimpleNamespace(directory=Path('fleet'), gateway_ip='unused'), None)
        second = 10**9
        valid = dict(status=0, sealed_bytes=100, first_ns=1, max_gap_ns=19 * second,
                     last_ns=65 * second, total_ns=80 * second - 1)
        for field, value in (('first_ns', 20 * second), ('max_gap_ns', 20 * second),
                             ('last_ns', valid['total_ns'] - 20 * second), ('total_ns', 80 * second)):
            row = {**valid, field: value}
            with self.subTest(field=field), patch.object(route, 'probe', return_value=([row], [[]])):
                with self.assertRaisesRegex(CheckFailed, 'range reached'):
                    route.call('GetBlockRange')
        with patch.object(route, 'probe', return_value=([valid], [[b'block']])):
            self.assertEqual(route.call('GetBlockRange'), [b'block'])

    def test_sealed_qualification_limit_is_stricter_than_client_limit(self):
        route = Route(SimpleNamespace(directory=Path('fleet'), gateway_ip='unused'), None)
        for size in ((256 << 20) - 1, 256 << 20, 257 << 20):
            with patch.object(route, 'probe', return_value=([dict(status=0, sealed_bytes=size)], [[]])):
                if size < 256 << 20:
                    self.assertEqual(route.call('GetSubtreeRoots'), [])
                else:
                    with self.assertRaisesRegex(CheckFailed, 'qualification'):
                        route.call('GetSubtreeRoots')


    def test_send_total_target_applies_to_every_ok_answer(self):
        route = Route(SimpleNamespace(directory=Path('fleet'), gateway_ip='unused'), None)
        limit = transport.SEND_TOTAL_NS
        self.assertEqual(limit, 80 * 10**9)
        rejection = [encode('SendResponse', errorCode=-26, errorMessage='rejected')]
        for reply in ([encode('SendResponse', errorCode=0)], rejection):
            for total in (limit - 1, limit, limit + 1):
                row = dict(status=0, sealed_bytes=100, total_ns=total)
                with self.subTest(total=total, reply=reply), \
                        patch.object(route, 'probe', return_value=([row], [reply])):
                    if total < limit:
                        self.assertEqual(route.call('SendTransaction', b'tx'), reply)
                    else:
                        with self.assertRaisesRegex(CheckFailed, 'send reached the client total time limit'):
                            route.call('SendTransaction', b'tx')

    def test_send_refusals_and_transport_failures_stay_distinct_from_the_target(self):
        route = Route(SimpleNamespace(directory=Path('fleet'), gateway_ip='unused'), None)
        late = transport.SEND_TOTAL_NS + 1
        refused = dict(status=4, sealed_bytes=80, total_ns=late)
        with patch.object(route, 'probe', return_value=([refused], [[]])):
            self.assertEqual(route.call('SendTransaction', b'tx', expected=4), [])
            with self.assertRaisesRegex(CheckFailed, 'ended with 4, expected 0'):
                route.call('SendTransaction', b'tx')
        failure = dict(error='timeout', sealed_bytes=0, total_ns=late)
        with patch.object(route, 'probe', return_value=([failure], [[]])), \
                self.assertRaisesRegex(CheckFailed, 'transport failed'):
            route.call('SendTransaction', b'tx')

    def test_send_target_does_not_bound_other_unary_calls(self):
        route = Route(SimpleNamespace(directory=Path('fleet'), gateway_ip='unused'), None)
        row = dict(status=0, sealed_bytes=100, total_ns=transport.SEND_TOTAL_NS + 1)
        with patch.object(route, 'probe', return_value=([row], [[b'tip']])):
            self.assertEqual(route.call('GetLatestBlock'), [b'tip'])


def health_response(body=b''):
    response = io.BytesIO(body)
    response.status = 200
    return response


class Startup(unittest.TestCase):
    READERS = ['10.252.1.2:9067', '10.252.1.3:9067']

    def enter(self, replies):
        """Start a Route against stubbed Docker and relay health, returning its observations."""
        with tempfile.TemporaryDirectory() as name:
            fleet = SimpleNamespace(directory=Path(name) / 'fleet', gateway_ip='192.0.2.1', network='private',
                                    readers=self.READERS)
            route = Route(fleet, Path(name) / 'bin')
            commands, urls = [], []

            def compose(*args):
                commands.append(args)
                if args[-1] == 'DBSIZE':
                    return '0'
                if args[-2:] == ('ahostsv4', 'readers'):
                    return '\n'.join(f"{peer.split(':')[0]} STREAM readers" for peer in self.READERS)
                if args[-2:] == ('ahostsv4', 'relay'):
                    return '10.253.0.4 STREAM relay\n10.253.0.4 DGRAM\n10.253.0.4 RAW'
                return 'container' if args[:2] == ('ps', '-q') else ''

            def open_health(url, timeout):
                urls.append((url, timeout))
                reply = next(replies)
                if isinstance(reply, BaseException):
                    raise reply
                return reply

            clock = SimpleNamespace(monotonic=iter(range(100)).__next__, sleep=lambda _: None)
            with patch.object(route, 'compose', side_effect=compose), \
                    patch.object(route, 'wait_replica'), patch.object(route, 'probe') as probe, \
                    patch('transport.fetch', return_value='ok'), \
                    patch.object(transport.HTTP, 'open', side_effect=open_health), \
                    patch.object(transport.fixture, 'time', clock), \
                    patch('transport.fixture.verify_owner') as verify, patch('transport.verify_removed'):
                try:
                    with route:
                        entered = route.directory.exists()
                    error = None
                except RuntimeError as failure:
                    entered, error = False, failure
            return SimpleNamespace(entered=entered, error=error, commands=commands, urls=urls,
                                   probe=probe, verify=verify, directory=route.directory)

    def test_delayed_relay_health_is_awaited_before_the_route_is_used(self):
        refused = urllib.error.URLError(ConnectionRefusedError())
        unavailable = urllib.error.HTTPError('http://relay', 503, 'unavailable', None, io.BytesIO())
        self.addCleanup(unavailable.close)
        outcome = self.enter(iter([refused, unavailable, health_response()]))
        self.assertTrue(outcome.entered)
        self.assertIsNone(outcome.error)
        self.assertEqual(outcome.urls, [('http://10.253.0.4:8081/health', 5)] * 3)
        self.assertIn(('exec', '-T', 'client', 'getent', 'ahostsv4', 'relay'), outcome.commands)
        outcome.probe.assert_not_called()
        self.assertFalse(outcome.directory.exists())

    def test_relay_that_never_reports_ready_tears_down_before_any_call(self):
        never = iter(lambda: urllib.error.URLError(ConnectionRefusedError()), None)
        for replies in (never, iter(lambda: health_response(b'starting'), None)):
            with self.subTest(replies=replies):
                outcome = self.enter(replies)
                self.assertFalse(outcome.entered)
                self.assertRegex(str(outcome.error), 'readiness deadline')
                self.assertTrue(outcome.urls)
                outcome.probe.assert_not_called()
                outcome.verify.assert_called_once()
                self.assertEqual(outcome.commands[-1][0], 'down')
                self.assertFalse(outcome.directory.exists())


class Isolation(unittest.TestCase):
    def test_leftover_resources_fail_teardown_and_remove_the_secret_files(self):
        for listing in ('ps', 'network', 'volume'):
            with self.subTest(listing=listing), tempfile.TemporaryDirectory() as name:
                fleet = SimpleNamespace(directory=Path(name) / 'fleet', gateway_ip='unused')
                route = Route(fleet, None)
                route.directory.mkdir()
                (route.directory / 'compose.json').touch()
                (route.directory / 'relay_secrets').touch()
                with patch('transport.fixture.verify_owner') as verify, patch.object(route, 'compose'), \
                        patch('fleet.run', side_effect=lambda *args: 'leftover' if args[1] == listing else ''):
                    with self.assertRaisesRegex(RuntimeError, 'resources remain'):
                        route.close()
                verify.assert_called_once_with(dict(project=route.project, owner=route.owner),
                                               timeout=COMMAND_TIMEOUT)
                self.assertFalse(route.directory.exists())

    def test_incomplete_ownership_check_preserves_resources_and_removes_secrets(self):
        with tempfile.TemporaryDirectory() as name:
            route = Route(SimpleNamespace(directory=Path(name) / 'fleet', gateway_ip='unused'), None)
            route.directory.mkdir()
            (route.directory / 'compose.json').touch()
            (route.directory / 'relay_secrets').touch()
            timeout = subprocess.TimeoutExpired(['docker', 'ps'], COMMAND_TIMEOUT)
            with patch('transport.fixture.verify_owner', side_effect=timeout), \
                    patch.object(route, 'compose') as compose, self.assertRaises(subprocess.TimeoutExpired):
                route.close()
            compose.assert_not_called()
            self.assertFalse(route.directory.exists())

    def test_names_are_checked_for_every_gateway_post(self):
        def event(names):
            return json.dumps({'fields': {'outer_header_names': names}})

        names = 'content-type,host,x-relay-secret,x-request-id'
        clean = event(names)
        self.assertEqual(check_relay_headers(clean, 1)['observed'], 1)
        for logs in ('', event(names + ',forwarded'), event(names + ',x-forwarded-for'),
                     event(names + ',x-client-trace-id'), event(names + '_suffix'),
                     event(names.replace('x-relay-secret', 'cookie')), event(None), clean[:-1]):
            with self.subTest(logs=logs), self.assertRaises(CheckFailed):
                check_relay_headers(logs, 1)
        with self.assertRaises(CheckFailed):
            check_relay_headers(clean, 2)

    def test_networks_are_private_and_replay_wait_is_enabled(self):
        fleet = SimpleNamespace(network='private', gateway_ip='192.0.2.1')
        with tempfile.TemporaryDirectory() as name:
            folder = Path(name)
            for pooling in (True, False):
                secret = settings(folder, pooling)
                model = composition(fleet, folder, folder, secret, 'test')
                common = tomllib.loads((folder / 'gateway.toml').read_text())
                host = tomllib.loads((folder / 'host.toml').read_text())['settings']
                self.assertEqual(host['network'], 'regtest')
                self.assertEqual(host['replay_write_wait_replicas'], 1)
                self.assertEqual(host['lwd_connection_pool'], pooling)
                self.assertEqual(host['lwd_endpoints'], 'readers:9067')
                self.assertTrue(common['settings']['log_outer_header_names'])
                self.assertNotIn(secret, json.dumps(common))
                self.assertCountEqual(common['hosts']['lwd']['read_routes'],
                                      [f'POST /{SERVICE}/{name}' for name in _METHODS
                                       if name != 'SendTransaction'])
        services = model['services']
        self.assertEqual(set(services['client']['networks']), {'wallet'})
        self.assertEqual(set(services['relay']['networks']), {'wallet', 'gateway'})
        self.assertEqual(set(services['cache']['networks']), {'gateway', 'backend'})
        self.assertEqual(services['gateway']['network_mode'], 'service:cache')
        self.assertEqual(services['replica']['network_mode'], 'service:cache')
        self.assertTrue(all(model['networks'][name]['internal'] for name in ('wallet', 'gateway')))
        for service in services.values():
            self.assertNotIn('ports', service)
            self.assertIn('@sha256:', service['image'])
            self.assertEqual(service['pull_policy'], 'never')
            self.assertTrue(service['read_only'])
            self.assertEqual(service['cap_drop'], ['ALL'])


if __name__ == '__main__':
    unittest.main()
