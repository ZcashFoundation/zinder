#!/usr/bin/env python3
"""Check the OHTTP reader fleet's Compose model, and with ZINDER_TEST_FLEET=1 run it on Docker."""
from contextlib import nullcontext
import ipaddress
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import fleet  # noqa: E402

LIVE = os.environ.get('ZINDER_TEST_FLEET') == '1'
SCRATCH = fleet.ROOT / '.tmp/ohttp'

# Runs at the gateway's reserved address: resolves the readers alias and
# reports which TCP targets accept a connection.
PROBE = r'''
use IO::Socket::INET; use Socket;
my @found = (gethostbyname("readers"))[4 .. 19];
print "readers=", join(",", sort map { inet_ntoa($_) } grep { defined } @found), "\n";
for my $target (@ARGV) {
    my ($host, $port) = split /:/, $target;
    my $socket = IO::Socket::INET->new(PeerHost => $host, PeerPort => $port, Timeout => 3);
    print "$target=", ($socket ? "open" : "closed"), "\n";
}
'''


def model_for_test(root):
    net = fleet.layout('10.252.1.0/28', '10.252.2.16/28')
    files = {name: root / name for name in ('admin-password', 'writer-password', 'reader-password',
                                            'write-url', 'read-url', 'init-sql', 'zebra')}
    return net, fleet.compose_model('zinder-fleet-test', 'owner', net, files, fleet.read_profile())


class ModelTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.net, self.model = model_for_test(self.root)
        self.services = self.model['services']

    def test_profile_reaches_readers_with_only_addresses_replaced(self):
        profile = fleet.read_profile()
        backend = self.net['backend']['hosts']
        for name in fleet.READERS:
            environment = self.services[name]['environment']
            for key, setting in profile.items():
                if key not in (fleet.PROFILE_LISTEN, fleet.PROFILE_TRUSTED):
                    self.assertEqual(environment[key], setting)
            self.assertEqual(environment[fleet.PROFILE_LISTEN], f'{backend[name]}:9067')
            self.assertEqual(environment[fleet.PROFILE_TRUSTED], backend['gateway'] + '/32')
            self.assertNotIn('ZINDER_SECURITY__ALLOW_PUBLIC_BIND', environment)
            admission = {key for key in environment if 'MAX_STREAMS' in key or 'CONCURRENCY' in key}
            self.assertEqual(admission, set(), 'process limits must keep their defaults')

    def test_profile_refuses_missing_or_repeated_settings(self):
        path = self.root / 'profile.env'
        path.write_text('ZINDER_COMPAT__LISTEN_ADDR=10.0.0.10:9067\n')
        with self.assertRaises(ValueError):
            fleet.read_profile(path)
        path.write_text('ZINDER_COMPAT__LISTEN_ADDR=a\nZINDER_COMPAT__LISTEN_ADDR=b\n')
        with self.assertRaises(ValueError):
            fleet.read_profile(path)

    def test_static_addresses_stay_outside_dynamic_allocation(self):
        for key in ('core', 'backend'):
            subnet = ipaddress.ip_network(self.net[key]['subnet'])
            dynamic = ipaddress.ip_network(self.net[key]['ip_range'])
            hosts = self.net[key]['hosts'].values()
            self.assertEqual(len(set(hosts)), len(hosts))
            for host in hosts:
                self.assertIn(ipaddress.ip_address(host), subnet)
                self.assertNotIn(ipaddress.ip_address(host), dynamic)
        gateway = self.net['backend']['hosts']['gateway']
        self.assertNotIn(gateway, json.dumps(
            {name: service.get('networks') for name, service in self.services.items()}))

    def test_no_published_ports_and_internal_networks_only(self):
        self.assertFalse(any('ports' in service for service in self.services.values()))
        for network in self.model['networks'].values():
            self.assertTrue(network['internal'])
            self.assertFalse(network['enable_ipv6'])
        backend = sorted(name for name, service in self.services.items()
                         if 'backend' in (service.get('networks') or {}))
        self.assertEqual(backend, sorted(fleet.READERS))
        for name in fleet.READERS:
            self.assertEqual(self.services[name]['networks']['backend']['aliases'], ['readers'])

    def test_listeners_bind_assigned_addresses(self):
        text = json.dumps(self.model)
        self.assertNotIn('0.0.0.0', text)
        self.assertNotIn('[::]', text)
        core = self.net['core']['hosts']
        self.assertEqual(self.services['node']['environment']['ZEBRA_RPC__LISTEN_ADDR'], core['node'] + ':39232')
        for name in fleet.READERS:
            self.assertEqual(self.services[name]['environment']['ZINDER_OPS__LISTEN_ADDR'], core[name] + ':9108')

    def test_gateway_visible_ops_fails_the_check_on_either_reader(self):
        instance = fleet.Fleet(self.root / 'fleet')
        instance._layout = self.net
        hosts = self.net['backend']['hosts']
        instance.readers = [f'{hosts[name]}:9067' for name in fleet.READERS]
        compat = {(hosts[name], fleet.COMPAT_PORT) for name in fleet.READERS}
        for exposed in fleet.READERS:
            def connect(target, timeout):
                if target == (hosts[exposed], fleet.READER_OPS_PORT) or target in compat:
                    return nullcontext()
                raise ConnectionRefusedError

            with self.subTest(exposed=exposed), patch.object(fleet.socket, 'create_connection', connect):
                with self.assertRaisesRegex(RuntimeError, exposed + '.*backend_ops'):
                    instance._verify_listeners()

    def test_readers_are_stateless_and_hold_no_producer_secrets(self):
        writer = self.services['writer']
        self.assertIn(fleet.WRITE_URL_FILE, [v['target'] for v in writer['volumes'] if isinstance(v, dict)])
        self.assertEqual(writer['command'][0], 'index')
        for name in fleet.READERS:
            reader = self.services[name]
            self.assertEqual(reader['command'], ['serve', '--readers-only', '--preset', 'light-wallet'])
            self.assertTrue(reader['read_only'])
            mounts = {v['target']: v for v in reader['volumes']}
            self.assertEqual(set(mounts), {fleet.SEGMENTS, fleet.READ_URL_FILE})
            self.assertTrue(mounts[fleet.SEGMENTS]['read_only'])
            self.assertFalse(any('WRITE' in key or 'TOKEN' in key or 'INGEST_CONTROL' in key
                                 for key in reader['environment']))
        self.assertFalse(writer['volumes'][0]['read_only'])

    def test_process_limits_and_ownership(self):
        for name in ('writer', *fleet.READERS):
            self.assertEqual(self.services[name]['ulimits']['nofile'], {'soft': 65536, 'hard': 65536})
            self.assertEqual(self.services[name]['restart'], 'no')
        for section in ('services', 'networks', 'volumes'):
            for resource in self.model[section].values():
                self.assertEqual(resource['labels'][fleet.OWNER_LABEL], 'owner')
        for service in self.services.values():
            self.assertEqual(service['pull_policy'], 'never')
            self.assertIn('@sha256:', service['image'])


class LifecycleTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name) / 'fleet'

    def test_rejects_small_tip_and_existing_directory(self):
        with self.assertRaises(ValueError):
            fleet.Fleet(self.directory, tip=5)
        self.directory.mkdir()
        with self.assertRaises(FileExistsError):
            fleet.Fleet(self.directory).__enter__()

    def test_failed_start_tears_down_and_removes_secrets(self):
        def start(instance):
            instance._secret('reader-password', 'secret\n')
            raise KeyboardInterrupt

        with patch.object(fleet.Fleet, '_preflight'), patch.object(fleet.Fleet, '_start', start), \
                patch.object(fleet.Fleet, '_owned_resources', return_value={}) as owned:
            instance = fleet.Fleet(self.directory)
            with self.assertRaises(KeyboardInterrupt):
                instance.__enter__()
        owned.assert_called_once()
        self.assertFalse((self.directory / 'secrets').exists())
        instance.close()
        owned.assert_called_once()

    def test_mining_bypasses_http_proxies(self):
        instance = fleet.Fleet(self.directory)
        with patch.object(fleet.fixture, 'run') as invoke:
            instance._mine()
        for key in ('NO_PROXY', 'no_proxy'):
            self.assertEqual(invoke.call_args.kwargs['env'][key], '*')

    def test_teardown_refuses_foreign_resources(self):
        instance = fleet.Fleet(self.directory)
        instance._started = True
        with patch.object(fleet.fixture, 'run', return_value='abc') as run, \
                patch.object(fleet.json, 'loads', return_value=[{'Labels': {fleet.OWNER_LABEL: 'other'}}]):
            with self.assertRaisesRegex(RuntimeError, 'owned by a different fixture'):
                instance.close()
        self.assertFalse(any(call.args[:3] == ('docker', 'compose', '-p') and 'down' in call.args
                             for call in run.call_args_list))


def owned_leftovers(project):
    found = []
    for listing in (('ps', '-aq'), ('network', 'ls', '-q'), ('volume', 'ls', '-q')):
        found += subprocess.run(['docker', *listing, '--filter', 'label=com.docker.compose.project=' + project],
                                check=True, capture_output=True, text=True).stdout.split()
    return found


@unittest.skipUnless(LIVE, 'set ZINDER_TEST_FLEET=1 to start the fleet on Docker')
class LiveTests(unittest.TestCase):
    def directory(self, name):
        SCRATCH.mkdir(parents=True, exist_ok=True)
        run = tempfile.TemporaryDirectory(dir=SCRATCH)
        self.addCleanup(run.cleanup)
        return Path(run.name) / name

    def test_fleet_serves_the_gateway_position_and_leaves_nothing(self):
        with fleet.Fleet(self.directory('live')) as running:
            project = running.project
            self.assertEqual(running.rpc('getblockcount'), 1100)
            self.assertEqual(len(running.readers), 2)
            receipt = running.receipt
            self.assertEqual(receipt['node']['tip'], 1100)
            self.assertEqual(receipt['isolation']['networks']['backend']['members'], ['reader1', 'reader2'])
            self.assertNotIn('postgres://', json.dumps(receipt))
            self.assertNotIn(running.gateway_ip, json.dumps(receipt))
            self.assertNotIn(running.project, json.dumps(receipt))
            self.assertNotRegex(json.dumps(receipt), r'\b(?:[0-9]{1,3}\.){3}[0-9]{1,3}\b')
            core = running._layout['core']['hosts']
            backend = running._layout['backend']['hosts']
            forbidden = [f"{core['node']}:39232", f"{core['postgres']}:5432",
                         *(url.removeprefix('http://') for url in running.ops),
                         *(f'{backend[name]}:9108' for name in fleet.READERS)]
            probe = subprocess.run(
                ['docker', 'run', '--pull=never', '--rm', '--network', running.network, '--ip', running.gateway_ip,
                 '--label', f'{fleet.OWNER_LABEL}={running.owner}',
                 '--label', 'com.docker.compose.project=' + project, '--user', '65534:65534', '--cap-drop', 'ALL',
                 '--entrypoint', 'perl', fleet.NODE_IMAGE, '-e', PROBE, *running.readers, *forbidden],
                check=True, capture_output=True, text=True, timeout=60).stdout.split()
            readers = sorted(address.split(':')[0] for address in running.readers)
            self.assertEqual(probe[0], 'readers=' + ','.join(readers))
            self.assertEqual(probe[1:], [f'{t}=open' for t in running.readers] + [f'{t}=closed' for t in forbidden])
            self.assertIn('reader1', running.compose('ps', '--services', '--status', 'running'))
        self.assertEqual(owned_leftovers(project), [])

    def test_interrupted_start_leaves_nothing(self):
        directory = self.directory('interrupt')
        code = '''
import sys
sys.path.insert(0, sys.argv[1])
import fleet

class InterruptibleFleet(fleet.Fleet):
    def _mine(self):
        (self.directory / 'mining').touch()
        super()._mine()

with InterruptibleFleet(sys.argv[2], tip=400):
    pass
'''
        child = subprocess.Popen([sys.executable, '-B', '-c', code, str(Path(fleet.__file__).parent), str(directory)],
                                 stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        # Interrupt once the node container exists, while the chain is mined.
        deadline = time.monotonic() + 120
        try:
            while time.monotonic() < deadline and child.poll() is None:
                if (directory / 'mining').exists():
                    break
                time.sleep(0.2)
            self.assertTrue((directory / 'mining').exists())
            project = json.loads((directory / 'state.json').read_text())['project']
            self.assertTrue(owned_leftovers(project))
            self.assertIsNone(child.poll())
            child.send_signal(signal.SIGTERM)
            output = child.communicate(timeout=300)[0].decode(errors='replace')
        finally:
            if child.poll() is None:
                child.terminate()
                child.wait(timeout=300)
        self.assertNotEqual(child.returncode, 0)
        self.assertIn('fleet interrupted', output)
        self.assertEqual(owned_leftovers(project), [])
        self.assertFalse((directory / 'secrets').exists())


if __name__ == '__main__':
    unittest.main()
