"""One disposable external relay, gateway, and replicated replay store."""

import ipaddress
import json
import os
import secrets
import shutil

from prometheus_client.parser import text_string_to_metric_families

import probe
from blocks import SERVICE, decode, direct
from probe import CheckFailed, require
from fleet import COMMAND_TIMEOUT, COMPAT_PORT, HTTP, OWNER_LABEL, READERS_ALIAS, fixture, verify_removed

REDIS = 'redis@sha256:e7723ff73d963f5cc6d9c4643ea3d989527a402a319239054e9472a7fb9219a2'
RUNTIME = 'debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0'
READS = (
    'GetLatestBlock GetBlock GetBlockNullifiers GetBlockRange GetBlockRangeNullifiers '
    'GetTransaction GetTaddressTxids GetTaddressTransactions GetTaddressBalance '
    'GetTaddressBalanceStream GetMempoolTx GetMempoolStream GetTreeState GetLatestTreeState '
    'GetSubtreeRoots GetAddressUtxos GetAddressUtxosStream GetLightdInfo GetStandardFee Ping'
).split()
HEDGE_MS = 150
WAIT_REPLICAS = 1
WAIT_MS = 100
SEALED_TARGET = 256 << 20
RANGE_IDLE_NS = 20 * 10**9
RANGE_TOTAL_NS = 80 * 10**9
# Include the relay round trip in the client's target for a send.
SEND_TOTAL_NS = 80 * 10**9
RELAY_PORT = 8081
RELAY_HEADERS = {'content-type', 'content-length', 'host', 'user-agent', 'x-relay-secret',
                 'x-request-id', 'accept'}


def settings(directory, pool):
    secret = secrets.token_hex(32)
    (directory / 'relay_secrets').write_text('local=' + secret + '\n')
    (directory / 'hpke_keys').write_text('1:' + secrets.token_hex(32) + '\n')
    (directory / 'configs_signing_seed').write_text(secrets.token_hex(32) + '\n')
    routes = [f'POST /{SERVICE}/{name}' for name in READS]
    (directory / 'gateway.toml').write_text('''schema = 1
gateway_hosts = ["ohttp-gateway.example"]
[secrets]
relay_secrets = { file = "/gw/relay_secrets" }
hpke_keys = { file = "/gw/hpke_keys" }
configs_signing_seed = { file = "/gw/configs_signing_seed" }
[settings]
relay_secrets = { secret = "relay_secrets" }
hpke_keys = { secret = "hpke_keys" }
configs_signing_seed_hex = { secret = "configs_signing_seed" }
log_outer_header_names = true
''' + f'''lwd_hedge_delay_ms = {HEDGE_MS}
[hosts.lwd]
read_routes = {json.dumps(routes)}
''')
    (directory / 'host.toml').write_text(f'''schema = 1
[settings]
network = "regtest"
lwd_addr = "{READERS_ALIAS}:{COMPAT_PORT}"
lwd_endpoints = "{READERS_ALIAS}:{COMPAT_PORT}"
lwd_connection_pool = {json.dumps(pool)}
redis_url = "redis://127.0.0.1:6379/0"
redis_security_url = "redis://127.0.0.1:6379/1"
replay_write_wait_replicas = {WAIT_REPLICAS}
replay_write_wait_ms = {WAIT_MS}
''')
    return secret


def composition(fleet, directory, binaries, secret, owner):
    def service(name, **kwargs):
        return dict(image=RUNTIME, user=f'{os.getuid()}:{os.getgid()}',
                    volumes=[f'{binaries / name}:/app:ro'], entrypoint=['/app'], **kwargs)

    def store(*flags, **kwargs):
        return dict(image=REDIS, user='10001:10001', tmpfs=['/data:uid=10001,gid=10001,mode=0700'],
                    entrypoint=['redis-server', '--bind', '127.0.0.1', '--save', '', '--appendonly', 'no',
                                '--repl-diskless-sync-delay', '0', *flags], **kwargs)

    # Both Redis processes bind only to the loopback of the gateway namespace.
    services = dict(
        cache=store(networks={'backend': {'ipv4_address': fleet.gateway_ip}, 'gateway': {}}),
        replica=store('--port', '6380', '--replicaof', '127.0.0.1', '6379', network_mode='service:cache'),
        gateway=service('zodl-ohttp-gateway', network_mode='service:cache',
                        command=['--config', '/gw/gateway.toml', '--host-config', '/gw/host.toml']),
        relay=service('ohttp-relay-simulator', networks=['gateway', 'wallet'],
                      environment={'GATEWAY_URL': 'http://cache:8080/gateway', 'RELAY_SECRET': secret,
                                   'NETWORK': 'regtest', 'RUST_LOG': 'warn'}),
        client=service('examples/zinder-probe', networks=['wallet'], logging={'driver': 'none'}))
    services['gateway']['volumes'].append(f'{directory}:/gw:ro')
    services['client']['entrypoint'] = ['sleep', 'infinity']
    labels = {OWNER_LABEL: owner}
    for service_config in services.values():
        service_config.update(cap_drop=['ALL'], security_opt=['no-new-privileges:true'], read_only=True,
                              pull_policy='never', labels=labels)
    networks = dict(wallet=dict(internal=True, labels=labels), gateway=dict(internal=True, labels=labels),
                    backend=dict(external=True, name=fleet.network))
    return dict(services=services, networks=networks)


def fetch(url):
    with HTTP.open(url, timeout=5) as response:
        return response.read().decode()


def relay_ready(url):
    with HTTP.open(url, timeout=5) as response:
        return response.status == 200 and not response.read(1)


def samples(url):
    return [sample for group in text_string_to_metric_families(fetch(url + '/metrics'))
            for sample in group.samples]


def count(values, name, **labels):
    return sum(s.value for s in values if s.name == name and labels.items() <= s.labels.items())


def range_idle_ns(result):
    """Include the wait for the first message and the authenticated stream end."""
    return max(result['first_ns'], result['max_gap_ns'], result['total_ns'] - result['last_ns'])


def check_relay_headers(logs, expected):
    """Compare every observed header name with the simulator's normal forwarding set."""
    observed = []
    for line in logs.splitlines():
        if 'outer_header_names' not in line:
            continue
        try:
            names = json.loads(line)['fields']['outer_header_names']
        except (ValueError, KeyError, TypeError):
            raise CheckFailed('malformed gateway header observation') from None
        require(isinstance(names, str), 'invalid gateway header names')
        observed.append(set(names.split(',')))
    require(expected and len(observed) == expected, 'missing gateway ingress observations')
    required = {'content-type', 'x-relay-secret', 'x-request-id'}
    require(all(required <= fields <= RELAY_HEADERS for fields in observed),
            'unexpected relay headers at gateway ingress')
    return dict(observed=len(observed), names=sorted(set.union(*observed)))


class Route:
    def __init__(self, fleet, binaries, *, pool=True):
        self.fleet, self.binaries, self.pool = fleet, binaries, pool
        self.project = 'zinder-ohttp-' + secrets.token_hex(6)
        self.owner = secrets.token_hex(16)
        self.directory = fleet.directory.parent / self.project
        self.gateway = f'http://{fleet.gateway_ip}:9090'
        self.calls = []

    def compose(self, *args):
        return fixture.run('docker', 'compose', '-p', self.project, '-f', self.directory / 'compose.json',
                           *args, timeout=COMMAND_TIMEOUT)

    def __enter__(self):
        self.directory.mkdir(mode=0o700)
        try:
            config = self.directory / 'config'
            config.mkdir(mode=0o700)
            secret = settings(config, self.pool)
            model = composition(self.fleet, config, self.binaries, secret, self.owner)
            fixture.write(self.directory / 'compose.json', model)
            self.compose('up', '-d', 'cache', 'replica')
            self.wait_replica(True)
            for db in ('0', '1'):
                require(self.compose('exec', '-T', 'cache', 'redis-cli', '-n', db, 'DBSIZE') == '0',
                        'gateway must start with an empty store')
            self.compose('up', '-d', '--no-deps', 'gateway', 'relay', 'client')
            addresses = self.compose('exec', '-T', 'gateway', 'getent', 'ahostsv4', READERS_ALIAS)
            require({line.split()[0] for line in addresses.splitlines()} ==
                    {peer.split(':')[0] for peer in self.fleet.readers}, 'gateway DNS differs from reader set')
            self.client = self.compose('ps', '-q', 'client')
            fixture.wait(lambda: fetch(self.gateway + '/health/live'), bool, 30)
            relay = self.compose('exec', '-T', 'client', 'getent', 'ahostsv4', 'relay')
            addresses = {line.split()[0] for line in relay.splitlines()}
            require(len(addresses) == 1, 'relay must resolve to one wallet address')
            url = f'http://{ipaddress.IPv4Address(addresses.pop())}:{RELAY_PORT}/health'
            fixture.wait(lambda: relay_ready(url), bool, 30)
            return self
        except BaseException:
            self.close()
            raise

    def close(self):
        if not self.directory.exists():
            return
        try:
            if (self.directory / 'compose.json').exists():
                fixture.verify_owner(dict(project=self.project, owner=self.owner), timeout=COMMAND_TIMEOUT)
                self.compose('down', '-v', '--remove-orphans', '--timeout', '3')
                verify_removed(self.project)
        finally:
            shutil.rmtree(self.directory)

    def __exit__(self, *_):
        self.close()

    def wait_replica(self, connected):
        def ready():
            response = self.compose('exec', '-T', 'cache', 'redis-cli', 'INFO', 'replication')
            if not connected:
                return 'connected_slaves:0' in response.splitlines()
            return ('state=online' in response and
                    self.compose('exec', '-T', 'cache', 'redis-cli', 'WAIT', '1', '500') == '1')
        fixture.wait(ready, bool, 20)

    def gateway_count(self, name, **labels):
        return count(samples(self.gateway), name, **labels)

    def reader_count(self, name, **labels):
        return sum(count(samples(url), name, **labels) for url in self.fleet.ops)

    def probe(self, requests, *, summary=False, on_message=None):
        return probe.run(self.client, requests, summary=summary, on_message=on_message)

    def call(self, method, body=b'', *, timeout='-', expected=0, on_message=None):
        results, replies = self.probe([(method, timeout, body)], on_message=on_message)
        result = results[0]
        self.calls.append(result)
        require('error' not in result, f"{method} transport failed ({result.get('error')})")
        require(result['status'] == expected, f"{method} ended with {result['status']}, expected {expected}")
        require(result['sealed_bytes'] < SEALED_TARGET, 'sealed response reached the qualification limit')
        if method == 'GetBlockRange' and not expected:
            require(range_idle_ns(result) < RANGE_IDLE_NS, 'range reached the client idle limit')
            require(result['total_ns'] < RANGE_TOTAL_NS, 'range reached the client total time limit')
        if method == 'SendTransaction' and not expected:
            require(result['total_ns'] < SEND_TOTAL_NS, 'send reached the client total time limit')
        return replies[0]

    def wait_tip(self, height):
        expected = bytes.fromhex(self.fleet.rpc('getblockhash', [height]))[::-1]

        def agrees():
            answers = [direct(reader, 'GetLatestBlock', b'') for reader in self.fleet.readers]
            answers.append(self.call('GetLatestBlock'))
            for payload, in answers:
                tip = decode('BlockID', payload)
                if (tip.height, tip.hash) != (height, expected):
                    return False
            return True

        fixture.wait(agrees, bool, 45)

    def ingress(self, *, expected=None):
        logs = self.compose('logs', '--no-log-prefix', '--no-color', 'gateway')
        return check_relay_headers(logs, len(self.calls) if expected is None else expected)

    def stop_control(self):
        self.call('GetLatestBlock')
        self.compose('stop', '--timeout', '2', 'relay')
        results, _ = self.probe([('GetLatestBlock', '-', b'')])
        require(results[0].get('error') == 'config_transport', 'expected relay connection failure')
        return results[0]['error']
