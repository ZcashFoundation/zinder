"""Run two private light-wallet readers and a PostgreSQL writer on an isolated Regtest chain."""
from contextlib import suppress
import importlib.util
import ipaddress
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import tomllib
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))
_spec = importlib.util.spec_from_file_location('regtest_fixture', ROOT / 'scripts/regtest-fixture.py')
fixture = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(fixture)

ZINDER_IMAGE = 'ghcr.io/zcashfoundation/zinder@sha256:535509445cacfe147d9a5d7223bbf7f0e61b9297b6856a37588876bcfa2cc58a'
ZINDER_VERSION = 'v0.40.1'
ZINDER_COMMIT = 'dd5747e0bfe677c2a8966a5b3d7f47cd534847a6'
POSTGRES_IMAGE = 'postgres@sha256:e742a2668255221388004f3a42b6150a2103f5054ab3a4a93ae9e4f01e551c35'
NODE_IMAGE = fixture.NODE_IMAGE
NODE_CONFIG = ROOT / 'deploy/zebra/regtest.toml'
GATEWAY_PROFILE = ROOT / 'deploy/profiles/ohttp-gateway.env'
MINER_ADDRESS = fixture.MINER_ADDRESS

SUBNET_POOL = '10.252.0.0/16'
COMMAND_TIMEOUT = 120
OWNER_LABEL = 'io.zinder.fixture.owner'
READERS = ('reader1', 'reader2')
READERS_ALIAS = 'readers'
COMPAT_PORT = 9067
READER_OPS_PORT = 9108
WRITER_OPS_PORT = 9105
NODE_RPC_PORT = 39232
NOFILE = 65536
SEGMENTS = '/var/lib/zinder-segments'
DATA_DIR = '/var/lib/zinder'
SECRETS_DIR = '/run/fleet'
READ_URL_FILE = '/run/zinder/read.url'
WRITE_URL_FILE = '/run/zinder/write.url'
WRITER_ROLE, READER_ROLE, ADMIN_ROLE = 'zinder_writer', 'zinder_reader', 'fleet_admin'
DATABASE = 'zinder'

# The profile settings that name addresses of one deployment. Every other
# setting in the profile reaches the readers unchanged.
PROFILE_LISTEN = 'ZINDER_COMPAT__LISTEN_ADDR'
PROFILE_TRUSTED = 'ZINDER_COMPAT__RANGE_ADMISSION__TRUSTED_AGGREGATOR_CIDRS'

# Static addresses in each /28: dynamic allocation stays in the lower /29, so
# Docker never hands the gateway's address to another container.
CORE_HOSTS = dict(node=9, postgres=10, writer=11, reader1=12, reader2=13)
BACKEND_HOSTS = dict(reader1=9, reader2=10, gateway=11)

INIT_SQL = f'''\\set ON_ERROR_STOP on
\\set writer_password `cat {SECRETS_DIR}/writer-password`
\\set reader_password `cat {SECRETS_DIR}/reader-password`
CREATE ROLE {WRITER_ROLE} LOGIN PASSWORD :'writer_password';
CREATE ROLE {READER_ROLE} LOGIN PASSWORD :'reader_password';
ALTER DATABASE {DATABASE} OWNER TO {WRITER_ROLE};
REVOKE ALL ON DATABASE {DATABASE} FROM PUBLIC;
GRANT CONNECT ON DATABASE {DATABASE} TO {READER_ROLE};
ALTER ROLE {READER_ROLE} SET default_transaction_read_only = on;
ALTER ROLE {READER_ROLE} SET statement_timeout = '15s';
ALTER DEFAULT PRIVILEGES FOR ROLE {WRITER_ROLE} GRANT USAGE ON SCHEMAS TO {READER_ROLE};
ALTER DEFAULT PRIVILEGES FOR ROLE {WRITER_ROLE} GRANT SELECT ON TABLES TO {READER_ROLE};
ALTER DEFAULT PRIVILEGES FOR ROLE {WRITER_ROLE} GRANT SELECT ON SEQUENCES TO {READER_ROLE};
'''


def run(*args, timeout=COMMAND_TIMEOUT, stdin_bytes=None):
    return fixture.run(*args, timeout=timeout, stdin_bytes=stdin_bytes)


def read_profile(path=GATEWAY_PROFILE):
    """Return the profile's settings in file order, refusing duplicates."""
    settings = {}
    for line in Path(path).read_text().splitlines():
        line = line.strip()
        if not line or line.startswith('#'):
            continue
        key, separator, setting = line.partition('=')
        if not separator or not key.startswith('ZINDER_') or key in settings:
            raise ValueError(f'unexpected gateway profile line: {key}')
        settings[key] = setting
    for required in (PROFILE_LISTEN, PROFILE_TRUSTED):
        if required not in settings:
            raise ValueError(f'gateway profile no longer sets {required}')
    return settings


def apply_profile(profile, listen, gateway_ip):
    applied = dict(profile)
    applied[PROFILE_LISTEN] = f'{listen}:{COMPAT_PORT}'
    applied[PROFILE_TRUSTED] = f'{gateway_ip}/32'
    return applied


def layout(core_subnet, backend_subnet):
    """Assign every static address from the two /28 subnets."""
    core, backend = ipaddress.ip_network(core_subnet), ipaddress.ip_network(backend_subnet)
    for net in (core, backend):
        if net.version != 4 or net.prefixlen != 28:
            raise ValueError('fleet networks must be IPv4 /28 subnets')
    def dynamic(net):
        return str(next(net.subnets(new_prefix=29)))

    return dict(
        core=dict(subnet=str(core), ip_range=dynamic(core),
                  hosts={name: str(core[offset]) for name, offset in CORE_HOSTS.items()}),
        backend=dict(subnet=str(backend), ip_range=dynamic(backend),
                     hosts={name: str(backend[offset]) for name, offset in BACKEND_HOSTS.items()}))


def zinder_common(node_host):
    return {
        'ZINDER_NETWORK__NAME': 'zcash-regtest',
        'ZINDER_NODE__JSON_RPC_ADDR': f'http://{node_host}:{NODE_RPC_PORT}',
        'ZINDER_NODE__AUTH__METHOD': 'none',
        'ZINDER_STORAGE__ENGINE': 'postgres',
        'ZINDER_STORAGE__DATA_DIR': DATA_DIR,
        'ZINDER_STORAGE__POSTGRES__SSL_MODE': 'disable',
        'ZINDER_STORAGE__SEGMENT_STORE__BACKEND': 'fs',
        'ZINDER_STORAGE__SEGMENT_STORE__PATH': SEGMENTS,
    }


def zinder_service(command, environment, ops):
    return dict(
        image=ZINDER_IMAGE, pull_policy='never', restart='no', command=command,
        environment=environment, cap_drop=['ALL'], security_opt=['no-new-privileges:true'],
        ulimits={'nofile': {'soft': NOFILE, 'hard': NOFILE}}, stop_grace_period='10s',
        healthcheck={'test': ['CMD', '/usr/local/bin/zinder', 'healthcheck', '--ready', '--addr', ops],
                     'interval': '2s', 'timeout': '5s', 'retries': 3, 'start_period': '5s'})


def compose_model(project, owner, net, files, profile):
    """Build the Compose model. `files` maps secret and config names to host paths."""
    core, backend = net['core']['hosts'], net['backend']['hosts']
    gateway_ip = backend['gateway']

    def bind(name, target):
        return {'type': 'bind', 'source': str(files[name]), 'target': target, 'read_only': True}

    def segments(read_only):
        return dict(type='volume', source='segments', target=SEGMENTS, read_only=read_only, volume={'nocopy': True})

    services = {
        'init': dict(
            image=NODE_IMAGE, pull_policy='never', restart='no', user='0:0', network_mode='none',
            entrypoint=['sh', '-c', f'chown 10001:10001 {SEGMENTS} {DATA_DIR} && chmod 0750 {SEGMENTS} {DATA_DIR}'],
            volumes=[segments(False), {'type': 'volume', 'source': 'writer-data', 'target': DATA_DIR,
                                       'volume': {'nocopy': True}}]),
        'node': dict(
            image=NODE_IMAGE, pull_policy='never', restart='no',
            networks={'core': {'ipv4_address': core['node']}},
            environment={'CONFIG_FILE_PATH': '/etc/zebrad/zebrad.toml',
                         'ZEBRA_RPC__LISTEN_ADDR': f"{core['node']}:{NODE_RPC_PORT}",
                         'ZEBRA_NETWORK__LISTEN_ADDR': '127.0.0.1:18233',
                         'ZEBRA_RPC__ENABLE_COOKIE_AUTH': 'false',
                         'ZEBRA_MINING__MINER_ADDRESS': MINER_ADDRESS},
            volumes=[bind('zebra', '/etc/zebrad/zebrad.toml'), 'node-state:/home/zebra/.cache/zebra']),
        'postgres': dict(
            image=POSTGRES_IMAGE, pull_policy='never', restart='no',
            networks={'core': {'ipv4_address': core['postgres']}},
            environment={'POSTGRES_USER': ADMIN_ROLE, 'POSTGRES_DB': DATABASE,
                         'POSTGRES_PASSWORD_FILE': f'{SECRETS_DIR}/admin-password'},
            volumes=[bind('admin-password', f'{SECRETS_DIR}/admin-password'),
                     bind('writer-password', f'{SECRETS_DIR}/writer-password'),
                     bind('reader-password', f'{SECRETS_DIR}/reader-password'),
                     bind('init-sql', '/docker-entrypoint-initdb.d/10-fleet-roles.sql'),
                     'pg-data:/var/lib/postgresql'],
            healthcheck={'test': ['CMD', 'pg_isready', '-h', '127.0.0.1', '-U', ADMIN_ROLE, '-d', DATABASE],
                         'interval': '1s', 'timeout': '5s', 'retries': 60}),
    }
    writer_ops = f"{core['writer']}:{WRITER_OPS_PORT}"
    writer = zinder_service(['index', '--preset', 'light-wallet'], dict(
        zinder_common(core['node']), ZINDER_STORAGE__POSTGRES__WRITE_URL_PATH=WRITE_URL_FILE,
        ZINDER_OPS__LISTEN_ADDR=writer_ops), writer_ops)
    writer.update(networks={'core': {'ipv4_address': core['writer']}},
                  volumes=[segments(False), 'writer-data:' + DATA_DIR, bind('write-url', WRITE_URL_FILE)],
                  depends_on={'init': {'condition': 'service_completed_successfully'},
                              'postgres': {'condition': 'service_healthy'}})
    services['writer'] = writer
    for name in READERS:
        ops = f'{core[name]}:{READER_OPS_PORT}'
        environment = dict(zinder_common(core['node']), ZINDER_STORAGE__POSTGRES__READ_URL_PATH=READ_URL_FILE,
                           ZINDER_OPS__LISTEN_ADDR=ops, ZINDER_COMPAT__STALE_TIP_LIMIT_MS='0',
                           ZINDER_COMPAT__PING_VERY_INSECURE='true')
        environment.update(apply_profile(profile, backend[name], gateway_ip))
        reader = zinder_service(['serve', '--readers-only', '--preset', 'light-wallet'], environment, ops)
        reader.update(
            read_only=True, tmpfs=[f'{DATA_DIR}:uid=10001,gid=10001,mode=0700', '/tmp:mode=1777'],
            networks={'core': {'ipv4_address': core[name]},
                      'backend': {'ipv4_address': backend[name], 'aliases': [READERS_ALIAS]}},
            volumes=[segments(True), bind('read-url', READ_URL_FILE)],
            depends_on={'postgres': {'condition': 'service_healthy'}})
        services[name] = reader
    networks = {key: {'internal': True, 'enable_ipv6': False,
                      'ipam': {'config': [{'subnet': net[key]['subnet'], 'ip_range': net[key]['ip_range']}]}}
                for key in ('core', 'backend')}
    volumes = {name: {} for name in ('segments', 'writer-data', 'node-state', 'pg-data')}
    model = dict(name=project, services=services, networks=networks, volumes=volumes)
    for section in ('services', 'networks', 'volumes'):
        for resource in model[section].values():
            resource.setdefault('labels', {})[OWNER_LABEL] = owner
    return model


class MiningFailed(subprocess.CalledProcessError):
    """Expose the script and status only. Node error responses can echo payloads."""


class Fleet:
    """Own one disposable fleet in `directory`, which must not exist yet."""

    def __init__(self, directory, *, tip=1100, timeout=300):
        if type(tip) is not int or tip < 10:
            raise ValueError('tip must be an integer of at least 10')
        self.directory = Path(directory).resolve()
        self.tip = tip
        self.timeout = timeout
        self.project = 'zinder-fleet-' + secrets.token_hex(5)
        self.owner = secrets.token_hex(16)
        self.network = self.gateway_ip = self.node = None
        self.readers, self.ops, self.receipt = [], [], None
        self._secrets, self._passwords, self._layout, self._model = [], [], None, None
        self._started = self._closed = False
        self._previous_sigterm = None

    def __enter__(self):
        if self.directory.exists():
            raise FileExistsError(f'{self.directory} exists; choose a fresh fleet directory')
        self._preflight()
        self._trap_sigterm()
        try:
            self.directory.mkdir(parents=True, mode=0o700)
            self._start()
        except BaseException:
            self.close()
            raise
        return self

    def __exit__(self, kind, error, traceback):
        self.close()

    def compose(self, *args, timeout=300):
        """Run `docker compose` against this fleet's project and return its output."""
        if not self._started:
            raise RuntimeError('the fleet has not written its Compose model')
        return run('docker', 'compose', '-p', self.project, '-f', str(self.directory / 'compose.json'), *args,
                   timeout=timeout)

    def _request(self, method, params, timeout):
        payload = json.dumps(dict(jsonrpc='2.0', id=1, method=method, params=list(params))).encode()
        request = urllib.request.Request(self.node, data=payload, headers={'Content-Type': 'application/json'})
        with HTTP.open(request, timeout=timeout) as response:
            return json.load(response)

    def rpc(self, method, params=(), timeout=60):
        answer = self._request(method, params, timeout)
        if answer.get('error'):
            raise RuntimeError(f'node {method} failed with code {answer["error"].get("code")}')
        return answer['result']

    def rpc_error(self, method, params):
        error = self._request(method, params, 60).get('error')
        if not error:
            raise RuntimeError(f'node {method} unexpectedly succeeded')
        return error

    def close(self):
        """Remove every resource of this fleet; safe to call more than once."""
        if self._closed:
            return
        try:
            if self._started:
                fixture.verify_owner(dict(project=self.project, owner=self.owner), timeout=COMMAND_TIMEOUT)
                self.compose('down', '-v', '--remove-orphans', '--timeout', '10')
            leftovers = self._owned_resources()
            if leftovers:
                raise RuntimeError('fleet resources remain after teardown')
            self._closed = True
        finally:
            for path in self._secrets:
                with suppress(FileNotFoundError):
                    path.unlink()
            with suppress(FileNotFoundError, OSError):
                (self.directory / 'secrets').rmdir()
            self._restore_sigterm()

    def _preflight(self):
        if not fixture.direct_bridge_access():
            raise RuntimeError('the fleet needs native Linux Docker bridges; Docker Desktop is not supported')
        for command in ('bash', 'curl', 'jq', 'ip'):
            if not shutil.which(command):
                raise RuntimeError(f'the fleet needs {command} on PATH')
        for reference in (ZINDER_IMAGE, POSTGRES_IMAGE, NODE_IMAGE):
            try:
                run('docker', 'image', 'inspect', '--format', '{{.Id}}', reference)
            except subprocess.CalledProcessError as error:
                raise RuntimeError(f'pinned image is not available locally: {reference}') from error
        labels = json.loads(run('docker', 'image', 'inspect', '--format', '{{json .Config.Labels}}', ZINDER_IMAGE))
        if (labels.get('org.opencontainers.image.revision'), labels.get('org.opencontainers.image.version')) != (
                ZINDER_COMMIT, ZINDER_VERSION):
            raise RuntimeError('the Zinder image does not carry the pinned release labels')

    def _trap_sigterm(self):
        if threading.current_thread() is threading.main_thread():
            self._previous_sigterm = signal.signal(signal.SIGTERM, lambda *_: sys.exit('fleet interrupted'))

    def _restore_sigterm(self):
        if self._previous_sigterm is not None:
            signal.signal(signal.SIGTERM, self._previous_sigterm)
            self._previous_sigterm = None

    def _secret(self, name, content):
        path = self.directory / 'secrets' / name
        path.parent.mkdir(mode=0o700, exist_ok=True)
        self._secrets.append(path)
        path.write_text(content)
        # The container users differ from the host user; the parent stays 0700.
        path.chmod(0o644)
        return path

    def _write_model(self):
        core_subnet, backend_subnet = fixture.fixture_subnets(SUBNET_POOL, True, timeout=COMMAND_TIMEOUT)
        self._layout = net = layout(core_subnet, backend_subnet)
        passwords = {name: secrets.token_hex(24) for name in ('admin', 'writer', 'reader')}
        host = net['core']['hosts']['postgres']
        files = {name + '-password': self._secret(name + '-password', passwords[name] + '\n')
                 for name in passwords}
        files['write-url'] = self._secret(
            'write.url', f"postgres://{WRITER_ROLE}:{passwords['writer']}@{host}:5432/{DATABASE}\n")
        files['read-url'] = self._secret(
            'read.url', f"postgres://{READER_ROLE}:{passwords['reader']}@{host}:5432/{DATABASE}\n")
        files['init-sql'] = self.directory / 'init-roles.sql'
        files['init-sql'].write_text(INIT_SQL)
        files['init-sql'].chmod(0o644)
        files['zebra'] = self.directory / 'zebra.toml'
        files['zebra'].write_bytes(NODE_CONFIG.read_bytes())
        files['zebra'].chmod(0o644)
        self._passwords = list(passwords.values())
        self._model = compose_model(self.project, self.owner, net, files, read_profile())
        fixture.write(self.directory / 'compose.json', self._model)
        fixture.write(self.directory / 'state.json', dict(project=self.project, owner=self.owner))
        self._started = True
        backend = net['backend']['hosts']
        self.gateway_ip = backend['gateway']
        self.readers = [f'{backend[name]}:{COMPAT_PORT}' for name in READERS]
        self.ops = [f"http://{net['core']['hosts'][name]}:{READER_OPS_PORT}" for name in READERS]
        self.node = f"http://{net['core']['hosts']['node']}:{NODE_RPC_PORT}"

    def _start(self):
        self._write_model()
        self.compose('up', '-d', 'node')
        fixture.wait(lambda: self.rpc('getblockcount', timeout=5), lambda height: height == 0, self.timeout)
        self._mine()
        self._start_storage()

    def _mine(self, *, timeout=1200):
        script = fixture.mining_script()
        argv = ('bash', '-s', '--', self.node, str(self.tip))
        miner = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                 env=dict(os.environ, NO_PROXY='*', no_proxy='*'), start_new_session=True)
        try:
            miner.communicate(script, timeout=timeout)
        except BaseException:
            # Kill the whole session before reaping the leader, whose pid keeps the group id reserved.
            with suppress(ProcessLookupError):
                os.killpg(miner.pid, signal.SIGKILL)
            miner.wait()
            raise
        if miner.returncode:
            raise MiningFailed(miner.returncode, fixture.MINING_SCRIPT.name)

    def _start_storage(self):
        chain = self._verify_chain()
        self.compose('up', '-d', '--wait', '--wait-timeout', str(self.timeout), 'postgres')
        self.compose('up', '-d', 'writer')
        writer_ops = f"http://{self._layout['core']['hosts']['writer']}:{WRITER_OPS_PORT}"
        writer_ready = self._wait_ready(writer_ops, 'writer')
        self.compose('up', '-d', *READERS)
        self.network = self._network_name('backend')
        readiness = [self._wait_ready(url, name) for url, name in zip(self.ops, READERS)]
        health = [self._verify_health(url, name) for url, name in zip(self.ops, READERS)]
        if self.rpc('getblockcount') != self.tip:
            raise RuntimeError('the node tip moved while the fleet started')
        self.receipt = self._build_receipt(chain, writer_ready, readiness, health)
        fixture.write(self.directory / 'receipt.json', self.receipt)

    def _verify_chain(self):
        tip = self.rpc('getblockcount')
        if tip != self.tip:
            raise RuntimeError(f'node reached height {tip}, expected {self.tip}')
        chain = self.rpc('getblockchaininfo')
        expected = tomllib.loads(NODE_CONFIG.read_text())['network']['testnet_parameters']['activation_heights']
        observed = {upgrade['name']: upgrade['activationheight'] for upgrade in chain['upgrades'].values()}
        if chain['chain'] != 'test' or observed != expected:
            raise RuntimeError(f'node schedule differs from {NODE_CONFIG.name}: {observed}')
        if self.rpc('getpeerinfo'):
            raise RuntimeError('the isolated node has peer connections')
        return dict(tip=tip, chain=chain['chain'], activation_heights=observed,
                    activation_schedule_sha256=fixture.digest(NODE_CONFIG), peer_count=0)

    def _wait_ready(self, url, name):
        def probe():
            state = self.compose('ps', '-a', '--format', '{{.State}}', name, timeout=30)
            if state and state != 'running':
                raise subprocess.SubprocessError(f'{name} stopped while starting ({state})')
            try:
                with HTTP.open(url + '/readyz', timeout=5) as reply:
                    return json.load(reply)
            except urllib.error.HTTPError as error:
                with error:
                    raise RuntimeError(f'{name} /readyz answered HTTP {error.code}') from None

        try:
            return fixture.wait(probe, lambda ready: ready.get('status') == 'ready'
                                and ready.get('current_height') == self.tip, self.timeout)
        except RuntimeError as error:
            raise RuntimeError(f'{name} did not become ready at height {self.tip}: {error}') from error

    def _verify_health(self, url, name):
        with HTTP.open(url + '/healthz', timeout=5) as reply:
            health = json.load(reply)
        expected = dict(status='alive', mode='serve', preset='light-wallet', network='zcash-regtest',
                        version=ZINDER_VERSION.removeprefix('v'), git_commit=ZINDER_COMMIT)
        observed = {key: health.get(key) for key in expected}
        if observed != expected:
            raise RuntimeError(f'{name} reports {observed}, expected {expected}')
        return health

    def _owned_resources(self):
        found = {}
        for kind, listing in (('container', ('ps', '-aq')), ('network', ('network', 'ls', '-q')),
                              ('volume', ('volume', 'ls', '-q'))):
            for identifier in run('docker', *listing, '--filter',
                                  'label=com.docker.compose.project=' + self.project).split():
                found[f'{kind}:{identifier[:12]}'] = kind
        return found

    def _network_name(self, key):
        names = run('docker', 'network', 'ls', '--format', '{{.Name}}',
                    '--filter', 'label=com.docker.compose.project=' + self.project,
                    '--filter', 'label=com.docker.compose.network=' + key,
                    '--filter', f'label={OWNER_LABEL}={self.owner}').split()
        if len(names) != 1:
            raise RuntimeError(f'expected one owned {key} network')
        return names[0]

    def _containers(self):
        identifiers = run('docker', 'ps', '-q', '--filter', 'label=com.docker.compose.project=' + self.project,
                          '--filter', f'label={OWNER_LABEL}={self.owner}').split()
        inspected = json.loads(run('docker', 'container', 'inspect', *identifiers)) if identifiers else []
        return {c['Config']['Labels']['com.docker.compose.service']: c for c in inspected}

    def _verify_isolation(self, containers):
        networks = {}
        for key in ('core', 'backend'):
            name = self._network_name(key)
            network = json.loads(run('docker', 'network', 'inspect', name))[0]
            if not network['Internal'] or network['EnableIPv6']:
                raise RuntimeError(f'{key} network has external routing')
            members = sorted(c['Config']['Labels']['com.docker.compose.service'] for c in containers.values()
                             if name in c['NetworkSettings']['Networks'])
            if len(members) != len(network['Containers']):
                raise RuntimeError(f'{key} network has an unexpected container')
            networks[key] = dict(internal=True, members=members)
        if networks['backend']['members'] != sorted(READERS):
            raise RuntimeError('the backend network holds more than the readers')
        published = sorted(service for service, c in containers.items()
                           if any((c['NetworkSettings'].get('Ports') or {}).values()))
        if published:
            raise RuntimeError(f'fleet services publish host ports: {published}')
        routes = run('docker', 'exec', containers['node']['Id'], 'cat', '/proc/net/route')
        if any(line.split()[1] == '00000000' for line in routes.splitlines()[1:]):
            raise RuntimeError('the node has a default IPv4 route')
        return dict(networks=networks, published_ports=[], node_default_route=False, node_peer_count=0)

    def _verify_listeners(self):
        """Check both sides of each reader's network boundary."""
        controls = {}
        for name, address in zip(READERS, self.readers, strict=True):
            host, port = address.rsplit(':', 1)
            with socket.create_connection((host, int(port)), timeout=5):
                pass
            core = self._layout['core']['hosts'][name]
            for label, target in [('core_compat', (core, COMPAT_PORT)), ('backend_ops', (host, READER_OPS_PORT))]:
                try:
                    with socket.create_connection(target, timeout=5):
                        raise RuntimeError(f'{name} accepted an unexpected {label} connection')
                except ConnectionRefusedError:
                    pass
            controls[name] = dict(backend_compat='accepts', core_compat='refused', backend_ops='refused')
        return controls

    def _verify_reader_boundary(self, containers):
        boundary = {}
        for name in READERS:
            container = containers[name]
            environment = dict(entry.split('=', 1) for entry in container['Config']['Env'])
            mounts = {mount['Destination']: mount for mount in container['Mounts']}
            if any('WRITE_URL' in key or 'BEARER_TOKEN' in key or 'INGEST_CONTROL' in key for key in environment):
                raise RuntimeError(f'{name} carries writer or control settings')
            if WRITE_URL_FILE in mounts or any('token' in target for target in mounts):
                raise RuntimeError(f'{name} mounts a producer secret')
            if mounts[SEGMENTS]['RW'] or not container['HostConfig']['ReadonlyRootfs']:
                raise RuntimeError(f'{name} can write the shared segments or its root filesystem')
            nofile = {u['Name']: (u['Soft'], u['Hard']) for u in container['HostConfig']['Ulimits'] or []}
            if min(nofile.get('nofile', (0, 0))) < NOFILE:
                raise RuntimeError(f'{name} has a lower open-file limit')
            host = self._layout['backend']['hosts'][name]
            applied = apply_profile(read_profile(), host, self.gateway_ip)
            if not applied.items() <= environment.items():
                raise RuntimeError(f'{name} does not run with the gateway profile')
            boundary[name] = dict(segments_read_only=True, root_read_only=True, producer_secrets=False,
                                  nofile=list(nofile['nofile']), gateway_profile_verified=True)
        writer = containers['writer']
        writer_nofile = {u['Name']: (u['Soft'], u['Hard']) for u in writer['HostConfig']['Ulimits'] or []}
        if min(writer_nofile.get('nofile', (0, 0))) < NOFILE:
            raise RuntimeError('the writer has a lower open-file limit')
        return boundary, list(writer_nofile['nofile'])

    def _postgres_facts(self, containers):
        query = ('SELECT current_setting(\'server_version\'), r.rolsuper, '
                 'array_to_string(r.rolconfig, \',\') FROM pg_roles r WHERE r.rolname = \'' + READER_ROLE + '\'')
        version, superuser, config = run('docker', 'exec', containers['postgres']['Id'], 'psql', '-U', ADMIN_ROLE,
                                         '-d', DATABASE, '-tAF', '|', '-c', query).split('|')
        if 'default_transaction_read_only=on' not in config or superuser != 'f':
            raise RuntimeError('the reader role is not read-only')
        return dict(server_version=version, ssl_mode='disable', writer_role=WRITER_ROLE, reader_role=READER_ROLE,
                    reader_role_settings=config.split(','), separate_urls=True)

    def _build_receipt(self, chain, writer_ready, readiness, health):
        containers = self._containers()
        isolation = self._verify_isolation(containers)
        listeners = self._verify_listeners()
        boundary, writer_nofile = self._verify_reader_boundary(containers)
        profile = read_profile()
        receipt = dict(
            schema_version=1, network='zcash-regtest',
            checked_at=time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
            images=dict(zinder=ZINDER_IMAGE, zinder_version=ZINDER_VERSION, zinder_commit=ZINDER_COMMIT,
                        postgres=POSTGRES_IMAGE, node=NODE_IMAGE),
            node=chain,
            topology=dict(readers=len(READERS), writer_nofile=writer_nofile,
                          trusted_gateway_prefix_length=32),
            storage=dict(engine='postgres', segment_store='fs', postgres=self._postgres_facts(containers)),
            gateway_profile=dict(path=str(GATEWAY_PROFILE.relative_to(ROOT)), sha256=fixture.digest(GATEWAY_PROFILE),
                                 replaced=[PROFILE_LISTEN, PROFILE_TRUSTED],
                                 unchanged=sorted(set(profile) - {PROFILE_LISTEN, PROFILE_TRUSTED})),
            ready_heights={name: row['current_height'] for name, row in
                           zip(('writer', *READERS), (writer_ready, *readiness), strict=True)},
            health={name: {key: h.get(key) for key in ('status', 'mode', 'preset', 'network', 'version',
                                                      'git_commit', 'capabilities')}
                    for name, h in zip(READERS, health)},
            isolation=isolation, listener_controls=listeners, reader_boundary=boundary,
            fixture_differences=[
                'PostgreSQL runs on one container without TLS or a read replica',
                'settled segments use a shared read-only filesystem volume instead of object storage',
                'readers set ZINDER_COMPAT__STALE_TIP_LIMIT_MS=0 because Regtest mines only on request',
                'the isolated readers enable Ping for delayed unary calls',
            ])
        text = json.dumps(receipt)
        if any(password in text for password in self._passwords) or self.gateway_ip in text:
            raise RuntimeError('the receipt would expose a fleet secret or gateway address')
        return receipt
