"""Build the pinned external relay tools and run the streaming client inside its container."""

import argparse
from pathlib import Path
import re
import shutil
import subprocess
import tarfile
import tempfile
import threading
import urllib.request

from fleet import ROOT, fixture

SCRATCH = ROOT / '.tmp/ohttp'
REVISION = 'ecf9134b2db8178837fa82f246833d2191b82219'
ARCHIVE_SHA256 = '0fd78c1a9d0d75bd13b4759873d8035fca68076c91d1d6dc92fe56bf51120588'
OBSERVATIONS = ('start_ns', 'head_ns', 'first_ns', 'last_ns', 'max_gap_ns', 'total_ns',
                'sealed_bytes', 'grpc_bytes', 'messages')
PROBE_ERRORS = frozenset((
    'bad_frame bad_grpc_status bad_identity bad_pushback bhttp client_setup config_invalid '
    'config_media config_status config_too_large config_transport connect content_type decode '
    'encode output input message_too_large missing_end no_grpc_status not_response not_sent open '
    'outer_media panic request_too_large seal timeout too_large transport truncated '
    'truncated_frame').split())


def known_failure(category):
    return category in PROBE_ERRORS or re.fullmatch(r'(?:outer|http)_[1-5][0-9]{2}', category)


class CheckFailed(RuntimeError):
    """A served answer, node fact, or transport outcome failed a check."""


def require(condition, reason):
    if not condition:
        raise CheckFailed(reason)


def build(scratch=SCRATCH):
    """Use each upstream lockfile and keep its packages outside the Zinder workspace."""
    scratch.mkdir(mode=0o700, parents=True, exist_ok=True)
    archive = scratch / f'zodl-ohttp-{REVISION}.tar.gz'
    target = scratch / 'external-target'
    with tempfile.TemporaryDirectory(dir=scratch) as root:
        if not archive.exists():
            url = f'https://codeload.github.com/zodl-inc/zodl-ohttp/tar.gz/{REVISION}'
            partial = Path(root) / 'source.tar.gz'
            with urllib.request.urlopen(url, timeout=60) as response, partial.open('wb') as out:
                shutil.copyfileobj(response, out)
            require(fixture.digest(partial) == ARCHIVE_SHA256, 'unexpected gateway archive')
            partial.replace(archive)
        else:
            require(fixture.digest(archive) == ARCHIVE_SHA256, 'unexpected cached gateway archive')
        with tarfile.open(archive, mode='r:gz') as package:
            package.extractall(root, filter='data')
        for component in ('gateway', 'relay-simulator', 'client'):
            project = Path(root) / f'zodl-ohttp-{REVISION}' / component
            manifest = project / 'Cargo.toml'
            with manifest.open('a') as out:
                out.write('\n[workspace]\n')
            args = ['--release', '--locked', '--manifest-path', manifest, '--target-dir', target]
            if component == 'client':
                # The client's lockfile includes the gateway encoder used by the chunk tests.
                (project / 'examples').mkdir(exist_ok=True)
                shutil.copyfile(Path(__file__).with_name('probe.rs'), project / 'examples/zinder-probe.rs')
                args.extend(['--features', 'reqwest/blocking', '--example', 'zinder-probe'])
                subprocess.run(['cargo', 'test', *args], check=True)
            subprocess.run(['cargo', 'build', *args], check=True)
    return target / 'release'


def receive(lines, methods, *, summary=False, on_message=None):
    """Keep a partial exchange distinct from an authenticated gRPC result."""
    replies = [[] for _ in methods]
    results = [None] * len(methods)
    last_message = [0] * len(methods)
    for line in lines:
        parts = line.split()
        require(len(parts) >= 3, 'short probe record')
        kind, raw_index, *fields = parts
        i = int(raw_index)
        require(0 <= i < len(methods) and results[i] is None, 'unexpected probe result')
        if kind == 'M':
            require(not summary and len(fields) == 2, 'unexpected probe message')
            elapsed = int(fields[0])
            require(elapsed >= last_message[i], 'non-monotonic message timestamp')
            last_message[i] = elapsed
            message = bytes.fromhex(fields[1]) if fields[1] != '-' else b''
            replies[i].append(message)
            if on_message:
                on_message(message)
        elif kind in ('D', 'E'):
            require(len(fields) == len(OBSERVATIONS) + 2, 'invalid probe record length')
            outcome, *values, pushback = fields
            result = dict(zip(OBSERVATIONS, map(int, values), strict=True))
            require(all(value >= 0 for value in result.values()), 'negative probe measurement')
            result['pushback_ms'] = None if pushback == '-' else int(pushback)
            if kind == 'D':
                result['status'] = int(outcome)
                require(0 <= result['status'] <= 16, 'invalid gRPC status')
                require(result['sealed_bytes'] > 0, 'missing sealed response')
            else:
                require(known_failure(outcome), 'invalid probe failure')
                result['error'] = outcome
            require(result['grpc_bytes'] >= result['messages'] * 5, 'truncated probe frame count')
            if not summary:
                # A failure may count bytes of an incomplete or rejected next frame.
                framed = sum(5 + len(msg) for msg in replies[i])
                require(result['last_ns'] == last_message[i] and
                        result['messages'] == len(replies[i]) and
                        (result['grpc_bytes'] == framed if kind == 'D' else result['grpc_bytes'] >= framed),
                        'probe message counts disagree')
            require(result['head_ns'] <= result['total_ns'] and
                    result['first_ns'] <= result['last_ns'] <= result['total_ns'] and
                    result['max_gap_ns'] <= result['last_ns'] - result['first_ns'] and
                    (result['head_ns'] <= result['first_ns'] if result['messages'] else
                     not result['last_ns']),
                    'invalid probe timing')
            results[i] = dict(method=methods[i], **result)
        else:
            raise CheckFailed('unrecognized probe record')
    require(results and all(results), 'probe did not complete every request')
    return results, replies


def run(client, requests, *, summary=False, on_message=None):
    require(1 <= len(requests) <= 128, 'expected 1 to 128 calls')
    require(not on_message or (not summary and len(requests) == 1),
            'message callbacks require a single call with payloads')
    data = ''.join(f"{method} {timeout} {body.hex() or '-'}\n" for method, timeout, body in requests)
    command = ['docker', 'exec', '-i', client, '/app']
    if summary:
        command.append('--summary')
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as process:
        timer = threading.Timer(125, process.kill)
        timer.start()
        try:
            process.stdin.write(data)
            process.stdin.close()
            methods = [method for method, _, _ in requests]
            results, replies = receive(process.stdout, methods, summary=summary, on_message=on_message)
            require(process.wait() == int(any('error' in row for row in results)), 'probe execution failed')
        finally:
            timer.cancel()
            if process.poll() is None:
                process.kill()
    return results, replies


if __name__ == '__main__':
    argparse.ArgumentParser(description="Build and test the isolated OHTTP probe.").parse_args()
    build()
