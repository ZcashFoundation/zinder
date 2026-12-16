#!/usr/bin/env python3
"""Prepare a loopback-only NGINX route; never start or trust it globally."""
import argparse
from pathlib import Path
import re
import subprocess

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--output', required=True, type=Path)
parser.add_argument('--port', required=True, type=int)
parser.add_argument('--grpc-port', required=True, type=int)
parser.add_argument('--ops-port', required=True, type=int)
args = parser.parse_args()
if any(not 1024 <= port <= 65535 for port in (args.port, args.grpc_port, args.ops_port)):
    parser.error('ports must be between 1024 and 65535')
root = Path(__file__).resolve().parent.parent
output = args.output.resolve()
subprocess.run([str(root / 'scripts/generate-live-indexer-tls.sh'), str(output)], check=True)
# Keep the production route and readiness behavior; isolate only its listeners.
config = (root / 'deploy/compat-lightwalletd.nginx.conf').read_text()
replacements = {
    'worker_processes auto;': 'worker_processes auto;\npid nginx.pid;\nerror_log stderr;',
    'http {': '''http {
    client_body_temp_path client_temp;
    proxy_temp_path proxy_temp;
    fastcgi_temp_path fastcgi_temp;
    uwsgi_temp_path uwsgi_temp;
    scgi_temp_path scgi_temp;''',
    'listen 443 ssl;': f'listen 127.0.0.1:{args.port} ssl;',
    'lightwalletd.example.org': 'localhost',
    '/etc/nginx/certs/tls.crt': 'server.pem',
    '/etc/nginx/certs/tls.key': 'server-key.pem',
    '127.0.0.1:9067': f'127.0.0.1:{args.grpc_port}',
    '127.0.0.1:9108': f'127.0.0.1:{args.ops_port}',
}
for original in replacements:
    if config.count(original) != 1:
        raise RuntimeError(f'unexpected deployment template for {original}')
# Replace in one pass: a replacement value (for example 9108) could otherwise
# become the search target of a later substitution.
pattern = re.compile('|'.join(
    re.escape(original) for original in sorted(replacements, key=len, reverse=True)
))
config = pattern.sub(lambda match: replacements[match.group(0)], config)
(output / 'nginx.conf').write_text(config)
print(output / 'nginx.conf')
