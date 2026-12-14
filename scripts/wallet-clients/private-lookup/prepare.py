#!/usr/bin/env python3
"""Prepare the pinned test client with a fixed bundled SQLite."""
import hashlib
import io
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile

ROOT = Path(__file__).resolve().parents[3]
CLIENT = 'zakura-pir-client-0.0.1-rc7'
CLIENT_SHA256 = '9b10b723c5f68708da6541f44db24e82f2a36021507eb1d0afdab3b2dbbd82b7'


def stage_client():
    cache = Path(os.environ.get('CARGO_HOME', Path.home() / '.cargo')) / 'registry/cache'
    archive = next(cache.glob(f'*/{CLIENT}.crate'), None)
    if not archive:
        subprocess.run(['cargo', 'info', 'zakura-pir-client@0.0.1-rc7', '--registry', 'crates-io'],
                       cwd=ROOT, check=True, stdout=subprocess.DEVNULL, timeout=120)
        archive = next(cache.glob(f'*/{CLIENT}.crate'))
    data = archive.read_bytes()
    if hashlib.sha256(data).hexdigest() != CLIENT_SHA256:
        raise RuntimeError('unexpected wallet client archive')

    scratch = ROOT / '.tmp'
    scratch.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=scratch) as path:
        with tarfile.open(fileobj=io.BytesIO(data), mode='r:gz') as package:
            package.extractall(path, filter='data')
        staged = Path(path) / CLIENT
        # Drop the manifest override when the client supports rusqlite >= 0.41
        # with the SQLite fix for RUSTSEC-2026-0459.
        manifest = staged / 'Cargo.toml'
        old = '[dependencies.rusqlite]\nversion = "0.37"\nfeatures = ["bundled"]'
        new = '[dependencies.rusqlite]\nversion = "0.41"\nfeatures = ["bundled", "fallible_uint"]'
        text = manifest.read_text()
        if text.count(old) != 1:
            raise RuntimeError('unexpected wallet client manifest')
        manifest.write_text(text.replace(old, new))
        target = scratch / CLIENT
        if not target.exists():
            staged.rename(target)
        elif files(staged) != files(target):
            raise RuntimeError(f'unexpected files in {target}')


def files(root):
    return {p.relative_to(root): p.read_bytes() for p in root.rglob('*') if p.is_file()}


if __name__ == '__main__':
    stage_client()
