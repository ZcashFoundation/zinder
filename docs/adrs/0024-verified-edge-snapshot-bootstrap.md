# ADR-0024: Verify edge snapshots before publishing canonical state

Status: Accepted

## Context

A regional ingest operator can start from a publisher's canonical checkpoint and
follow the remaining blocks from a configured Zcash validator. The bundle
crosses a distribution boundary and carries a physical copy of a single-writer
store. Admission must bind that copy to the configured chain and give each
recipient independent cursor authentication and process state.

## Decision

### Verified physical checkpoint

Export a quiesced READY canonical store whose visible and settled tips name the
same block at a height divisible by 4,096. A physical checkpoint captures the
entire visible store. Prepare a publisher store at the desired boundary before
exporting it. The store must retain each terminal completed subtree root at
that boundary. The publisher keeps its own store and credentials.

`zinder-edge-snapshot.v1` contains:

- `manifest.v1.json`, a UTF-8 JSON object with `format`, `anchors`, and `files`.
  For 1.x, anchors bind the canonical identity and replay contract version
  under [ADR-0004](0004-storage-and-deployment-topologies.md) decision 9.
  The receiver also checks the physical store header before admission.
  Anchors also carry the network ID, genesis hash,
  v1 activation-table fingerprint, raw blob retention,
  reorg window, first retained block and snapshot block identities, and three
  tree entries in Sapling, Orchard, and Ironwood order. Each active tree entry
  records its size, final root, and terminal completed subtree, if any. A
  terminal subtree includes its index, root, and completing block identity.
  Inactive trees are null. Hashes and digests are arrays of 32 byte values,
  using the canonical store byte order for block hashes and the typed source
  byte order for tree roots.

- `manifest.v1.sig`, exactly 64 raw Ed25519 signature bytes. The publisher
  signs the ASCII format identifier followed by a NUL byte and the exact JSON
  bytes on disk. The receiver checks the signature against at least one
  operator-configured raw 32-byte public key.
- `canonical-rocksdb/`, the RocksDB checkpoint, canonical construction
  manifest, pinned external
  settled segment manifest (`segments-manifest.json`), and settled segment
  files (`segments/{shielded,supplement,raw_block}/`) required for READY
  admission. Export clears projection build leases and durable mempool events,
  replaces the publisher's cursor key in the copy, and compacts the affected
  families before checkpointing the export.

Before export begins, the writer is quiesced at a boundary divisible by 4,096
blocks (`settled_tip_height == visible_tip_height`). Export refuses any source
workspace that aliases or overlaps `--output-dir` or its temporary staging
directory.

Each file record gives a slash-separated relative path, byte length, and
SHA-256 digest. The receiver refuses unknown fields, duplicate or conflicting
paths, traversal, symlinks, unexpected checkpoint names, and missing or
unlisted local entries. It authenticates the manifest before walking local
entries and accepts at most 65,536 files and directories per bundle, including
the manifest and signature. An HTTP(S) source receives requests for the
manifest and signature first. The receiver checks the signed store
configuration before requesting any payload files and verifies each file's
length and digest while streaming it to disk. An HTTP transfer retrieves
complete files and needs space for both the download and the private staged
copy.

The receiver refuses a snapshot whose first retained block is above the first
block its writer requires, which is block 1 without a checkpoint override and
the block after the override otherwise. Manifest preflight enforces this before
any payload is copied or downloaded, and attestation enforces it again. A
writer started with the same `checkpoint_height` applies the same rule, so
normal writer startup never rejects a published bootstrap.

After cold admission, the receiver compares the signed anchors with evidence
read back from the store. The configured `NodeSource` must also attest:

1. The genesis hash and exact network-upgrade activation table.
2. The best-chain identities at the snapshot height and the first retained
   block height. The node's tip must be at least the configured canonical
   reorg window ahead of the snapshot.
3. The final note-commitment roots and tree sizes at the snapshot block for
   Sapling, Orchard, and Ironwood.
4. The terminal completed subtree root and completing block for each pool
   that has completed a subtree at that height.
5. The block hashes and ordered transaction IDs for 32 uniformly sampled
   distinct retained blocks by default, plus the snapshot boundary. The OS
   CSPRNG selects the sample after staging. For a shorter retained interval,
   every retained block is sampled.

The bootstrap checks that the initially observed validator tip remains on its
best chain after the observations. The signature establishes publisher
provenance and full bundle byte integrity. Validator attestation checks the
consensus anchors and samples history. A trusted publisher remains responsible
for the accuracy of historical rows outside those checks.

### Shared HTTPS settled-segment pool

The shipped `zinder-edge-snapshot.v1` path above retrieves whole files. The
Option A public pool distribution contract (`#478`) uses one public, versioned
catalog (`zinder-pool-catalog.v1`) and content-addressed object layout on
static HTTPS:

- `v1/objects/<sha256[..2]>/<content_sha256>.zseg` (`Cache-Control: public, max-age=31536000, immutable`) for settled `ZSHRNG01`, `ZSTSUP01`, and `ZSBLKB01` segments.
- `v1/catalogs/<sha256[..2]>/<sha256>.json` (immutable) for `PoolCatalogV1`.
- `v1/checkpoints/<sha256[..2]>/<sha256>/<relative-file>` (immutable) for `PoolCheckpointManifestV1` (`checkpoint.v1.json`) and RocksDB checkpoint files.
- `v1/tracks/<track_id>/availability.v1.json` (`Cache-Control: no-store, no-cache, max-age=0, must-revalidate`) for the atomic signed availability envelope.

Each `PoolCatalogV1` segment pin separates `content_sha256` (the full object
digest and object key), `file_sha256` (the pre-trailer digest recorded in the
32-byte trailer), `index_sha256` (the digest over header, raw index tables,
and trailer), and `byte_len`. Optional `ZSBLKB01` segments live in decoupled
`raw_block_entries` aligned to the same `history_floor` and `settled_tip`
bounds. A partial HTTPS `Range` reader checks the trailer against
`file_sha256` and authenticates the header, raw row index, and trailer against
`index_sha256` before reading row slices.

The catalog is a public distribution contract separate from the store's
internal `segments-manifest.json`. Track the RocksDB checkpoint and indexes
separately by network, canonical identity, replay contract version, and
stored set. Regional seed hosts reuse the same pool and run their own
single writer under
[ADR-0004](0004-storage-and-deployment-topologies.md).
Delta recovery (`#714`) and public signed wallet checkpoint tracks are
deferred; validator catch-up covers short outages while preserving store
lineage, and `.zseg`-only replay is never used to rebuild
`light_client_proofs` or `block_header` rows.

An atomic, expiring, domain-separated Ed25519-signed JSON envelope
(`zinder-pool-availability-envelope.v1`, at most 64 KiB) carries
`payload_b64` and `signatures` (`[{ key_id, ed25519_sig_hex }]`) signing
`b"zinder-pool-availability.v1\0" || payload_bytes`. The payload
(`zinder-pool-availability.v1`) binds `track_id`, `network`, `status`
(`active` or `withdrawn`), monotonic `revision`, `issued_at_unix_s`, and
`expires_at_unix_s` (`0 < lifetime <= 30 days`, `issued_at <= now + 5 min`,
default publication TTL 86,400 seconds). Verify it against an explicit
`--public-key` allowlist. For routine rotation, dual-sign with both the old
and new keys during overlap, then remove the retired key. Revalidate
availability against the HTTPS origin twice: before selecting a catalog and
immediately before atomic publication after validator RPC attestation. Persist
`(track_id, max_revision, payload_sha256)` outside disposable staging in
`canonical.pool-trust.v1.json` and reject expired, withdrawn, regressed, or
equivocating revisions. Withdrawing the current record blocks new admission
at once, and expiration bounds the lifetime of a previously signed record.

Stream directly into `<target>.bootstrap.staging/` with no separate
`.bootstrap.download/` directory. Enforce HTTPS-only by default (with a
test-only `--allow-insecure-http` flag), `Accept-Encoding: identity`, and
redirects disabled. Resume a partial object with `Range` and opaque
strong-only `If-Range: "<etag>"` (rejecting weak `W/` tags and never trusting
`ETag` as a content digest), re-hashing the local prefix on restart. Append
only a matching `206 Partial Content` response whose `Content-Range` starts at
the staged offset and agrees with the expected length. On `200`, `412`, `416`,
or a weak or missing `ETag`, retain verified complete files and truncate and
restart only the partial file from byte zero. Verify signed length and SHA-256
digest before admitting each completed object, and refuse any checkpoint
missing required `light_client_proofs`.
[RFC 9110](https://www.rfc-editor.org/rfc/rfc9110.html#section-14).

Physical checkpoint admission, readback, and validator RPC attestation still
precede writer `READY` and publication. Each host generates a fresh
`cursor_auth_key`. Attestation excludes P2P-only `NODE_TREE_ROOTS` under
[ADR-0006](0006-node-source-boundary.md). Wallet HTTP range downloads share
the object layout and use the TLS-authenticated Zinder length and digest pins in
[ADR-0014](0014-consumer-neutral-wallet-data-plane.md).
[#697](https://github.com/ZcashFoundation/zinder/issues/697).
These height-aligned settled segments are the only static bulk artifact for
shielded history. The pool publishes no position-keyed note chunks and no
mutable tail objects, as ADR-0014 decision 13 records.

## Publication and recovery

Bootstrap stages beneath `<target>.bootstrap.staging` (verified by device/inode identity and exclusive cleanup marker), validates READY admission, clears inherited projection leases and mempool events, generates a fresh `cursor_auth_key`, publishes by atomic no-replace rename, and syncs the destination parent directory. Existing canonical primaries are never overwritten. See [Private backups](../runbooks/private-backups.md) for the operator export, bootstrap, and recovery commands (`zinder snapshot export-edge-snapshot` and `zinder snapshot bootstrap-from-snapshot`).

## Evidence

- Snapshot identity is a judgment. A physical rewrite can preserve all
  replay inputs. A checkpoint that passes admission but replays different
  facts under the same binding reopens this decision.
- Writer attestation: Judgment. Publisher signatures authenticate bytes,
  and an admitted validator attests to consensus anchors before publication.
  A signed bundle that passes these checks with an incorrect attested anchor
  would reopen admission.
- Shared catalog and independent checkpoint tracks: Judgment. Immutable
  content can be shared across consumers, while each regional host needs
  its own admitted writer. Regional recovery that cannot meet its objective
  using the shared objects would reopen the split.
- Partial segment verification: Judgment. The existing `ZSHRNG01` decoder
  checks a trusted `index_sha256` over the header, raw index, and trailer.
  A reader cannot recompute the whole-segment digest from those ranges.
  Reopen the catalog contract if the pins cannot authenticate a requested
  slice without a full-object read.
- Availability and rotation: Judgment. Current-origin revalidation,
  expiration, and an explicit trust allowlist keep the catalog revocable
  without a separate certificate revocation service. An expired, withdrawn,
  or superseded catalog accepted by a receiver would reopen the design.
- Transfer semantics: External constraint. RFC 9110 defines conditional
  range requests, and an origin can ignore a range and return the entire
  representation. A complete-file fallback preserves compatibility.
- Direct-to-stage transfer: Judgment. Staging once avoids an extra disk
  copy. Reopen if measured recovery shows the staging layout cannot verify
  and resume safely after interrupted transfers.

## Consequences

- Regional hosts can share settled objects, with per-host checkpoints,
  indexes, credentials, and validator following.
- Range-aware origins save retransmission after an interruption. Simple
  HTTPS origins can still resume at verified file boundaries.
- Operators must keep the active availability record and trust keys current.
  A withdrawn or expired publication cannot seed a new writer.

## Alternatives rejected

- **Publish the internal RocksDB segment manifest.** It would couple
  consumers to an internal store inventory and lifecycle.
- **Add a regional gRPC replication listener.** Regional seeding can
  reuse the same static objects as snapshot bootstrap.
- **Use an indefinite signature or add CRL/OCSP infrastructure.** An
  indefinite signature can outlive withdrawal. An expiring record and
  explicit trust rotation provide withdrawal and rollback protection
  without a separate revocation system.
