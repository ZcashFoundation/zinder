# Backups and Edge Snapshots

<!-- description: Restore a wallet server from a private backup, or start a new index from a signed snapshot and check it against your node. -->

Use this runbook for two distinct recovery and bootstrap workflows:

| Mechanism | Scope | When to use | Trust & cursor behavior |
| --- | --- | --- | --- |
| **Coherent private backup** (`zinder backup` / `zinder-wallet-projector`) | Canonical + wallet RocksDB stores together | Private disaster recovery or replacing an existing wallet-serving host without rebuilding | Generates a fresh `cursor_auth_key` (new store lineage) and clears leases/mempool on restore; requires matching schemas and private archive/pin storage |
| **Verified edge snapshot** ([ADR-0024](../adrs/0024-verified-edge-snapshot-bootstrap.md); `zinder snapshot` / `zinder-ingest`) | Canonical store at a settled height divisible by 4,096 | Initializing a new independent single-host `rocksdb` writer from a publisher checkpoint | Publisher-signed (Ed25519) + validator-attested; generates a fresh `cursor_auth_key` and clears leases/mempool |

Explorer views rebuild separately from the canonical store in both workflows. Never copy live RocksDB directories with `cp` or `rsync`, because copies taken across non-quiesced files or different timestamps are inconsistent.

## Coherent private backups (`zinder backup`)

### Capture a backup

Run `zinder backup create` from the same build as the running projector, using its configuration (`ZINDER_*` or `--config`) and filesystem user, with access to the loopback control listener, checkpoint token, and checkpoint staging directory. Choose an absent archive path outside the checkpoint staging directory and live stores, using a unique recovery name (1–64 lowercase ASCII letters, digits, or interior hyphens):

```bash
set -euo pipefail
archive=/srv/zinder-backups/wallet-20261120
receipt=$(zinder backup create --archive "$archive")
```

Inside Compose (`deploy/docker-compose.yml`), `zinder-index` already sets `ZINDER_PROJECTOR_CONTROL__LISTEN_ADDR=127.0.0.1:9101`, `ZINDER_PROJECTOR_CONTROL__BEARER_TOKEN_PATH=/var/run/zinder-checkpoint/checkpoint.token` (matching ingest's checkpoint capability), and `ZINDER_STORAGE__DATA_DIR=/var/lib/zinder` (which derives `/var/lib/zinder/checkpoints`); mount `/srv/zinder-backups` writable by UID `10001` onto `zinder-index` and pass the deployment's full Compose `--env-file` and `-f` arguments. In a single-volume container (`zinder serve`), configure matching `ZINDER_PROJECTOR_CONTROL__LISTEN_ADDR`, `ZINDER_PROJECTOR_CONTROL__BEARER_TOKEN_PATH` (matching `ZINDER_INGEST_CONTROL__CHECKPOINT_BEARER_TOKEN_PATH`), and `ZINDER_PROJECTOR_CONTROL__CHECKPOINT_STAGING_ROOT` (`/var/lib/zinder/checkpoints`) at container startup rather than relying on an auto-generated internal token that an external `exec` invocation cannot read:

```bash
set -euo pipefail
archive=/srv/zinder-backups/wallet-20261120
receipt=$(docker compose --env-file /etc/zinder/deploy.env \
  -f deploy/docker-compose.yml -f /etc/zinder/docker-compose.override.yml \
  exec -T -u 10001:10001 \
  zinder-index zinder backup create --archive "$archive")
```

Capture waits up to 1 hour by default. Use `--capture-timeout-seconds` to allow more time. To recover the receipt after a timeout, retry with the same `--archive` name. Put checkpoint staging on the same filesystem as the stores so RocksDB can hard-link checkpoint files. Staging on another filesystem can require space for a full copy. The archive filesystem needs room for both stores and the wallet validation scratch.

### Publish the private archive off-host

Save the returned manifest digest immediately under independent operator control.

```bash
pin_dir=/etc/zinder/backup-pins
pin=$(jq -er '.manifest_sha256' <<< "$receipt")
(set -o noclobber; printf '%s\n' "$pin" > "$pin_dir/${archive##*/}.sha256")
```

Use your operator-controlled private storage and transfer client. Upload the sealed payload to a new archive prefix, then upload `recovery-archive.json` last. Give the replacement host read-only access to that prefix and deliver the pin through the separate channel where you recorded it. Use an immutable target when required by your retention policy. Download to a private staging path and keep the downloaded files fixed during verification and restore. Verify the off-host copy against the independent pin before retiring its source checkpoint.

### Choose copy and wallet validation limits

`backup`, `verify`, and `restore` re-derive address-ordered rows with two external sorts (scratch lives under the archive dir for `backup`, `TMPDIR` for `verify`, and the destination working dir for `restore`). Use the same validation limits across all three commands. The copy worker limit applies to creation and restore. Each worker copies and hashes one file at a time with a 64 KiB buffer.

| Limit | Default | CLI flag |
| --- | --- | --- |
| Concurrent file copies (1–32) | Available parallelism capped at 8, or 1 if detection fails | `--copy-workers` |
| Memory per sorter | 128 MiB | `--max-sort-memory-bytes-per-sorter` |
| Temporary file space per sorter | 192 GiB | `--max-temporary-file-bytes-per-sorter` |
| Accounted reorg undo data | 512 MiB | `--max-accounted-reorg-undo-bytes` |

### Restore on an empty host

Reserve space for the downloaded archive on its filesystem and both restored stores plus validation scratch on the destination filesystem. If they share a filesystem, add those requirements together. A separate `verify` pass also needs sorter scratch wherever `TMPDIR` points. Run `restore` as the store owner and choose an absent destination under an existing parent outside the active lane.

```bash
set -euo pipefail
archive=/srv/zinder-backups/wallet-20261120
network=zcash-testnet
pin=$(cat /etc/zinder/backup-pins/wallet-20261120.sha256)
zinder backup verify --network "$network" --archive "$archive" --sha256 "$pin"
zinder backup restore --network "$network" --archive "$archive" --sha256 "$pin" \
  --into /srv/zinder/replacement
```

If transfer stops, resume or repeat it with your transfer client and verify against the saved pin. If restore stops before publication, retry with the same paths. The retry discards its reserved incomplete workspace. When the destination already exists, preserve it and inspect the prior attempt before choosing a fresh path.

<a id="start-the-inactive-lane"></a>

### Verify the restored server before switching traffic

1. After restore publishes the new directory, point `zinder serve --data-dir /srv/zinder/replacement` or the standalone roles at the restored `canonical` and `wallet` directories. Check the resolved configuration for explicit overrides. Give every reader a fresh secondary path and use listener addresses separate from the active lane.
2. Give the replacement its own node config and control tokens. Ingest hydrates its live mempool from the configured node.
3. Start ingest, projector, query, and compatibility outside traffic. Set the start height to one block above `.fence.visible_tip.height` in the verified archive's `state-bundle.json`. On an idle Regtest chain, mine at least one block above the fence. Use the lower `ChainIndex.VisibleTipBlock` height as the end height when both lanes are available, or the replacement's visible tip when restoring a lost lane. Choose one synced reference validator for all cutover and rollback comparisons and save its hash at the end height before probing. Keep the replacement outside traffic until it is ready, the canonical check passes on a nonempty range, and the wallet check passes or you record that the range contains no suitable transparent output.

   - **Canonical store.** Compare `ChainIndex.BlockIdBySelector` block hashes with the validator's `getblockhash` for the range, using the same byte order. If the active lane is available, compare both lanes' `CompactTxStreamer.GetBlockRange` responses for the same request.
   - **Wallet store.** Use the validator's `getblock <height> 2` at a height in the range to find a P2PKH or P2SH output, preferably in the coinbase. Send `WalletIndex.TransparentAddressTxIdsInRange` with `address: { address: "<transparent address>" }`, `start_height` and `end_height` both set to that height, `max_entries: 16`, and an empty `from_cursor`. Require the selected transaction's ID, height, block index, and block hash to match the validator. If a full page precedes the selected transaction, choose another sample. With an active lane, compare the ordered items from the same request on both lanes, excluding the header and opaque cursors. If the range has no suitable transparent output, extend it as the tips advance or record why the wallet-store sample was skipped.

   The wallet check covers only the returned history page. Zinder reports the projection digest when capturing a backup, so you cannot compare digests at an arbitrary height.

   Recheck the reference validator's end-height hash after the probes and repeat them if it changed. If that hash is stable and a lane differs only in its newest blocks, wait for the lane to advance and probe again. A persistent or deeper mismatch fails the check. Keep the candidate out of traffic and preserve its stores for inspection. If the old lane is available, save the ranges, requests, and expected responses for rollback. For stronger evidence, repeat the checks as blocks [settle](../architecture/wallet-data-plane.md#how-reads-stay-consistent). The first post-fence block settles after `reorg_window_blocks + 1` new blocks, about 21 hours at the default window and a 75-second block interval.

4. If the old deployment is available, drain its endpoint and stop its writers (`ingest` and `wallet-projector`). Record the writer’s final visible height. Route traffic only to the replacement and [reset clients](#resume-clients-after-a-restore).
5. If you restored a lost lane, keep the verified archive through the retention window and skip rollback. Use the following procedure only if step 4 recorded a stop height.

   - Keep the old deployment and verified off-host archive through the rollback window. Before stopping the replacement, save its reference responses for the range from one block above the end of the first saved range through the replacement's visible tip. This also covers any gap between the first range and the old lane's stop height. If the replacement is unavailable, use the reference validator's tip for the end height and check the second range against that validator alone. If the end is at or below the first range's end, record that there is no second range.
   - Drain the replacement and stop its writers, then start the previous deployment outside traffic. Wait until it is ready and its `ChainIndex.VisibleTipBlock` height reaches the highest end height you will probe.
   - Repeat the canonical-store and wallet-store checks for each range before routing clients back. If a saved range has reorganized, repeat the probes against the reference validator's current best chain and record the change. Because rollback switches back to the previous deployment's `cursor_auth_key` and mempool log, clients holding `ChainEvents` cursors, `FollowBlocks` checkpoints, `MempoolEvents` cursors, or `MempoolSnapshot` page cursors issued by the replacement must [reset again](#resume-clients-after-a-restore).

6. Once retention expires, dispose of retired stores, archives, captures, and abandoned staging as private key material after confirming none are in use.

### Resume clients after a restore

A restore gives the index a new identity, even when the block hashes match. It rotates `cursor_auth_key` and clears projection build leases and mempool events. Clients can use new cursors and checkpoints immediately. Discard tokens from the previous store, including when you switch back after a rollback.

- **Payment tracking.** A `ChainEvents` cursor from another store fails with `STORE_REPLACED`. [Request a snapshot and cursor together](../architecture/chain-events.md#start-from-a-snapshot), rebuild payment state through the snapshot, and follow from its cursor.
- **Block sync.** A checkpoint from the old store fails with `INVALID_ARGUMENT` and `FOLLOW_CHECKPOINT_INVALID`. Rebuild local state or rewind to a block whose hash you verified on both chains. [Resume `FollowBlocks`](../architecture/wallet-data-plane.md#follow-blocks) at the first height you still need to apply. If you kept the effects of block 500, start at 501.
- **Pending transactions.** Discard the `MempoolEvents` cursor and any unfinished `MempoolSnapshot` pages. Request a fresh snapshot with an empty `from_cursor`. Subscribe from its `events_resume_cursor` or use `earliest_retained` if it’s empty.

The Rust client treats invalid block checkpoints and invalid snapshot page cursors (`INVALID_ARGUMENT` with `SNAPSHOT_PAGE_CURSOR_INVALID`) as client errors. Your app must restart those reads.

### Check the backup format

`zinder backup verify` and `zinder backup restore` check both store schemas.
Both commands reject an unsupported manifest schema before reading or copying
the payload, and reject missing or incompatible store headers when admitting
the checkpoints.
Keep that backup for rollback with the release that made it.
[Rebuild the stores](initial-sync.md#when-the-canonical-schema-changes) and
capture a new backup once the wallet is READY. See [ADR-0004](../adrs/0004-storage-and-deployment-topologies.md).

## Verified edge snapshot bootstrap (`ADR-0024`)

An edge snapshot (`zinder-edge-snapshot.v1`) lets a new regional `zinder-ingest` instance initialize its canonical store from a publisher's checkpoint and follow the remaining chain from its own Zcash validator.

### Export an edge snapshot (publisher)

Prepare a quiesced READY canonical store whose visible and settled tips name the **same block** at a height divisible by `4,096` and that retains each terminal completed subtree root at that boundary. Stop the source `zinder-ingest` writer, then run:

```bash
zinder snapshot export-edge-snapshot \
  --output-dir /srv/zinder-snapshots/mainnet-3592192 \
  --signing-key /etc/zinder/snapshot-publisher.pk8
```

- `--signing-key` takes a DER-encoded Ed25519 PKCS#8 key and writes `manifest.v1.json`, `manifest.v1.sig`, and `canonical-rocksdb/`.
- Export clears projection build leases and mempool events and replaces the publisher's `cursor_auth_key` in the copy.

### Bootstrap a new writer (receiver)

Point the receiving writer (`ZINDER_*` or `--config`) at an absent or empty `storage.path` and your own configured `NodeSource` validator (`--source` accepts a local directory or an `http://` / `https://` base URL without credentials, query, or fragment):

```bash
zinder snapshot bootstrap-from-snapshot \
  --source https://snapshots.example.org/mainnet-3592192 \
  --public-key "$PUBLISHER_PUBKEY_HEX"
```

- `--public-key` takes the publisher's 64-character hex raw Ed25519 public key (repeat `--public-key` during a key rotation).
- `--spot-check-blocks` sets the positive random block sample count compared against your validator (default `32`, plus the snapshot boundary).
- Before writing or downloading payloads, bootstrap verifies the manifest signature, store config (`network`, `raw_blob_policy`, `reorg_window_blocks`, `checkpoint_height`), and file lengths/SHA-256 digests. After cold admission, it attests genesis, network-upgrade schedule, validator tip (at least `reorg_window_blocks` ahead of the snapshot), commitment roots, terminal subtrees, and spot-checked blocks against your validator, generates a fresh `cursor_auth_key`, and atomically publishes `storage.path`.

After bootstrap succeeds, start `zinder serve` / `zinder index` (or `zinder run ingest` + `zinder run wallet-projector` for `wallet` and `explorer` presets) normally to follow from the snapshot tip. If `bootstrap-from-snapshot` is interrupted, confirm no snapshot process is running and inspect `<storage.path>` before retrying: if `<storage.path>` was already published, preserve it rather than re-running bootstrap; otherwise remove `<storage.path>.bootstrap.staging` and `<storage.path>.bootstrap.download` so the retry does not fail with `snapshot destination is occupied`.

## Public settled-segment pool bootstrap (`#478`, `ADR-0024`)

The Option A public pool separates immutable settled segments (`v1/objects/<sha256[..2]>/<content_sha256>.zseg`), catalogs (`v1/catalogs/<sha256[..2]>/<sha256>.json`), and checkpoints (`v1/checkpoints/<sha256[..2]>/<sha256>/`) from a short-lived, signed availability envelope (`v1/tracks/<track_id>/availability.v1.json`, `Cache-Control: no-store, no-cache, max-age=0, must-revalidate`).

### Export, sign, and publish a pool track (publisher)

Export a quiesced READY canonical store at a height divisible by `4,096` into the v1 pool layout and emit an unsigned canonical availability payload:

```bash
zinder snapshot export-pool-snapshot \
  --output-dir /srv/zinder-pool/export \
  --track-id mainnet-wallet-v1 \
  --revision 1 \
  --ttl-seconds 86400 \
  --availability-payload-out /srv/zinder-pool/payload-rev1.json
```

Sign locally (repeating `--signing-key` for dual-signing key rotation overlap) or split preparation and assembly for an offline HSM or KMS (`--prepare-out` followed by `--external-signature <key_id>:<128-hex-chars>`):

```bash
zinder snapshot sign-availability \
  --payload /srv/zinder-pool/payload-rev1.json \
  --signing-key /etc/zinder/pool-key-old.pk8 \
  --signing-key /etc/zinder/pool-key-new.pk8 \
  --output /srv/zinder-pool/availability-rev1.json
```

To withdraw a track immediately, sign a higher revision with `--withdraw` and publish it:

```bash
zinder snapshot sign-availability \
  --track-id mainnet-wallet-v1 \
  --network zcash-mainnet \
  --revision 2 \
  --withdraw \
  --withdrawal-reason "superseded" \
  --signing-key /etc/zinder/pool-key-new.pk8 \
  --output /srv/zinder-pool/availability-rev2-withdrawn.json
```

Publish the signed envelope to a local pool directory (`--pool-dir`) or an S3/R2 bucket (`--s3-endpoint`, `--s3-bucket`, `--s3-access-key-id`, `--s3-secret-access-key-env`):

```bash
zinder snapshot publish-availability \
  --envelope /srv/zinder-pool/availability-rev1.json \
  --pool-dir /srv/zinder-pool/export
```

### Bootstrap from a public pool track (receiver)

Run `zinder snapshot bootstrap-from-snapshot` with `--availability-url` (HTTPS-only) and one or more `--public-key` allowlist entries:

```bash
zinder snapshot bootstrap-from-snapshot \
  --availability-url https://mainnet-segments.zfnd.org/v1/tracks/mainnet-wallet-v1/availability.v1.json \
  --public-key "$PUBLISHER_PUBKEY_HEX" \
  --min-revision 1
```

- Pool bootstrap streams directly into `<storage.path>.bootstrap.staging/` (no `.bootstrap.download/` directory), resumes partial files using RFC 9110 `Range` and opaque strong `If-Range: "<etag>"`, preserves verified complete files on retry, and falls back to truncating and restarting only the partial file on `200`, `412`, `416`, or weak/missing `ETag`.
- Availability is revalidated from the HTTPS origin twice: before selecting a catalog and immediately before atomic publication after validator RPC attestation.
- Accepted track revisions are recorded outside disposable staging in `canonical.pool-trust.v1.json` to block rollback and same-revision equivocation. Pool mode never silently falls back to legacy `zinder-edge-snapshot.v1`.
