<a id="backups-and-edge-snapshots"></a>

# Backups and snapshots

<!-- description: Restore a wallet server from a private backup, or start a new index from a signed snapshot and check it against your node. -->

Choose how to start a RocksDB server. For PostgreSQL, [back up the database and bucket together](shared-index.md#back-up-and-upgrade).

| What you have | What to do |
| --- | --- |
| [Your private backup](#restore-on-an-empty-host) | Verify the archive against the SHA-256 digest you saved separately, then restore both chain and wallet indexes. |
| [A signed snapshot pool](#bootstrap-from-a-public-snapshot-pool) | Start a new chain index with a resumable download. |
| [A signed snapshot directory](#verified-edge-snapshot-bootstrap-adr-0024) | Start a new chain index from a local or hosted directory. |

Both snapshot options require a trusted publisher key and your own archive node. After a snapshot, Zinder builds the wallet index if your preset needs it. Explorer views rebuild separately. A restored or newly seeded store has a new identity, so [check client cursors](#resume-clients-after-a-restore) before switching traffic.

Never copy a live RocksDB store with `cp` or `rsync`. The files can change during the copy and leave you with an inconsistent backup.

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

<a id="verified-edge-snapshot-bootstrap-adr-0024"></a>

## Start from a signed snapshot directory

Use `--source` if the publisher provides a directory containing a signed manifest. If you have an availability URL, [use the resumable pool download](#bootstrap-from-a-public-snapshot-pool).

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

Start the writer normally once the chain index is in place. If a directory download stops, first confirm that the snapshot process has exited. Preserve any published `storage.path`. If it’s absent, clear only the failed directory download’s `<storage.path>.bootstrap.staging` and `<storage.path>.bootstrap.download` directories before retrying. [Pool downloads resume differently](#resume-an-interrupted-download).

<a id="public-settled-segment-pool-bootstrap-478-adr-0024"></a>
<a id="bootstrap-from-a-public-pool-track-receiver"></a>

## Bootstrap from a public snapshot pool

Use a snapshot pool to start a new RocksDB server without replaying every block. The publisher signs a record that identifies the available checkpoint. Zinder checks the files against that record and compares samples with your own node.

1. Choose an unused `storage.path`. Configure [access to your archive node](deploying.md#check-your-node) on the same network. Its tip must be at least one reorg window ahead of the snapshot.
2. Get the HTTPS availability URL from the publisher. Confirm the publisher’s Ed25519 public key through a trusted channel and set `PUBLISHER_PUBKEY_HEX` to its 64 hexadecimal characters.
3. Replace the example URL and run the command with the same network and storage settings you’ll use for the writer.

```bash
zinder snapshot bootstrap-from-snapshot \
  --availability-url https://snapshots.example.org/v1/tracks/mainnet-wallet-v1/availability.v1.json \
  --public-key "$PUBLISHER_PUBKEY_HEX"
```

Zinder compares the checkpoint boundary and 32 randomly selected blocks with your node by default. To check more blocks, set `--spot-check-blocks`. It checks the signed record again before publishing the store. Once the command succeeds, [start the writer](initial-sync.md#start-and-watch-the-sync).

### Resume an interrupted download

Rerun the same command with the same destination. **Keep `<storage.path>.bootstrap.staging`.** Zinder reuses verified files and resumes partial files when the server supports byte ranges and the file’s strong ETag still matches. Otherwise, it restarts that file.

If the destination is occupied, check whether another process is running or the writer’s store already exists. Preserve a published store. Keep `canonical.pool-trust.v1.json` alongside the store so Zinder can reject older or conflicting revisions.

If the record changed, expired, or was withdrawn, check the current record with the publisher before retrying. Use `--min-revision` to require a minimum revision. During key rotation, repeat `--public-key` only for keys you trust.

<a id="export-sign-and-publish-a-pool-track-publisher"></a>

### Publish a snapshot pool

<details>
<summary>Export a checkpoint, sign the availability record, and publish it</summary>

Stop the source writer. Use a READY chain index whose visible and settled tips match at a height divisible by 4,096. Export the checkpoint and create an unsigned availability record.

```bash
zinder snapshot export-pool-snapshot \
  --output-dir /srv/zinder-pool/export \
  --track-id mainnet-wallet-v1 \
  --revision 1 \
  --ttl-seconds 86400 \
  --availability-payload-out /srv/zinder-pool/payload-rev1.json
```

Sign the record with a private key kept outside the published directory. During key rotation, repeat `--signing-key` to sign with both keys. For offline signing, use `--prepare-out`, then `--external-signature <key_id>:<128-hex-chars>`.

```bash
zinder snapshot sign-availability \
  --payload /srv/zinder-pool/payload-rev1.json \
  --signing-key /etc/zinder/pool-key-new.pk8 \
  --output /srv/zinder-pool/availability-rev1.json
```

Make the exported checkpoint, catalog, and segments available before publishing the signed record. This example publishes to a directory served over HTTPS. For S3-compatible storage, see `zinder snapshot publish-availability --help`.

```bash
zinder snapshot publish-availability \
  --envelope /srv/zinder-pool/availability-rev1.json \
  --pool-dir /srv/zinder-pool/export
```

Serve the availability record without caching. Publish a higher revision before the current one expires. The example uses a 24-hour lifetime.

To withdraw the track, sign a higher revision with `--withdraw`. Publish the resulting file with the same `publish-availability` command, changing `--envelope` to the withdrawal file.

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

See the [pool layout and signing rules](../adrs/0024-verified-edge-snapshot-bootstrap.md#shared-https-settled-segment-pool) for hosting requirements.

</details>
