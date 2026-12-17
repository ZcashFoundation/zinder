# Capturing node fixtures

Maintainers use this procedure to record the Zakura Regtest blocks that
Zinder's integration tests decode, for example after the certified Zakura
release changes. CI only reads the checked-in fixtures.

The capture writes three fixtures to `crates/zinder-testkit/fixtures/`.
Each block holds a shielding spend built with a real Halo2 proof:

| Fixture | Consensus branch | Transactions besides the coinbase |
| --- | --- | --- |
| `zakura-1.8.6-regtest-orchard-block-111.json` | NU6.2, `0x5437f330` | A version-5 transparent-to-Orchard shielding spend |
| `zakura-1.8.6-regtest-ironwood-block-132.json` | NU6.3, `0x37a5165b` | A version-6 transparent-to-Ironwood shielding spend and a version-6 transparent spend |
| `zakura-1.8.6-regtest-nu7-block-162.json` | NU7, `0x77190ad9` | The same two spends as the NU6.3 block |

The file names carry the Zakura version the node reports, so a capture from
another release writes new files.

The node runs
[`deploy/zakura/regtest-fixture-capture.toml`](../../deploy/zakura/regtest-fixture-capture.toml),
not the live-test schedule. It activates NU6.3 at height 130 and NU7 at 160.
Orchard accepts new value only before NU6.3, and a coinbase output matures
after 100 blocks, so NU6.3 comes late enough to shield an early coinbase into
Orchard. Every block pays the unified address of the `zinder-testkit`
broadcast test seed.

## Before you start

- Install Docker, `cargo`, `curl`, and `jq`.
- Use the Zakura image pinned in `scripts/check-zcash-upstream-alignment.sh`,
  by digest.
- Free the loopback ports the TOML uses: JSON-RPC `39232`, P2P `38233`, and
  QUIC `38234`. The live-test Zakura node uses the same ports. To run beside
  it, override `ZAKURA_RPC__LISTEN_ADDR`, `ZAKURA_NETWORK__LISTEN_ADDR`, and
  `ZAKURA_NETWORK__ZAKURA__LISTEN_ADDR` on `127.0.0.1`.

## Capture the fixtures

1. From the repository root, start a fresh node. Its state is ephemeral, so
   each start begins from an empty chain. Running `zakurad` as your user
   skips the image entrypoint, which would drop root to UID 10001.

   ```bash
   zakura_image=docker.io/zakuracore/zakura:1.9.1@sha256:99e7b901dd61b0dc27fb2d418697a496f72a8a139d780540a738c3f4ce8553c6
   docker run -d --name zakura-fixture-capture --network host \
     --user "$(id -u):$(id -g)" --entrypoint /usr/local/bin/zakurad \
     -v "$PWD/deploy/zakura/regtest-fixture-capture.toml:/etc/zakura/zakurad.toml:ro" \
     "$zakura_image" --config /etc/zakura/zakurad.toml start
   ```

2. Run the capture script with the node's URL and the same image reference.
   An optional third argument sets another output directory.

   ```bash
   scripts/capture-zakura-shielded-fixtures.sh http://127.0.0.1:39232 "$zakura_image"
   ```

   The script refuses a node whose chain is not empty or whose NU6.3 and NU7
   heights differ from the capture schedule. It mines the chain, signs each
   spend with the `sign_test_spend` example, broadcasts it, and checks each
   captured block's contents. A successful run prints `wrote <path>` for each
   of the three fixtures.

3. Remove the node:

   ```bash
   docker rm -f zakura-fixture-capture
   ```

If Zakura rejects a shielding spend, the script stops and prints the node's
response. Do not change the transaction to get past it. A rejected spend that
the upstream transaction builder produced is a compatibility finding to
report.

## Check and commit

Every capture produces new transaction IDs and block hashes, because the
shielding spends use fresh randomness.

1. Run the fixture tests:

   ```bash
   cargo nextest run -p zinder-source -p zinder-ingest \
     -E 'test(/nu7_activation_boundary|fixture_block/)'
   ```

2. `historical_fixture_blocks_keep_known_facts_and_compact_block_bytes` pins
   each fixture's canonical-facts digest and compact-block hash, so it fails
   after a capture. Once the other fixture tests pass, replace its known
   answers with the values the failure reports.
3. The canonical-facts tests in
   `services/zinder-ingest/tests/integration/fixture_block.rs` list each
   transaction's Orchard and Ironwood actions in block order. Zakura orders a
   block's non-coinbase transactions itself, so check that order against the
   new fixture.
4. If the Zakura version changed, point the fixture constants in
   `crates/zinder-testkit/src/block_fixtures.rs` at the new files, rename
   them if their names carry the old version, delete the old files, and
   update the tested versions in
   [Upgrading the node](upgrading-the-node.md).

## Refresh the NU8 fixture

Advance the `zebra-chain` and librustzcash pins in `Cargo.toml`
and `Cargo.lock` together with a capture from a Zakura node that implements the
same NU8 encoding. The
[node source boundary](../architecture/node-source-boundary.md#decoding-blocks-and-transactions)
lists the version group and refusal rules.

1. Regenerate
   `crates/zinder-testkit/fixtures/zakura-nu8-regtest-chain.json`.
   Record the node revision, features, and activation heights in its
   provenance. Capture raw blocks and decoded node answers with script and
   post-quantum funding and spends, a mined ZIP 233 NSM transaction (bundle
   type 6, variant 0), and address results on the original and replacement
   branches. Preserve the large post-quantum spend case.
2. Update the version 7 refusal classifier and its tests in
   `crates/zinder-source/src/decode/v7_refusal.rs` and
   `crates/zinder-source/src/decode/nu8_tests.rs` if the NU8 format changes.
   Check the branch and format expectations in
   `crates/zinder-core/src/wire/version_group_id.rs` and
   `crates/zinder-source/src/decode/error.rs`. Check the version 7 reference in
   `crates/zinder-source/src/decode.rs` and
   [the node source boundary](../architecture/node-source-boundary.md#decoding-blocks-and-transactions).
   If the group ID, branch, or bundle encoding changes, review the pending
   transaction fixtures in `services/zinder-ingest/src/mempool/entry.rs` and
   `services/zinder-ingest/src/runtime/postgres_ingest_tests.rs`.
   Review the hold logic and fixtures in
   `services/zinder-ingest/src/writer/upgrade_park.rs` and
   `services/zinder-ingest/tests/integration/upgrade_park.rs`.
3. Check the independent wire walk in
   `crates/zinder-testkit/src/nu8_regtest_chain.rs` against the new
   transaction header and bundle layout.
4. If the receiver encoding changes, update
   `crates/zinder-core/src/wire/post_quantum_lookup.rs`,
   `crates/zinder-core/tests/fixtures/pq_ua_lookup_vectors.json`, and
   `crates/zinder-core/tests/integration/post_quantum_lookup.rs`.
5. Run the fixture consumers.

   ```bash
   cargo nextest run --profile=ci \
     -p zinder-testkit -p zinder-source -p zinder-core -p zinder-ingest \
     -p zinder-query -p zinder-explorer -p zinder-materializer \
     -p zinder-compat-cipherscan -p zinder-client
   ```

6. Check the independent Python lookup encoder and decoded-node comparisons
   in `scripts/verify-nu8-regtest.sh` and their cases in
   `scripts/test-verify-nu8-regtest.sh`. Check the fee and ZIP 233 NSM bundle
   reader in `services/zinder-ingest/tests/common/nu8_comparison.rs` and its
   stub response in `services/zinder-ingest/tests/integration/nu8_comparison.rs`.
   Run `scripts/test-verify-nu8-regtest.sh` and the
   [live NU8 verification](testing.md#nu8-regtest-verification) with the
   matching NU8 node.

## Refresh the upgrade-schedule fixtures

`crates/zinder-testkit/fixtures/zebra-7.3.0-mainnet-getblockchaininfo.json`
and `zebra-7.3.0-testnet-getblockchaininfo.json` hold the `getblockchaininfo`
responses of the certified Zebra image. Zinder relays the `upgrades` table in
them to wallets, and
`crates/zinder-source/tests/integration/compiled_upgrade_schedule.rs` checks
it against the schedule the pinned `zcash_protocol` cohort compiles in.
Record them again when the certified Zebra image or the cohort changes.

1. Start the pinned image on each network. The node answers before it syncs a
   block, so it needs no state.

   ```bash
   zebra_image=docker.io/zfnd/zebra:7.3.0@sha256:c1c46dc115a080ac9c760da3d279038e5f108b58929c5c97c70c4a3a3ffc4d9e
   for network in Mainnet Testnet; do
     docker run -d --name "zebra-schedule-${network,,}" \
       -p "127.0.0.1:$([[ $network == Mainnet ]] && echo 48232 || echo 48233):8232" \
       -e ZEBRA_NETWORK__NETWORK="$network" \
       -e ZEBRA_RPC__LISTEN_ADDR=0.0.0.0:8232 \
       -e ZEBRA_RPC__ENABLE_COOKIE_AUTH=false \
       "$zebra_image"
   done
   ```

2. Record each response once the RPC port answers. Name the files after the
   Zebra version the node reports.

   ```bash
   for pair in 48232:mainnet 48233:testnet; do
     curl -s -H 'content-type: application/json' \
       -d '{"jsonrpc":"2.0","id":1,"method":"getblockchaininfo","params":[]}' \
       "http://127.0.0.1:${pair%%:*}" | jq . \
       > "crates/zinder-testkit/fixtures/zebra-7.3.0-${pair##*:}-getblockchaininfo.json"
   done
   docker rm -f zebra-schedule-mainnet zebra-schedule-testnet
   ```

3. If the version changed, point `ZEBRA_MAINNET_BLOCKCHAIN_INFO` and
   `ZEBRA_TESTNET_BLOCKCHAIN_INFO` in
   `crates/zinder-testkit/src/network_upgrade_fixtures.rs` at the new files
   and delete the old ones.
4. Run the schedule tests:

   ```bash
   cargo nextest run -p zinder-source -E 'test(/compiled_upgrade_schedule/)'
   ```

   A failure lists each upgrade whose branch id or height differs from the
   cohort. Do not edit the fixture to pass. A difference means the node and
   wallet releases disagree on the schedule, and wallets built on the cohort
   would refuse to start against that node.
