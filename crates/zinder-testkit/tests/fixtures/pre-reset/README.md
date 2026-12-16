# Pre-reset source fixtures

These fixtures freeze what Zinder writes before the version 1 format reset
([#1106](https://github.com/ZcashFoundation/zinder/issues/1106)). A migration
or admission check can restore them as recognized legacy sources. Do not
regenerate or edit them. `provenance.json` records each file's SHA-256, and
the tests refuse any change.

| File | Source | Writer |
| --- | --- | --- |
| `canonical-rocksdb.json` | RocksDB canonical store, schema 9 | Checkpointed scenario: one sealed segment at 4096, a reorg that spends a script and a post-quantum output, a Sapling subtree, a mempool event, recorded spent outputs |
| `wallet-rocksdb.json` | RocksDB wallet projection, schema 6 | Built from the canonical scenario |
| `materialized-views-rocksdb.json` | View container 2 and all 18 bundled views | Tailer replay of a five-block chain with complete history and a reorg |
| `edge-snapshot.json` | Signed `zinder-edge-snapshot.v1` | Exported at a settled, 4096-aligned tip with a public test key |
| `postgres-canonical.json` | PostgreSQL canonical schema 13: DDL, rows, segment blobs | Four blocks in two-block segments, a live append, and a replacement, from the `ci-postgres` test in `zinder-postgres` |
| `postgres-wallet.json` | PostgreSQL wallet projection schema 6: DDL and rows | `PostgresWalletStore` from a checkpoint at 100, with an append, a reorg at 102, and an append that settles 102 |
| `recovery-archive.json` | State-bundle format 2 and recovery-archive format 1 manifests | The `zinder backup` end-to-end test in `services/zinder` |

## Format

Each RocksDB source holds every column family's rows as hex `[key, value]`
pairs in key order, plus the files the store keeps beside its engine files,
such as manifests and settled segments. Logical rows carry no engine session
identifiers, so the copies stay small and diffable. To restore one, put the
rows into a fresh store and copy the files back. Each PostgreSQL source holds
the production DDL and every table's rows as `row_to_json` objects.

`provenance.json` records, for each fixture:

- the version constants the writer stamped;
- every version number the frozen bytes carry, keyed by where it is read;
- how a classifier recognizes the source before decoding records;
- the byte ranges or columns the writer randomizes, such as the canonical
  cursor authentication key or a wall-clock update time.

Several sources carry a version 1 that predates the frozen header: the edge
snapshot format, the recovery-archive format, the canonical sequence digest,
the PostgreSQL construction manifest, the wallet accumulator, the segment
artifacts, and four view schemas. A reset version 1 must be told apart by its
header, never by the number alone.

## Evidence

The fixtures are labeled `candidate`. The test writers of the source commit
produced them, not a published release binary. Equivalence with a release
binary and restoration of a backup's full physical payload are left to
[#1108](https://github.com/ZcashFoundation/zinder/issues/1108).

## Checks

The tests in `crates/zinder-testkit/tests/integration/pre_reset_sources/`,
`crates/zinder-postgres/tests/integration/postgres_canonical_store/pre_reset_source.rs`,
`crates/zinder-postgres/tests/integration/postgres/wallet_store/pre_reset_source.rs`,
and `services/zinder/tests/integration/projector_recovery/pre_reset.rs` check
three things:

- The frozen bytes match their digests and carry the recorded identity and
  versions. A parser independent of the production decoders and constants
  reads them, and the frozen records, not the live code, define inventories
  such as the view list. The same parser checks the bindings inside each
  source:
  - Each RocksDB canonical `store_control`, including the edge snapshot
    payload's, binds its frozen construction manifest bytes exactly once.
  - The signed edge snapshot manifest lists each frozen store file's size
    and digest.
  - Each PostgreSQL segment blob is named by the SHA-256 of its bytes, and
    the segment catalog names exactly those blobs with their lengths.
- The current writer produces the same bytes outside the recorded volatile
  ranges. RocksDB writes the host name into each table file, so the staged
  SST sizes in a canonical construction manifest, and the manifest digest
  that `store_control` binds, depend on the host. The checks handle the host
  as follows:
  - Canonical: moving every staged size by one shift, at most 256 bytes,
    must reproduce the frozen manifest bytes exactly. The fresh digest must
    bind the fresh manifest. Everything else compares exactly.
  - Edge snapshot: the export directory must hold exactly
    `canonical-rocksdb`, `manifest.v1.json`, and `manifest.v1.sig`, names
    the test freezes rather than reads from the exporter. Every inventory
    entry, engine files included, must have
    exactly a payload path, a byte count, and a 32-byte digest. The check
    then leaves out the RocksDB table, log, `MANIFEST`, and `OPTIONS` files,
    whose numbers change between sessions. Each other listed size and digest
    must match the payload's bytes. Only the construction manifest's size
    and digest may differ from the frozen manifest, because the canonical
    check verifies its bytes.
  - Backup: the fresh manifests must first bind each other, the payload
    inventory, and the copied construction and segments manifests. Every
    digest must be lowercase hexadecimal. The segments manifest's entry must
    equal the frozen one. One staged size shift must reproduce the frozen
    construction manifest's size and digests. The check then compares the
    field layout and every field outside the database identities,
    host-dependent digests, and physical file inventory.
- The current production reader admits the restored copy and answers as the
  writer's store does. For the views, the production readers decode block
  summaries, transaction history, and an outpoint spend from both stores.
  The decoded values must equal each other and the facts the scenario fixes:
  parent links, which transactions sit at which heights, the displaced
  coinbase's absence, and the payment's spend. Edge snapshot and backup
  manifests are verified or decoded instead, because their physical payload
  is not frozen.

A change that resets a format keeps the frozen source and the identity
check. It replaces the writer and admission checks with the admission
decision for the recognized legacy source.

To capture a missing fixture, run the capture command in `provenance.json`.
The PostgreSQL sources also need `ZINDER_TEST_POSTGRES_DATABASE_URL`.
Capture never overwrites an existing file, and it writes draft provenance
entries to the ignored `.tmp/pre-reset-provenance/`.
