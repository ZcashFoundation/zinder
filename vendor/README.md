# Vendored crates

Zinder builds one third-party crate from a local copy: `rust-rocksdb`. The
root `Cargo.toml` replaces the crates.io release with this copy through
`[patch.crates-io]` and excludes it from the workspace, so Zinder's lints,
formatting rules, and tests do not apply to it. Nothing in this directory is
published.

## rust-rocksdb 0.54.1

| Field | Value |
| --- | --- |
| Crate | [`rust-rocksdb` 0.54.1](https://crates.io/crates/rust-rocksdb/0.54.1) |
| Archive | `https://static.crates.io/crates/rust-rocksdb/rust-rocksdb-0.54.1.crate` |
| Archive SHA-256 | `041b42ce3c02418e884427769f5ca4be74a33e9118d9f171c0016ab796bd075a` |
| Upstream commit | [`zaidoon1/rust-rocksdb@59acdab`](https://github.com/zaidoon1/rust-rocksdb/tree/59acdabcdd6487c21249725ccf7e13349170b4ce) (from the archive's `.cargo_vcs_info.json`) |
| License | Apache-2.0, in [`rust-rocksdb/LICENSE`](rust-rocksdb/LICENSE) |

The SHA-256 is the checksum `Cargo.lock` recorded for the registry release.
With the patch entry, `Cargo.lock` lists the crate without a source or a
checksum, so this record and `scripts/check-vendored-rust-rocksdb.sh` keep it.

`rust-rocksdb/` holds `Cargo.toml`, `LICENSE`, and `src/` from that archive,
byte for byte, apart from the change in
[`rust-rocksdb.patch`](rust-rocksdb.patch). The archive's other files are left
out because the build does not read them: `.cargo_vcs_info.json`,
`Cargo.toml.orig`, `Cargo.lock`, `rust-toolchain.toml`, `scripts/`, and the
Markdown files at its root. The archive has no `NOTICE` file.
`rust-librocksdb-sys`, which builds RocksDB itself, still comes from
crates.io.

### The change

`rust-rocksdb` calls `std::fs::create_dir_all` on the database path before
every open, a read-only one included. A read-only open of a path that holds
no database therefore creates that directory and every missing parent, and
then fails because `CURRENT` is missing. The patch skips the call for
read-only opens. RocksDB itself reports the missing database, and it already
creates the directory when `create_if_missing` is set. Read-write, secondary,
TTL, and trim-history opens keep the call. Zinder's bounded read-only probes
rely on this so they never recreate a store moved or removed while they open
it; [Storage backend](../docs/architecture/storage-backend.md) describes that
contract and its limits.

### Check, update, or remove the copy

```bash
scripts/check-vendored-rust-rocksdb.sh
```

The script downloads the archive (or reads one given with `--crate`), checks
its SHA-256, extracts the vendored files, applies `rust-rocksdb.patch`, and
requires the result to match `rust-rocksdb/` exactly.

When an upstream release skips the directory for read-only opens, remove the
copy: delete `vendor/`, the `[patch.crates-io]` and `exclude`
entries in the root `Cargo.toml`, the check script and its CI step, and the
`vendor/rust-rocksdb/**` patterns in `scripts/ci-pr-scope.py`, raise the
`rust-rocksdb` requirement to that release, and run `cargo update -p
rust-rocksdb`. The read-only open tests in
`crates/zinder-store/src/kv/rocksdb/tests/read_only_open.rs` must still pass.

To move to another release before then, extract the new archive's
`Cargo.toml`, `LICENSE`, and `src/` into `rust-rocksdb/`, apply the patch,
regenerate `rust-rocksdb.patch` from the crate root with `diff -u
--suppress-blank-empty --label a/src/db.rs --label b/src/db.rs`, and update the version, archive
URL, checksum, and commit above and in the check script.
