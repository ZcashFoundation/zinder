# Storage benchmark environment

> **Maintainer benchmark.** This harness compares RocksDB and PostgreSQL for canonical replay-record round trips. PostgreSQL is not a production Zinder storage backend. Operators deploying Zinder should follow [Deploying Zinder](../docs/runbooks/deploying.md).

`docker-compose.storage-benchmark.yml` compares RocksDB and PostgreSQL from one immutable `zinder-bench` image and one captured fixture. Each canonical-replay arm writes every `CanonicalBlockFacts` replay envelope, reads every row back, recomputes the ordered sequence digest, and writes a completion marker only after that check passes. Canonical construction, compact blocks, tree positions, chain events, reorgs, the wallet store, and query serving are outside its scope. The `postgres-segmented` profile runs the segmented PostgreSQL campaign, which measures the ADR-0004 Decision 7 thresholds against fixture-fed RocksDB baselines; [Run a segmented PostgreSQL campaign](#run-a-segmented-postgresql-campaign) gives the procedure.

## Profiles

Measure throughput with one isolated profile at a time (`comparison` runs all three services together and is for integration checks only):

| Profile | Services | Budget |
| --- | --- | --- |
| `rocksdb` | `rocksdb-canonical-replay-storage` | 8 CPUs, 16 GiB |
| `postgres` | `postgres-canonical-replay-storage`, `postgres-database` | 8 CPUs, 16 GiB total (client 2 CPUs / 8 GiB; database 6 CPUs / 8 GiB) |
| `comparison` | All 3 canonical-replay services | Shared host resources |
| `postgres-segmented` | `rocksdb-segmented-baseline`, `rocksdb-segmented-streaming`, `postgres-segmented-build`, `postgres-segmented-attach-direct`, `postgres-segmented-attach-pooled`, `postgres-database`, `postgres-pgbouncer` | 13.5 CPUs / 23.5 GiB per engine: each RocksDB container gets all of it, and the PostgreSQL client (7.5 CPUs / 15.5 GiB) and database (6 CPUs / 8 GiB) split it. `PgBouncer` adds 0.5 CPUs / 512 MiB for pooled runs |

Component limits in PostgreSQL reports must sum to the reported arm total. The fixture (read-only) and reports are host bind mounts; each store uses its own named volume. PostgreSQL keeps logged tables, `fsync`, full-page writes, and synchronous commit enabled (OS temporary files only on `tmpfs`). If you change the database memory limit, update its settings and keep the rendered Compose model with the evidence.

## Prepare the environment

Run from the repository root. Copy the example env file and create a results directory writable by UID 10001:

```bash
cp deploy/.env.storage-benchmark.example /tmp/zinder-storage-benchmark.env
mkdir -p benchmark-results
```

From a clean, committed worktree, build an immutable image and append its provenance (`@sha256:<64-hex>` registry references are also accepted; mutable tags such as `latest` are rejected):

```bash
test -z "$(git status --porcelain)"
: "${ZINDER_BENCH_RUNNER_ID:?export the immutable runner profile identity}"
: "${ZINDER_BENCH_RUNNER_HOST:?export a name for this host, unique within the campaign}"
: "${ZINDER_BENCH_STORAGE_CLASS:?export the measured storage class identity}"
: "${ZINDER_BENCH_TRIAL_ID:?export a unique trial label such as trial-01}"
: "${ZINDER_BENCH_FIXTURE_CACHE_POLICY:?export warm or cold after applying the runbook policy}"
software_revision="$(git rev-parse HEAD)"
export ZINDER_BENCH_SOFTWARE_REVISION="$software_revision"
image_tag="zinder-bench:${software_revision}"
image_id_file="/tmp/zinder-bench-${software_revision}.iid"

rm -f "$image_id_file"
docker build \
  --file deploy/Dockerfile \
  --target zinder-bench \
  --tag "$image_tag" \
  --iidfile "$image_id_file" \
  .
image_reference="$(sed -n '1p' "$image_id_file")"
test "${#image_reference}" -eq 71

printf 'ZINDER_BENCH_IMAGE=%s\n' "$image_reference" \
  >> /tmp/zinder-storage-benchmark.env
printf 'ZINDER_BENCH_SOFTWARE_REVISION=%s\n' "$software_revision" \
  >> /tmp/zinder-storage-benchmark.env
printf 'ZINDER_BENCH_RUNNER_ID=%s\n' "$ZINDER_BENCH_RUNNER_ID" \
  >> /tmp/zinder-storage-benchmark.env
printf 'ZINDER_BENCH_RUNNER_HOST=%s\n' "$ZINDER_BENCH_RUNNER_HOST" \
  >> /tmp/zinder-storage-benchmark.env
printf 'ZINDER_BENCH_STORAGE_CLASS=%s\n' "$ZINDER_BENCH_STORAGE_CLASS" \
  >> /tmp/zinder-storage-benchmark.env
printf 'ZINDER_BENCH_TRIAL_ID=%s\n' "$ZINDER_BENCH_TRIAL_ID" \
  >> /tmp/zinder-storage-benchmark.env
printf 'ZINDER_BENCH_FIXTURE_CACHE_POLICY=%s\n' "$ZINDER_BENCH_FIXTURE_CACHE_POLICY" \
  >> /tmp/zinder-storage-benchmark.env
```

## Validate the Compose model

Check the rendered Compose config and profiles (`comparison`, `postgres`, `rocksdb`):

```bash
ZINDER_BENCH_IMAGE=sha256:0000000000000000000000000000000000000000000000000000000000000000 \
ZINDER_BENCH_SOFTWARE_REVISION=config-validation \
ZINDER_BENCH_RUNNER_ID=config-validation \
ZINDER_BENCH_RUNNER_HOST=config-validation \
ZINDER_BENCH_STORAGE_CLASS=config-validation \
ZINDER_BENCH_TRIAL_ID=config-validation \
ZINDER_BENCH_FIXTURE_CACHE_POLICY=warm \
docker compose \
  --env-file /tmp/zinder-storage-benchmark.env \
  -f deploy/bench/docker-compose.storage-benchmark.yml \
  --profile comparison \
  config --quiet

ZINDER_BENCH_IMAGE=sha256:0000000000000000000000000000000000000000000000000000000000000000 \
ZINDER_BENCH_SOFTWARE_REVISION=config-validation \
ZINDER_BENCH_RUNNER_ID=config-validation \
ZINDER_BENCH_RUNNER_HOST=config-validation \
ZINDER_BENCH_STORAGE_CLASS=config-validation \
ZINDER_BENCH_TRIAL_ID=config-validation \
ZINDER_BENCH_FIXTURE_CACHE_POLICY=warm \
docker compose \
  --env-file /tmp/zinder-storage-benchmark.env \
  -f deploy/bench/docker-compose.storage-benchmark.yml \
  config --profiles
```

## Run the RocksDB arm

Start from an empty volume (both existing stores and existing output paths are refused):

```bash
docker compose \
  --env-file /tmp/zinder-storage-benchmark.env \
  -f deploy/bench/docker-compose.storage-benchmark.yml \
  --profile comparison down --volumes --remove-orphans

docker compose \
  --env-file /tmp/zinder-storage-benchmark.env \
  -f deploy/bench/docker-compose.storage-benchmark.yml \
  --profile rocksdb run --rm --no-deps \
  --user 0:0 --entrypoint /bin/sh rocksdb-canonical-replay-storage -ceu '
    test -z "$(ls -A /var/lib/zinder)"
    chown 10001:10001 /var/lib/zinder
  '

docker compose \
  --env-file /tmp/zinder-storage-benchmark.env \
  -f deploy/bench/docker-compose.storage-benchmark.yml \
  --profile rocksdb run --rm --no-deps rocksdb-canonical-replay-storage
```

The arm builds one sorted external SST file, ingests it, validates the replay sequence, writes its completion marker, and reopens the store for a second validation pass, writing:

- `rocksdb-canonical-replay-storage-${ZINDER_BENCH_SOFTWARE_REVISION}-${ZINDER_BENCH_TRIAL_ID}.json` (report)
- `rocksdb-canonical-replay-storage-${ZINDER_BENCH_SOFTWARE_REVISION}-${ZINDER_BENCH_TRIAL_ID}.resources.json` (cgroup `memory.current`, exact `memory.peak`, and sampled disk under `/var/lib/zinder`)

Keep `ZINDER_BENCH_RESOURCE_SAMPLE_INTERVAL_SECONDS` fixed across a campaign; disk sampling uses recursive `du`, so compare observer-on and observer-off smoke runs before relying on peak disk evidence.

## Run the PostgreSQL arm

The client reads `ZINDER_BENCH_POSTGRES_DATABASE_URL` inside its container using SCRAM-SHA-256 without TLS on the isolated benchmark network (`127.0.0.1:55432` with public local-only credentials `zinder_bench` / `zinder_bench_local_only`; point only at a database you control):

```bash
docker compose \
  --env-file /tmp/zinder-storage-benchmark.env \
  -f deploy/bench/docker-compose.storage-benchmark.yml \
  --profile comparison down --volumes --remove-orphans

docker compose \
  --env-file /tmp/zinder-storage-benchmark.env \
  -f deploy/bench/docker-compose.storage-benchmark.yml \
  --profile postgres up -d --wait postgres-database

docker compose \
  --env-file /tmp/zinder-storage-benchmark.env \
  -f deploy/bench/docker-compose.storage-benchmark.yml \
  exec -T postgres-database sh -ceu '
    pg_isready --username "$POSTGRES_USER" --dbname "$POSTGRES_DB"
    psql --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
      --set ON_ERROR_STOP=1 \
      --command "SHOW server_version;" \
      --command "SELECT current_database();"
  '

docker compose \
  --env-file /tmp/zinder-storage-benchmark.env \
  -f deploy/bench/docker-compose.storage-benchmark.yml \
  --profile postgres run --rm --no-deps postgres-canonical-replay-storage

docker compose \
  --env-file /tmp/zinder-storage-benchmark.env \
  -f deploy/bench/docker-compose.storage-benchmark.yml \
  --profile postgres stop postgres-database
```

The arm streams the fixture via binary `COPY` in one transaction (`lz4` for large encodings), builds its primary-key index, validates the sequence, and writes three files (wait for `postgres-database` to stop so both resource files exist):

- `postgres-canonical-replay-storage-${ZINDER_BENCH_SOFTWARE_REVISION}-${ZINDER_BENCH_TRIAL_ID}.json`
- `postgres-canonical-replay-storage-client-${ZINDER_BENCH_SOFTWARE_REVISION}-${ZINDER_BENCH_TRIAL_ID}.resources.json`
- `postgres-canonical-replay-storage-database-${ZINDER_BENCH_SOFTWARE_REVISION}-${ZINDER_BENCH_TRIAL_ID}.resources.json`

Formal services require a private cgroup v2 namespace, readable `memory.current` and `memory.peak`, and a sampleable volume root.

## Run the PostgreSQL driver integration gate

Tests the Rust driver path against a fresh database (matching CI `ci-postgres`):

```bash
docker compose \
  --env-file /tmp/zinder-storage-benchmark.env \
  -f deploy/bench/docker-compose.storage-benchmark.yml \
  --profile postgres down --volumes --remove-orphans

docker compose \
  --env-file /tmp/zinder-storage-benchmark.env \
  -f deploy/bench/docker-compose.storage-benchmark.yml \
  --profile postgres up -d --wait postgres-database

ZINDER_TEST_POSTGRES_DATABASE_URL='postgresql://zinder_bench:zinder_bench_local_only@127.0.0.1:55432/zinder_bench' \
  cargo nextest run -p zinder-bench --profile=ci-postgres --run-ignored=all

docker compose \
  --env-file /tmp/zinder-storage-benchmark.env \
  -f deploy/bench/docker-compose.storage-benchmark.yml \
  --profile postgres down --volumes --remove-orphans
```

## Run a comparison campaign

For evidence beyond a single smoke pair:

1. Run on an idle host with fixed fixture, images, resource partition, storage class, revision, and preparation concurrency.
2. Fix `ZINDER_BENCH_FIXTURE_CACHE_POLICY` (`warm` by reading every fixture file untimed before each arm, or `cold` only if you reset host/VM page caches before every arm and record how).
3. Run at least five fresh-volume pairs with unique `ZINDER_BENCH_TRIAL_ID` values, alternating which arm runs first.
4. Record each completed pair in a tab-separated ledger beside the reports:

   <!-- markdownlint-disable MD010 -->

   ```text
   rocksdb_report	rocksdb_resources	postgres_report	postgres_client_resources	postgres_database_resources
   rocksdb-canonical-replay-storage-REV-trial-01.json	rocksdb-canonical-replay-storage-REV-trial-01.resources.json	postgres-canonical-replay-storage-REV-trial-01.json	postgres-canonical-replay-storage-client-REV-trial-01.resources.json	postgres-canonical-replay-storage-database-REV-trial-01.resources.json
   ```

   <!-- markdownlint-enable MD010 -->

5. Validate the campaign (checks >=5 pairs, alternation, provenance, digests, and observer alignment) and write the summary:

   ```bash
   scripts/validate-storage-benchmark-campaign.sh \
     benchmark-results/campaign.tsv \
     > benchmark-results/campaign-summary.json
   ```

## Compare the reports

Both reports must show `fixture_sequence_digest_match: true` and matching provenance. Evaluate whole-arm wall time, physical bytes, digest equality, and resource partitions together (`sampled_whole_arm_memory_peak_bytes` aligns client + database samples within one interval rather than summing asynchronous `memory.peak` values; `sampled_whole_arm_storage_peak_bytes` tracks volume high water alongside `round_trip.storage`).

```bash
jq '{
  measurement_kind,
  candidate: .storage_candidate.id,
  topology: .storage_candidate.topology,
  fixture_digest: .fixture.canonical_block_facts_digest_evidence.sequence_digest_sha256,
  persisted_digest: .round_trip.persisted_sequence_digest.sha256,
  digest_match: .round_trip.fixture_sequence_digest_match,
  replay_format_version: .round_trip.replay_format_version,
  semantic_replay_validated: .round_trip.semantic_replay_validated,
  blocks: .round_trip.block_count,
  wall_clock_seconds: .round_trip.wall_clock_seconds,
  blocks_per_second: .round_trip.blocks_per_second,
  benchmark_client_peak_rss: .round_trip.benchmark_client_peak_rss,
  phases: {
    storage_initialization: .round_trip.storage_initialization_wall_clock_seconds,
    replay_preparation: .round_trip.replay_preparation_wall_clock_seconds,
    replay_persistence: .round_trip.replay_persistence_wall_clock_seconds,
    index_construction: .round_trip.index_construction_wall_clock_seconds,
    storage_optimization: .round_trip.storage_optimization_wall_clock_seconds,
    validation: .round_trip.validation_wall_clock_seconds,
    publication: .round_trip.publication_wall_clock_seconds,
    fresh_reader_validation: .round_trip.fresh_reader_validation_wall_clock_seconds,
    storage_measurement: .round_trip.storage_measurement_wall_clock_seconds,
    unattributed: .round_trip.unattributed_wall_clock_seconds
  },
  physical_storage_bytes: .round_trip.physical_storage_bytes,
  runner: .provenance.runner
}' \
  benchmark-results/rocksdb-canonical-replay-storage-*.json \
  benchmark-results/postgres-canonical-replay-storage-*.json
```

## Check integration with the comparison profile

Do not publish throughput from `comparison` (shared budgets):

```bash
docker compose \
  --env-file /tmp/zinder-storage-benchmark.env \
  -f deploy/bench/docker-compose.storage-benchmark.yml \
  --profile comparison up -d --wait postgres-database

docker compose \
  --env-file /tmp/zinder-storage-benchmark.env \
  -f deploy/bench/docker-compose.storage-benchmark.yml \
  --profile comparison run --rm --no-deps \
  --user 0:0 --entrypoint /bin/sh rocksdb-canonical-replay-storage -ceu '
    test -z "$(ls -A /var/lib/zinder)"
    chown 10001:10001 /var/lib/zinder
  '

docker compose \
  --env-file /tmp/zinder-storage-benchmark.env \
  -f deploy/bench/docker-compose.storage-benchmark.yml \
  --profile comparison run --rm --no-deps rocksdb-canonical-replay-storage

docker compose \
  --env-file /tmp/zinder-storage-benchmark.env \
  -f deploy/bench/docker-compose.storage-benchmark.yml \
  --profile comparison run --rm --no-deps postgres-canonical-replay-storage
```

## Run a segmented PostgreSQL campaign

The [segmented arm](../services/zinder-bench/README.md#8-compare-the-segmented-postgresql-arm-with-rocksdb) describes the measurement and the campaign rules; these steps run it in Compose. Compose measures only the stored set without raw blocks: RocksDB keeps `--raw-blob-retention none` and PostgreSQL builds without `--full-blocks`. Compare the full-block set with the CLI commands that section gives. One campaign stores one set, and the campaign validator rejects a ledger that mixes them. Both engines get the same aggregate envelope of 13.5 CPUs and 23.5 GiB. Each RocksDB container gets all of it, and the PostgreSQL client and database split it, so their limits must sum to the RocksDB limits. `PgBouncer` runs beside them for pooled runs, so the host needs at least 14 CPUs and 24 GiB of memory. On a smaller host, scale `ZINDER_BENCH_SEGMENTED_ARM_*`, `ZINDER_BENCH_SEGMENTED_POSTGRES_CLIENT_*`, `ZINDER_BENCH_POSTGRES_DATABASE_*`, and `ZINDER_BENCH_SEGMENTED_POSTGRES_POOLED_TOTAL_*` together so the client and database still sum to the arm and the pooled total is the arm plus `PgBouncer`, size the database settings to its memory limit, and record a new `ZINDER_BENCH_RUNNER_ID`. The PostgreSQL data volume needs room for the build database plus the copies one attach run uses, each about the build's `footprint.total_storage_bytes`, plus `max_wal_size`. The env example's `ZINDER_BENCH_SEGMENTED_TIP_PHASE_LAYOUT=replayed-on-copies` uses two copies, so the volume needs about three times the build; `split` uses one copy. Docker keeps every named volume under its data root (`docker info --format '{{.DockerRootDir}}'`), so that root must sit on the storage class recorded in `ZINDER_BENCH_STORAGE_CLASS` and have that room; a boot disk usually has neither. Every PostgreSQL run connects as `ZINDER_BENCH_POSTGRES_USER`, which needs superuser or `pg_monitor` membership to list `pg_wal`, and with `replayed-on-copies` also superuser or `pg_checkpoint` membership for the `CHECKPOINT` between the copies. The database container creates that user as its bootstrap superuser, so Compose needs no grant; against another server, a run whose role lacks either fails before it reads the fixture. Capture the build fixture and the tip fixture with their replay plans as that section's campaign steps show, then add their paths to the env file and keep everything else fixed for the whole campaign:

```bash
printf 'ZINDER_BENCH_FIXTURE_PATH=%s\n' "$PWD/fixtures/mainnet-build" \
  >> /tmp/zinder-storage-benchmark.env
printf 'ZINDER_BENCH_TIP_FIXTURE_PATH=%s\n' "$PWD/fixtures/mainnet-tip" \
  >> /tmp/zinder-storage-benchmark.env
```

A campaign runs its trials one after another on one host, or one trial per host on identical hosts at the same time. Every host uses the same `ZINDER_BENCH_RUNNER_ID`, storage class, image, fixtures, and env file, and sets its own `ZINDER_BENCH_RUNNER_HOST`, which every report records as `provenance.runner.host_id`. The campaign validator checks overlap on each host's own timeline, so parallel hosts validate, and it requires each trial to stay on one host.

Each trial uses three Compose projects, one at a time: one for the RocksDB runs and one per PostgreSQL major version. Only one database runs at once, so each version gets the host port and a clean data volume, and its database writes its own resource evidence file:

```bash
compose() {
  docker compose \
    --env-file /tmp/zinder-storage-benchmark.env \
    -f deploy/bench/docker-compose.storage-benchmark.yml \
    --profile postgres-segmented "$@"
}
readers_list=(4 16 32)
layout="$(sed -n 's/^ZINDER_BENCH_SEGMENTED_TIP_PHASE_LAYOUT=//p' /tmp/zinder-storage-benchmark.env | tail -n 1)"
```

For each trial, export a new `ZINDER_BENCH_TRIAL_ID` that ends in a zero-padded trial number, such as `trial-01`, then run the RocksDB build and one RocksDB stream per reader count from an empty volume. The streams do not evict pages; like the PostgreSQL attach runs, they read the exact range once with one reader before the timed pass. The PostgreSQL build reuses the block-preparation concurrency of the RocksDB build:

```bash
export ZINDER_BENCH_PROJECT_NAME=zinder-segmented-rocksdb
compose down --volumes --remove-orphans
compose run --rm --no-deps --user 0:0 --entrypoint /bin/sh rocksdb-segmented-baseline -ceu '
  test -z "$(ls -A /var/lib/zinder)"
  chown 10001:10001 /var/lib/zinder
'
compose run --rm --no-deps rocksdb-segmented-baseline
for readers in "${readers_list[@]}"; do
  ZINDER_BENCH_SEGMENTED_STREAMING_READERS="$readers" \
    compose run --rm --no-deps rocksdb-segmented-streaming
done
compose down --volumes --remove-orphans
concurrency="$(jq '.resource_limits.block_prepare_concurrency' \
  "benchmark-results/rocksdb-storage-lifecycle-${ZINDER_BENCH_SOFTWARE_REVISION}-${ZINDER_BENCH_TRIAL_ID}.json")"
[[ "$concurrency" =~ ^[1-9][0-9]*$ ]]
```

Then run each PostgreSQL major version in its own project. Odd trials run PostgreSQL 18 first and even trials run 17 first, because the campaign validator requires the first version to alternate between consecutive trial IDs. Pass the version's image pin from the env example, build once, and attach every reader configuration to its own copies of the build database: with `replayed-on-copies`, the uncontended phase follows every tip block on the second copy and the contended phase replays the same blocks on the first. The build ends with `VACUUM (FREEZE)` of its tables, so autovacuum of the template does not run during the attach runs, and each attach run waits until no vacuum runs in the cluster. The `PgBouncer` service forwards any database name and answers its health check from the admin console, and the database health check probes the `postgres` database, so nothing holds a connection to the template:

```bash
run_postgres_version() {
  local major="$1"
  export ZINDER_BENCH_POSTGRES_IMAGE="$2"
  export ZINDER_BENCH_PROJECT_NAME="zinder-segmented-pg${major}"
  export ZINDER_BENCH_POSTGRES_DATABASE_COMPONENT="postgres-segmented-pg${major}-database"
  compose down --volumes --remove-orphans
  compose run --rm --no-deps --user 0:0 --entrypoint /bin/sh postgres-segmented-build -ceu '
    test -z "$(ls -A /var/lib/zinder/segment-blobs)"
    chown 10001:10001 /var/lib/zinder/segment-blobs
  '
  compose up -d --wait postgres-database postgres-pgbouncer
  ZINDER_BENCH_SEGMENTED_BLOCK_PREPARE_CONCURRENCY="$concurrency" \
  ZINDER_BENCH_SEGMENTED_RUN_LABEL="pg${major}-build" \
    compose run --rm --no-deps postgres-segmented-build
  for mode in direct pooled; do
    for readers in "${readers_list[@]}"; do
      local copy="zinder_attach_${mode}_${readers}" uncontended=""
      local copies=("$copy")
      if [[ "$layout" == replayed-on-copies ]]; then
        uncontended="${copy}_uncontended"
        copies+=("$uncontended")
      fi
      for database in "${copies[@]}"; do
        compose exec -T postgres-database psql --username zinder_bench --dbname postgres \
          --set ON_ERROR_STOP=1 \
          --command "CREATE DATABASE ${database} TEMPLATE zinder_bench STRATEGY FILE_COPY"
      done
      ZINDER_BENCH_SEGMENTED_BLOCK_PREPARE_CONCURRENCY="$concurrency" \
      ZINDER_BENCH_SEGMENTED_RUN_LABEL="pg${major}-attach-${mode}-${readers}" \
      ZINDER_BENCH_SEGMENTED_CONCURRENT_READERS="$readers" \
      ZINDER_BENCH_SEGMENTED_ATTACH_DATABASE="$copy" \
      ZINDER_BENCH_SEGMENTED_UNCONTENDED_ATTACH_DATABASE="$uncontended" \
        compose run --rm --no-deps "postgres-segmented-attach-${mode}"
      for database in "${copies[@]}"; do
        compose exec -T postgres-database psql --username zinder_bench --dbname postgres \
          --set ON_ERROR_STOP=1 --command "DROP DATABASE ${database} WITH (FORCE)"
      done
    done
  done
  compose down --volumes --remove-orphans
}
postgres18=postgres:18.7-bookworm@sha256:e742a2668255221388004f3a42b6150a2103f5054ab3a4a93ae9e4f01e551c35
postgres17=postgres:17.10-bookworm@sha256:9b18b78397054fce88a9552e9d5a3ad5bb7fd258c5b3cc1c5028e46373d6ea8f
trial_number="${ZINDER_BENCH_TRIAL_ID##*-}"
if (( 10#$trial_number % 2 == 1 )); then
  run_postgres_version 18 "$postgres18"
  run_postgres_version 17 "$postgres17"
else
  run_postgres_version 17 "$postgres17"
  run_postgres_version 18 "$postgres18"
fi
```

Each attach run streams the build's range at its reader count against the trial's RocksDB stream at the same count. Each run writes its report and `<report>.phases.jsonl` to `benchmark-results/`. The phase log lists every tip commit with its height and operation times, and the report lists each phase's five slowest commits.

When the trials ran on several hosts, copy every host's `benchmark-results/` into one directory. Declare the matrix the campaign ran in `segmented-matrix.json`, with the values of the env file and the fixtures; [Run a campaign](../services/zinder-bench/README.md#run-a-campaign) describes every key:

```json
{
  "postgres_majors": [17, 18],
  "reader_counts": [4, 16, 32],
  "build_first_height": 1,
  "build_tip_height": 3592947,
  "streaming_start_height": 419200,
  "commit_samples_per_phase": 200,
  "mempool_churn_txs_per_block": 8,
  "tip_phase_layout": "replayed-on-copies",
  "minimum_trials": 3
}
```

List every report in one ledger and validate the campaign against the matrix. The validator checks every report alone, the RocksDB build with the lifecycle validator's `--fixture-fed` mode and each RocksDB stream for rates that its readers give, then recomputes every ratio from the linked RocksDB reports. It rejects a ledger that misses any cell of the matrix or any PostgreSQL report that lacks the `pg_wal` directory size:

<!-- markdownlint-disable MD010 -->

```text
trial_id	role	report
trial-01	rocksdb-build	rocksdb-storage-lifecycle-REV-trial-01.json
trial-01	rocksdb-streaming	rocksdb-compact-block-range-16-REV-trial-01.json
trial-01	postgres-build	postgres-segmented-pg18-build-REV-trial-01.json
trial-01	postgres-attach	postgres-segmented-pg18-attach-pooled-16-REV-trial-01.json
```

<!-- markdownlint-enable MD010 -->

```bash
scripts/validate-storage-benchmark-campaign.sh \
  --segmented-campaign benchmark-results/segmented-ledger.tsv \
  --matrix benchmark-results/segmented-matrix.json \
  > benchmark-results/segmented-campaign-summary.json
```

The campaign keeps known limits that its results must state: the PostgreSQL wallet is a provisional subset, so build and size passes are provisional; the PostgreSQL client gets only its share of the envelope for client-only work; every trial runs RocksDB first; and with `replayed-on-copies` the uncontended copy always runs first, separated from the contended copy by a `CHECKPOINT`. [Known limits](../services/zinder-bench/README.md#known-limits) gives each.

## Clean up

```bash
docker compose \
  --env-file /tmp/zinder-storage-benchmark.env \
  -f deploy/bench/docker-compose.storage-benchmark.yml \
  --profile comparison down --volumes --remove-orphans
```
