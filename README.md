# migrator

Workspace Rust untuk migrasi data MySQL → PostgreSQL dengan primary key yang
diremap ke UUIDv7, eksekusi chunked dan resumable, serta transform set-based
yang dijalankan di PostgreSQL.

Prioritas desain, berurutan: correctness relasi, idempotency, observability,
recoverability, bounded parallelism, lalu throughput.

Backlog implementasi ada di [docs/implementation-checklist.md](docs/implementation-checklist.md).

## Tujuan

- workspace Cargo yang terbagi menjadi crate-crate dengan tanggung jawab sempit;
- CLI surface untuk seluruh lifecycle operator;
- kontrak antar-crate yang jelas agar tiap area bisa dikembangkan dan diuji
  secara terpisah.

## Struktur workspace

```text
migrator/
  Cargo.toml
  crates/
    migrator-cli/       # CLI clap, binary `migrator`
    app/                # dispatcher tipis, bootstrap, operator context
    config/             # schema YAML, merge include, validasi
    planner/            # dependency DAG, topo stage, cycle detection
    scheduler/          # executor tokio bounded + limiter per resource class
    migrator/           # engine eksekusi (mode record + live)
    mysql_source/       # koneksi MySQL + chunk generator
    postgres_target/    # planning bootstrap, staging, mapping, target load
    sqlbuilder/         # builder SQL set-based yang aman identifier
    validator/          # cek count / mapping / relasi / orphan / agregat
    jobs/               # state machine job + repository file/PostgreSQL
    cdc/                # envelope event CDC + delta apply
    offline/            # bundle export/import COPY
    observability/      # structured log, masking, progress, error class
  docs/
    implementation-checklist.md
```

## Command

```bash
cargo run -p migrator-cli -- --help
cargo run -p migrator-cli -- plan
cargo run -p migrator-cli -- status --watch
cargo test --workspace
cargo check --workspace
```

Mode eksekusi dipilih lewat `MIGRATOR_EXECUTION_MODE` (`record` membangun dan
mencatat kontrak SQL; `live` mengeksekusinya ke MySQL + PostgreSQL).

## Catatan desain

- Binary bernama `migrator`; crate dipisah mengikuti lifecycle operator agar
  pengerjaan bisa per area tanggung jawab.
- Table large/huge selalu chunked; runtime hanya orkestrasi dan transform besar
  tetap set-based di PostgreSQL.
- Command destruktif (`cutover`, `rollback`) menolak jalan tanpa
  `--allow-destructive`.
- Secret hanya berasal dari environment atau `connection.yaml` lokal yang
  di-gitignore; DSN/password/token dimask dari seluruh output.
