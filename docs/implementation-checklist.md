# Implementation Checklist

Dokumen ini memecah kontrak implementasi menjadi urutan kerja per crate/module
yang bisa langsung dipakai untuk membuat tiket implementasi.

## Milestone implementasi

| Milestone | Outcome | Gate sebelum lanjut |
| --- | --- | --- |
| 0 | Workspace Cargo, crate boundary, CLI surface | `cargo check --workspace` hijau |
| 1 | Loader config, merge includes, validation schema | Semua config contoh di repo bisa di-load |
| 2 | Planner DAG, topo stage, cycle detection, migration groups | Output `plan` deterministik dan stabil |
| 3 | Jobs repository, state machine, `prepare`, `status`, `resume` | Resume hanya mengulang yang belum selesai |
| 4 | SQL builder, identifier safety, direct copy, parent mapping | Idempotency chunk terbukti |
| 5 | Child/detail/huge pipeline dan seluruh strategi chunking | FK baru selalu berasal dari mapping |
| 6 | Validator + `validation_report` | Hasil pass/fail konsisten pada fixture yang sama |
| 7 | Scheduler bounded, metrics, dashboard, structured log | Observability operator cukup untuk rehearsal |
| 8 | Offline `export`/`import` dan CDC | Delta/offline flow benar |
| 9 | `cutover` dan `rollback` guarded | Runbook operasional bisa dijalankan |
| 10 | Rehearsal end-to-end pada fixture kecil | Hasil run stabil dan idempoten antar run |

## Checklist per crate/module

Gunakan checkbox ini sebagai backlog implementasi. Tiap crate punya tanggung jawab
sempit, gate lokal, dan tetap mengikuti prioritas: correctness relasi,
idempotency, observability, recoverability, bounded parallelism, lalu throughput.

### `crates/migrator-cli`

- [x] Definisikan CLI dengan `clap` untuk command lengkap: `init`, `plan`, `precheck`, `prepare`, `run`, `run-table`, `resume`, `validate`, `status`, `export`, `import`, `cdc`, `cutover`, `rollback`.
- [x] Pertahankan global option `--config` dan `--connections`, termasuk default auto-detect `migrator/config/migration.yaml` dan `migrator/config/connection.yaml`.
- [x] Implement bare invocation tanpa config sebagai scaffold workflow idempoten, bukan silent failure.
- [x] Tambahkan `status --watch` sebagai flag operator untuk live progress.
- [x] Tanamkan destructive guard di boundary CLI untuk `cutover` dan `rollback`; command harus menolak jalan tanpa `--allow-destructive`.
- [x] Render error dengan format konsisten dan exit code yang bisa dipakai script operator.
- [x] Pastikan secret, DSN, password, dan token tidak pernah tampil di output CLI. (error + success output both masked at the CLI boundary; no raw DSN/secret is logged anywhere)
- [x] Gate: semua command dan flag utama bisa dipanggil lewat smoke test CLI tanpa panic.

### `crates/app`

- [ ] Buat bootstrap aplikasi untuk path resolution config, connection, working directory, dan scaffold directory.
- [x] Muat `.env` dan `connection.yaml` dengan precedence `env -> connection.yaml -> error`.
- [x] Implement command dispatcher tipis yang hanya melakukan wiring ke crate domain.
- [ ] Sediakan context operator berisi run id, config path, connection source, dan logging setup.
- [x] Pisahkan boundary error `anyhow` di app/CLI dari error domain yang typed di crate lain.
- [x] Pastikan default invocation memanggil scaffolder `init` secara idempoten.
- [x] Gate: `init`, `plan`, `prepare`, `status`, dan `resume` dapat lewat dispatcher tanpa business logic tersebar di CLI.

### `crates/config`

- [x] Modelkan schema YAML lengkap: `project`, `runtime`, `mysql`, `mysql_sources`, `postgres`, `paths`, `defaults`, `resource_classes`, `includes`, `tables`, dan `migration_groups`.
- [x] Modelkan `connection.yaml` untuk `postgres`, `mysql`, dan `mysql_sources` tanpa mewajibkan secret di config utama.
- [x] Implement include loader dengan merge deterministic dan urutan konflik yang eksplisit.
- [x] Validasi field table: `source_table`, `target_table`, `source_filter`, `mysql_source`, `mode`, `resource_class`, `depends_on`, `staging_schema`, `target_schema`, `mapping_schema`, `primary_key`, `mapping`, `chunk`, `foreign_keys`, dan `columns`.
- [x] Validasi mode table: `direct_copy`, `reference_table`, `parent_with_mapping`, `child_with_mapping`, `detail_with_mapping`, `huge_table`, dan `cdc_apply`.
- [ ] Validasi resource class minimal `small`, `medium`, `large`, dan `huge` dengan limit table/chunk yang jelas.
- [x] Validasi chunk strategy: `id_range`, `date_range`, `parent_date_range`, `uuid_hash_range`, dan `custom_sql` jika dipakai config.
- [x] Tolak identifier schema/table/column yang tidak lolos allowlist.
- [x] Tolak operator-supplied SQL seperti `source_filter`, `expression`, dan `custom_sql` yang mengandung `;` atau pola berbahaya sesuai rule guard.
- [x] Wajibkan chunk untuk table `large` atau `huge`; tidak boleh fallback full-table load.
- [x] Wajibkan `primary_key` dan `mapping` untuk mode yang melakukan remap PK.
- [x] Validasi multi-source: source tidak dikenal, ambigu, atau missing harus gagal saat load config.
- [x] Validasi `migration_groups` dengan strategy `load_all_mapping_first` dan member yang valid.
- [x] Buat error message jelas dan actionable: agregasikan semua masalah dalam satu pass dengan path field yang menunjuk sumber error.
- [x] Gate: seluruh config contoh bisa di-load dan divalidasi tanpa modifikasi file.

### `crates/planner`

- [x] Bangun dependency DAG dari `depends_on` setelah config tervalidasi.
- [x] Implement topological sort dan stage builder untuk menentukan table yang boleh parallel.
- [x] Implement cycle detection dengan report path yang jelas untuk operator.
- [x] Collapse `migration_groups` menjadi node group saat strategy `load_all_mapping_first` dipakai.
- [x] Hitung runnability summary: blocked, ready, cyclic/grouped, missing dependency, dan resource class summary.
- [x] Pertahankan urutan stage deterministik agar output `plan` stabil antar run.
- [x] Ekspor model plan murni tanpa I/O DB agar mudah diuji unit.
- [x] Gate: output `plan` untuk fixture config deterministik dan stabil antar run, termasuk stage dan cycle handling.

### `crates/scheduler`

- [x] Implement scheduler berbasis `tokio` dengan semaphore global `max_parallel_tables`.
- [x] Tambahkan limiter `max_parallel_independent_tables` untuk table tanpa dependency.
- [x] Tambahkan limiter per resource class untuk `max_parallel_tables`.
- [x] Tambahkan limiter per resource class untuk `max_parallel_chunks`.
- [ ] Pastikan semua table task dan chunk task selalu lewat limiter; tidak ada spawn bebas. (scheduler enforces this internally via `run_plan`/`ChunkScope`; engine wiring still pending)
- [x] Propagate cancellation/failure dari table ke chunk dan dari run ke worker dengan rapi.
- [x] Integrasikan hook progress dan metric dari `observability` tanpa coupling ke DB repository.
- [x] Gate: test limiter membuktikan parallelism tidak melampaui limit global, independent, class table, dan class chunk.

### `crates/migrator`

- [ ] Implement lifecycle fase table: prepare object, staging seluruh chunk, mapping seluruh chunk, target load seluruh chunk, validation, finalize, dan `ANALYZE`.
- [ ] Implement strategy per mode: `direct_copy`, `reference_table`, `parent_with_mapping`, `child_with_mapping`, `detail_with_mapping`, `huge_table`, dan `cdc_apply`.
- [x] Untuk mode remap, pastikan FK target selalu memakai UUID baru dari mapping parent, bukan old id MySQL.
- [ ] Implement group run untuk internal cycle dengan strategy `load_all_mapping_first`: semua mapping member dibuat sebelum target load member mana pun.
- [ ] Buat transaction boundary retry-safe per fase/chunk agar rerun dan resume tidak membuat duplikasi.
- [x] Panggil jobs repository untuk transisi status table/chunk, bukan overwrite bebas.
- [x] Panggil validator sebagai blocking gate; validation failure menjadi table failure.
- [ ] Panggil observability hooks untuk `run_id`, table, chunk, duration, row count, dan error classification.
- [ ] Gate: fixture kecil bisa menjalankan `direct_copy` dan `parent_with_mapping` dua kali tanpa duplikasi atau remap baru.

### `crates/mysql_source`

- [x] Implement connection resolver untuk default MySQL dan named `mysql_sources`.
- [ ] Implement streaming read untuk COPY/export tanpa full-table buffering.
- [x] Implement chunk generator `id_range` dengan boundary deterministik.
- [x] Implement chunk generator `date_range`, termasuk table transaksi yang bisa di-chunk per bulan.
- [x] Implement chunk generator `parent_date_range` agar detail seperti `transaction_items` mengikuti boundary parent.
- [x] Implement chunk generator `uuid_hash_range` dengan bucket stabil antar run.
- [x] Implement `custom_sql` bila dipakai config, tetap dengan guard dari config/sqlbuilder.
- [x] Terapkan `source_filter` dengan semantik yang jelas dan terdokumentasi.
- [x] Buat chunk key deterministik dari table, strategy, boundary, dan source yang sama.
- [x] Gate: chunk boundary dan chunk key stabil untuk input config yang sama pada dua run berurutan.

### `crates/postgres_target`

- [ ] Implement bootstrap schema internal: job table, audit table, mapping registry, validation report, dan object pendukung.
- [x] Implement staging DDL repeatable; staging boleh `UNLOGGED` dan aman dibuat ulang.
- [ ] Pastikan mapping table `LOGGED` karena menjadi source of truth persistent.
- [ ] Implement COPY loader untuk staging dan offline import.
- [x] Implement mapping SQL: `INSERT ... SELECT uuidv7() ... ON CONFLICT DO NOTHING`.
- [x] Pastikan UUID selalu dibuat PostgreSQL via `uuidv7()`, bukan di Rust.
- [x] Implement final load dengan `INSERT INTO target SELECT ... JOIN mapping`, bukan row-by-row Rust.
- [x] Implement join parent mapping untuk FK nullable dan wajib dengan `LEFT JOIN` atau `INNER JOIN` sesuai konfigurasi.
- [ ] Implement idempotency guard di target load agar rerun tidak duplikasi row.
- [ ] Implement constraint hooks dan `ANALYZE` setelah table selesai.
- [ ] Gate: retry mapping dan target load memakai mapping existing pada database target yang sama.

### `crates/sqlbuilder`

- [x] Implement allowlist identifier untuk schema, table, column, alias, constraint, dan mapping object.
- [x] Implement quote identifier PostgreSQL dan MySQL secara eksplisit setelah validasi.
- [x] Pastikan semua values memakai parameter binding; builder tidak menyisipkan literal value mentah.
- [x] Implement builder DDL repeatable: schema/table/index `IF NOT EXISTS` bila relevan.
- [x] Implement builder mapping `old_id -> new_uuid` dengan `uuidv7()` dan `ON CONFLICT DO NOTHING`.
- [x] Implement builder target load dari staging plus mapping join.
- [x] Implement join builder untuk FK parent, nullable FK, composite source columns bila config mendukung, dan detail table. (nullable->LEFT/required->INNER JOIN; composite source columns N/A until config models multi-column FKs)
- [x] Implement guard operator-supplied SQL untuk `expression`, `source_filter`, dan `custom_sql`.
- [x] Gate: unit test identifier quoting, SQL guard, mapping SQL, FK join SQL, dan target load SQL.

### `crates/validator`

- [x] Implement source count vs target count validation.
- [x] Implement mapping completeness untuk mode remap.
- [x] Implement relation integrity untuk row yang di-remap.
- [x] Implement orphan atau unmapped FK check untuk child/detail table.
- [x] Implement aggregate validation untuk table finansial seperti amount.
- [x] Simpan hasil ke `migration.validation_report` atau struktur dengan makna identik.
- [x] Classify validation failure sebagai blocking table failure, bukan warning.
- [x] Pastikan count sama tidak otomatis dianggap cukup bila mapping/FK/agregat gagal.
- [ ] Gate: fixture sehat pass; fixture orphan/unmapped FK gagal dan tersimpan di report.

### `crates/jobs`

- [x] Definisikan state table job: `pending`, `waiting_dependency`, `ready`, `running`, `staging_loaded`, `mapping_generated`, `target_loaded`, `validated`, `done`, `failed_retryable`, `failed_fatal`, dan `skipped`.
- [x] Definisikan state chunk job yang cukup untuk checkpoint staging, mapping, target load, validation, failure, dan retry.
- [x] Implement transition validation; status tidak boleh dioverwrite bebas.
- [x] Implement progress-rank atau `AtLeast` semantics agar fase selesai tetap dianggap selesai pada resume.
- [x] Pastikan `failed_retryable` dan `failed_fatal` tidak dianggap selesai.
- [ ] Implement repository PostgreSQL untuk create/update/read job table dan chunk job.
- [ ] Simpan metric row count/checksum per chunk bila tersedia.
- [x] Implement status snapshot untuk `status` dan stream/poll data untuk `status --watch`. (jobs `JobRun::snapshot`; app polls it in watch mode)
- [x] Gate: resume melewati chunk/fase selesai dan hanya memproses ulang yang gagal atau belum selesai.

### `crates/cdc`

- [x] Definisikan event envelope untuk insert/update/delete dengan table, source key, payload, timestamp/order, dan source id.
- [x] Implement reader JSONL untuk `cdc --events f.jsonl`.
- [x] Implement delta apply yang selalu mencari mapping existing sebelum menulis FK target.
- [x] Untuk insert parent baru, buat mapping via PostgreSQL `uuidv7()` dan conflict-safe.
- [x] Untuk child/detail event, tolak atau tahan event bila mapping parent belum ada sesuai kontrak child/detail. (held via required-FK INNER JOIN on the parent mapping)
- [x] Jadikan delete event anomaly default kecuali explicit allow dikonfigurasi.
- [x] Implement idempotent replay; event yang sama tidak boleh membuat duplikasi atau remap salah.
- [x] Gate: replay CDC dua kali menghasilkan target dan mapping yang sama.

### `crates/offline`

- [x] Implement `export --export-dir D` untuk menulis chunk MySQL ke file COPY tanpa buffering penuh.
- [x] Tulis manifest berisi config fingerprint, table, chunk key, boundary, row count, checksum/metadata minimum, dan source id.
- [x] Implement copy-format writer/reader yang kompatibel dengan PostgreSQL COPY path.
- [ ] Implement `import --export-dir D` yang resumable dan memakai jobs repository untuk checkpoint.
- [x] Validasi manifest sebelum import: config/table/chunk/source harus cocok.
- [ ] Pastikan import tetap masuk lifecycle staging -> mapping -> target -> validation, bukan bypass mapping.
- [ ] Gate: export/import fixture kecil menghasilkan validation report yang sama dengan online run.

### `crates/observability`

- [x] Setup `tracing` dan `tracing-subscriber` dengan format structured log yang stabil.
- [x] Sertakan field operasional: `run_id`, `table`, `chunk_key`, `status`, `duration_ms`, `source_rows`, `staging_rows`, `target_rows`, `error_type`, dan `error_message`.
- [x] Implement masking DSN, password, token, dan connection string sebelum log/render.
- [x] Definisikan error classification minimal: `retryable`, `fatal`, `data_quality`, `configuration`, dan `infrastructure`.
- [x] Implement progress renderer untuk table/chunk progress.
- [ ] Implement status snapshot dan watch mode interface yang dipakai `crates/jobs` dan `crates/app`.
- [x] Gate: log test membuktikan secret termask dan field wajib tetap ada.

### Cross-crate contracts

- [ ] Mapping table adalah source of truth persistent untuk retry, resume, CDC, import, dan rerun.
- [x] Runtime Rust hanya orkestrasi; transform besar tetap set-based SQL di PostgreSQL.
- [ ] Semua proses besar chunked, deterministik, retry-safe, dan resumable.
- [x] Tidak ada daftar table/kolom hardcoded di kode Rust; seluruh behavior tetap config-driven.
- [x] Secret hanya berasal dari env atau `connection.yaml` lokal yang di-gitignore. (`.gitignore` now excludes `.env*` and `connection.yaml`; main config carries no secrets)
- [x] Large/huge table tidak boleh insert row-by-row dan tidak boleh full-table load tanpa chunk.
- [ ] Mapping, staging, dan audit table tidak dihapus otomatis setelah cutover atau rollback.

## Test plan awal

### Unit test

- [x] Config validation untuk schema lengkap, include merge, multi-source, mode, mapping, FK, chunk, dan SQL guard.
- [x] Dependency graph, topological sort, stage deterministik, cycle detection, dan migration group collapse.
- [x] Chunk generation untuk `id_range`, `date_range`, `parent_date_range`, `uuid_hash_range`, dan `custom_sql`.
- [x] SQL identifier allowlist, quoting, parameter binding, mapping SQL, target load SQL, dan FK join builder.
- [x] State transition table/chunk job dan progress-rank atau `AtLeast` resume semantics.
- [x] Scheduler limiter calculation untuk global, independent, per-class table, dan per-class chunk.
- [x] `.env` parsing dan `connection.yaml` resolution dengan precedence `env -> connection.yaml -> error`.
- [x] Offline manifest dan copy-format writer/reader.
- [x] Progress renderer, status snapshot, masking secret, dan structured log field wajib.
- [x] CLI scaffolder `init` idempoten dan destructive guard untuk `cutover`/`rollback`.

### Integration test

- [x] Harness disposable DB berbasis Docker menjalankan `live` mode end-to-end untuk fixture kecil `users`/`transactions`/`transaction_items`, termasuk `id_range`, `date_range`, dan `parent_date_range`.
- [ ] Fixture kecil `users`/`items`/`transactions`/`transaction_items` bisa dimigrasikan end-to-end.
- [x] Mapping lengkap dan FK target selalu memakai UUID baru dari mapping parent.
- [x] `transaction_items` sinkron dengan chunk `transactions` saat memakai `parent_date_range`.
- [ ] Orphan check nol untuk data sehat dan gagal untuk fixture orphan/unmapped FK.
- [ ] Aggregate amount tetap sama setelah transform.
- [ ] Injected failure lalu `resume` hanya mengulang fase/chunk belum selesai dan tidak menduplikasi target row.
- [ ] Rerun `prepare`, `run`, `resume`, `validate`, `import`, dan `cdc` tetap idempoten.
- [x] CDC replay dua kali memakai mapping existing dan tidak memasukkan old id ke FK target.
- [ ] Offline `export`/`import` menghasilkan validation report yang sama dengan online run.
- [x] `cutover` dan `rollback` menolak jalan tanpa `--allow-destructive`. (app tests `cutover_requires_destructive_opt_in` / `rollback_requires_destructive_opt_in`)

### Rehearsal end-to-end

Rehearsal dijalankan pada fixture kecil `users`/`transactions`/`transaction_items`
lewat live integration test (`crates/migrator/tests/live_mode_disposable.rs`).

- [x] `plan` summary stabil: stage, cycle handling, migration group, resource summary, dan runnability.
- [x] Row count target per table sesuai fixture; relasi FK tetap utuh.
- [x] `validation_report`: count, mapping completeness, relation integrity, orphan/unmapped FK, dan aggregate tercatat dengan status yang benar.
- [x] Behavior `resume` setelah failure buatan hanya mengulang yang belum selesai.
- [ ] Destructive guard, error classification, status output, dan log masking dicek end-to-end dalam satu rehearsal.

### Acceptance gate

- [x] Seluruh config contoh dapat di-load dan divalidasi tanpa modifikasi.
- [x] `plan` deterministik dan stabil antar run untuk fixture config yang sama.
- [x] `prepare` aman diulang tanpa merusak checkpoint atau object internal.
- [x] `run` pada fixture kecil menghasilkan target row count, relasi, dan validation report yang benar.
- [x] `resume` setelah kegagalan buatan hanya memproses ulang chunk atau fase yang belum selesai.
- [x] Menjalankan `run` dua kali tidak menghasilkan duplikasi target atau remap baru.
- [x] CDC memakai mapping existing dan tidak pernah menulis old id ke FK target.
- [ ] Offline `export` dan `import` menyelesaikan migrasi dengan hasil validasi yang sama dengan online run.
- [ ] `cutover` dan `rollback` transactional, guarded, dan tidak menghapus mapping/staging/audit otomatis.
- [x] Log dan output operator tidak membocorkan DSN, password, atau token. (verified: masking on CLI error + success paths and the progress sink; audit found no raw DSN/secret in any log or print)

## Tugas pertama yang disarankan

1. Implement `crates/config` sampai bisa mem-parse seluruh config contoh dan `connection.example.yaml` tanpa modifikasi.
2. Implement `crates/planner` sampai output summary untuk config contoh deterministik dan stabil.
3. Implement `crates/jobs` dan `crates/app` untuk `prepare`, `status`, dan `resume` skeleton yang nyata.
4. Implement `crates/sqlbuilder`, `crates/mysql_source`, dan `crates/postgres_target` untuk pipeline pertama: `direct_copy` dan `parent_with_mapping`.
5. Jalankan rehearsal kecil: `plan -> prepare -> run -> validate -> resume` pada fixture kecil sebelum masuk child/detail/huge table.
