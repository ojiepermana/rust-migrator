# rust-migrator

Scaffold awal untuk rewrite Rust dari `migrator` dengan target parity terhadap
implementasi Go di root repo ini.

Kontrak parity yang harus diikuti ada di `../docs/rust-port-parity.md`.
Checklist implementasi awal ada di `docs/implementation-checklist.md`.

## Tujuan scaffold ini

- menyediakan workspace Cargo yang mencerminkan pembagian tanggung jawab package Go;
- menyediakan CLI surface awal dengan subcommand parity;
- menyediakan crate boundary yang jelas untuk port bertahap;
- menyediakan titik awal yang bisa di-`cargo check`.

Scaffold ini belum menjalankan migrasi data. Fokusnya adalah menyiapkan struktur
proyek, command surface, dan kontrak antar crate sebelum implementasi logic
parity dimulai.

## Struktur workspace

```text
rust-migrator/
  Cargo.toml
  crates/
    migrator-cli/
    app/
    config/
    planner/
    scheduler/
    migrator/
    mysql_source/
    postgres_target/
    sqlbuilder/
    validator/
    jobs/
    cdc/
    offline/
    observability/
  docs/
    implementation-checklist.md
```

## Command awal

```bash
cargo run -p migrator-cli -- --help
cargo run -p migrator-cli -- plan
cargo run -p migrator-cli -- status --watch
cargo check --workspace
```

## Catatan desain

- Binary tetap bernama `migrator` agar surface operator bisa tetap dekat dengan versi Go.
- Crate internal dipisah agar port dilakukan per area tanggung jawab, bukan satu blob besar.
- Guard destruktif seperti `cutover` dan `rollback` sudah ditanamkan sejak scaffold.