# Gentian transfer check

This small native-linked crate compiles the actual Gentian transfer routing,
endpoint preparation, external footpath assembly, benchmark reporting and
timetable writer modules. It avoids building the backend's unrelated database
and service dependencies during focused tests. It does not replace the full
Gentian-versus-main experiment.

```sh
cargo test --manifest-path tools/gentian-transfer-check/Cargo.toml --release
cargo build --manifest-path tools/gentian-transfer-check/Cargo.toml --release

# After extracting the shared native street fixture:
GENTIAN_NATIVE_FIXTURE_DIR=work/smoke \
  cargo test --manifest-path tools/gentian-transfer-check/Cargo.toml \
  --release --test native_fixture -- --ignored --nocapture

cargo run --release --manifest-path tools/gentian-transfer-check/Cargo.toml -- \
  --benchmark-footpaths stops.json \
  --benchmark-report report.json \
  --output timetable.bin \
  --osr-dir native-osr \
  --avens-graph germany.aster \
  --avens-manifest pairing.json \
  --transfer-backend avens \
  --footpath-memory-mib 64 \
  --matching-memory-mib 32 \
  --routing-memory-mib 64 \
  --transfer-batch-size 1024 \
  --scratch-dir ./scratch
```

The native OSR revision and Linux runtime library search path match
`tools/aster-bench`; the executable uses the same profiling-enabled Jemalloc
configuration as Gentian. A fixture run uses real extracted native files and a
verified paired Avens graph; no native router stubs are used.

## Real platform-level regression

The separate `testdata/platform-levels.osm` fixture contains two elevated
platforms on a long walking detour and two ground platforms on a shorter,
disconnected way. All stop pairs are more than eight metres apart. The test
requires native platform matching to identify all four platforms, preserve the
nonzero level in both endpoint roles, and produce identical OSR/Avens transfers
without connecting the floors or taking the ground shortcut.

```sh
osmium cat tools/gentian-transfer-check/testdata/platform-levels.osm \
  -o work/platform-levels.osm.pbf
python3 benchmarks/gentian-avens/prepare.py \
  --source-pbf work/platform-levels.osm.pbf \
  --native-dir work/native/bin \
  --aster-bin target/release/aster \
  --output-dir work/platform-input --max-stops 0 --leaf-size 4
GENTIAN_PLATFORM_FIXTURE_DIR=work/platform-input \
  cargo test --release --manifest-path tools/gentian-transfer-check/Cargo.toml \
  --test native_platforms -- --ignored --nocapture
```

Preparation must enable `--with_platforms=true` when invoking `osr-extract`;
the experiment preparer does this explicitly because the extractor defaults
to excluding platform metadata.
