# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Releases before 0.4.0 predate this file; their contents are in the commit log.

## [Unreleased]

## [0.5.6] - 2026-12-24

### Changed

- Pins zstd-mojo 0.4.5, deflate-mojo 0.3.6.

## [0.5.5] - 2026-12-21

### Changed

- Builds with pixi-build-mojo 0.3, pinned to `0.3.*`. The package stays a
  precompiled `.mojoc` (`pkg.format = "precompiled"`); 0.3 would otherwise
  ship the sources as a noarch package and reject `pkg.extra-args`.
- Pins deflate-mojo 0.3.5, snappy-mojo 0.2.5, zstd-mojo 0.4.4 and bench.mojo 8f8e7a2.

## [0.5.4] - 2026-12-19

### Changed

- Pins deflate-mojo 0.3.4, lint-mojo 0.2.4, snappy-mojo 0.2.4, zstd-mojo 0.4.3.

## [0.5.3] - 2026-12-02

### Changed

- Pins deflate-mojo 0.3.3, lint-mojo 0.2.3, snappy-mojo 0.2.3, zstd-mojo 0.4.2.

## [0.5.2] - 2026-11-26

### Changed

- Pins deflate-mojo 0.3.2, lint-mojo 0.2.2, snappy-mojo 0.2.2, zstd-mojo 0.4.0.

## [0.5.1] - 2026-11-25

### Changed

- Pins deflate-mojo 0.3.1, lint-mojo 0.2.1, snappy-mojo 0.2.1, zstd-mojo 0.3.0.

## [0.5.0] - 2026-11-20

### Changed

- Pins deflate-mojo 0.3.0, lint-mojo 0.2.0, snappy-mojo 0.2.0, zstd-mojo 0.2.0.

## [0.4.5] - 2026-11-05

### Changed

- Built against deflate-mojo 0.2.0 (streaming inflate, a faster decode loop),
  the version the registry serves.

## [0.4.4] - 2026-11-03

### Changed

- Built against deflate-mojo 0.1.3 (gzip, RFC 1952), the version the
  registry serves. The codecs environment pins zstd-mojo 0.1.5, whose shim
  is found without `CONDA_PREFIX`.

## [0.4.3] - 2026-10-24

### Changed

- Built with Mojo 1.2.0, against the layer-1 tins' 1.2.0
  releases. The published 0.4.2 was built with 1.1.0, whose
  precompiled `.mojoc` a 1.2.0 compiler refuses.

## [0.4.2] - 2026-09-26

### Changed

- Built with Mojo 1.1.0. `mojo-compiler` is pinned `==1.1.0` for the package
  build and required `>=1.1.0,<2` at run time, and the `nightly` environment
  tracks Mojo 1.2.0.dev. The published 0.4.1 was built with 1.0.0, whose
  precompiled `.mojoc` a 1.1.0 compiler refuses.
- `snappy-mojo` and `zstd-mojo` re-locked to current revisions; `zstd-mojo`
  had been pinned at its first commit.

## [0.4.1] - 2026-09-11

Makes 0.4.0 installable. The package build had no `extra-args` putting the
host prefix on the Mojo import path, which was fine while this library had no
sibling dependencies and broke the moment it gained one:

```
src/avro/codec.mojo:21:6: error: unable to locate module 'deflate'
```

**0.4.0 cannot be installed as a tin and should not be used.** The failure
appears only when a consumer builds the package — this repository's own tasks
compile `deflate.mojo` from a source path, so every test and lint stayed green.


## [0.4.0] - 2026-09-11

Raw DEFLATE moved out of this repository into its own tin,
[deflate.mojo](https://github.com/magmalake/deflate.mojo). It was never
Avro-specific — Avro's `deflate` block codec was just the first thing in
magmalake to need it — and `parquet.mojo` and `iceberg.mojo` were both
resolving and building Apache Avro to get one `inflate`. See
[magmalake/parquet.mojo#38](https://github.com/magmalake/parquet.mojo/issues/38).

The `deflate` block codec is unchanged, and `DefaultCodecs` still needs no
FFI: `deflate-mojo` is pure Mojo too.

### Removed (breaking)

- `avro.deflate` is gone, and `avro` no longer re-exports `deflate` and
  `inflate`. Import them from `deflate` instead:

  ```mojo
  from deflate import deflate, inflate   # was: from avro import deflate, inflate
  ```

### Changed

- New tin dependency `deflate-mojo`. This is the first sibling the core
  library has had; `snappy` and `zstandard` remain optional and confined to
  `avro.ext_snappy` / `avro.ext_zstd`.
- Building from **source paths** needs `-I ../deflate.mojo/src` alongside
  `-I ../avro.mojo/src`.
- The two DEFLATE round-trip tests moved to `deflate.mojo`, where the suite
  now also checks `inflate` against fixtures produced by Python's zlib — one
  per block type — and covers `inflate_at`, which had no test here.
