# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.3.4](https://github.com/adobe/lake-pulse/compare/v0.3.3...v0.3.4) - 2026-12-29

### Dependencies

- *(deps)* update lance-index requirement from 14.0 to 15.0 ([#150](https://github.com/adobe/lake-pulse/pull/150))
- *(deps)* update lance requirement from 14.0 to 15.0 ([#151](https://github.com/adobe/lake-pulse/pull/151))

## [0.3.3](https://github.com/adobe/lake-pulse/compare/v0.3.2...v0.3.3) - 2026-11-23

### Dependencies

- *(deps)* update apache-avro requirement from 0.22 to 0.23 ([#149](https://github.com/adobe/lake-pulse/pull/149))
- *(deps)* update hdfs-native-object-store requirement ([#148](https://github.com/adobe/lake-pulse/pull/148))
- *(deps)* update iceberg and iceberg-storage-opendal to 0.11.0 ([#146](https://github.com/adobe/lake-pulse/pull/146))

### Fixed

- iceberg deletion metrics ([#147](https://github.com/adobe/lake-pulse/pull/147))
- *(azure)* preserve SAS token signature encoding and padding ([#143](https://github.com/adobe/lake-pulse/pull/143))
- *(ci)* publish audit checks through a trusted workflow  ([#144](https://github.com/adobe/lake-pulse/pull/144))

### Fixed

- Preserve Azure SAS signature encoding and padding by delegating token parsing to `object_store`.

## [0.3.2](https://github.com/adobe/lake-pulse/compare/v0.3.1...v0.3.2) - 2026-11-02

### Dependencies

- *(deps)* update lance-index requirement from 13.0 to 14.0 ([#139](https://github.com/adobe/lake-pulse/pull/139))
- *(deps)* update lance requirement from 13.0 to 14.0 ([#138](https://github.com/adobe/lake-pulse/pull/138))
- *(deps)* update lance-index requirement from 12.0 to 13.0 ([#136](https://github.com/adobe/lake-pulse/pull/136))
- *(deps)* update lance requirement from 12.0 to 13.0 ([#137](https://github.com/adobe/lake-pulse/pull/137))
- *(deps)* update lance-index requirement from 11.0 to 12.0 ([#132](https://github.com/adobe/lake-pulse/pull/132))
- *(deps)* update lance requirement from 11.0 to 12.0 ([#131](https://github.com/adobe/lake-pulse/pull/131))
- *(deps)* update parquet requirement from 59.1 to 60.0 ([#133](https://github.com/adobe/lake-pulse/pull/133))
- *(deps)* update deltalake and related deps to 1.0 ([#134](https://github.com/adobe/lake-pulse/pull/134))
- *(deps)* update lance-index requirement from 10.0 to 11.0 ([#128](https://github.com/adobe/lake-pulse/pull/128))
- *(deps)* update lance requirement from 10.0 to 11.0 ([#129](https://github.com/adobe/lake-pulse/pull/129))
- *(deps)* update iceberg related deps versions from 0.9.0 to 0.10.1 ([#127](https://github.com/adobe/lake-pulse/pull/127))
- *(deps)* update lance-index requirement from 9.0 to 10.0 ([#125](https://github.com/adobe/lake-pulse/pull/125))
- *(deps)* update lance requirement from 9.0 to 10.0 ([#126](https://github.com/adobe/lake-pulse/pull/126))
- *(deps)* update apache-avro requirement from 0.21 to 0.22 ([#124](https://github.com/adobe/lake-pulse/pull/124))
- *(deps)* update lance requirement from 8.0 to 9.0 ([#120](https://github.com/adobe/lake-pulse/pull/120))
- *(deps)* update lance-index requirement from 8.0 to 9.0 ([#119](https://github.com/adobe/lake-pulse/pull/119))

## [0.3.1](https://github.com/adobe/lake-pulse/compare/v0.3.0...v0.3.1) - 2026-07-11

### Dependencies

- *(deps)* update lance to 8.0, lance-index to 8.0 ([#116](https://github.com/adobe/lake-pulse/pull/116))
- *(deps)* object_store to 0.14, hdfs-native-object-store to 0.17 ([#115](https://github.com/adobe/lake-pulse/pull/115))
- *(deps)* update deltalake-azure requirement from 0.14 to 0.15 ([#102](https://github.com/adobe/lake-pulse/pull/102))
- *(deps)* update deltalake requirement from 0.31 to 0.32 ([#100](https://github.com/adobe/lake-pulse/pull/100))
- *(deps)* update deltalake-aws requirement from 0.14 to 0.15 ([#101](https://github.com/adobe/lake-pulse/pull/101))
- *(deps)* update parquet requirement from 58.0 to 59.1 ([#108](https://github.com/adobe/lake-pulse/pull/108))
- *(deps)* update lance & lance-index requirement from 2.0 to 4.0
- *(deps)* update iceberg requirement from 0.8.0 to 0.9.0
- *(deps)* update parquet requirement from 57.1 to 58.0
- *(deps)* update deltalake-aws requirement from 0.13 to 0.14
- *(deps)* update deltalake-azure requirement from 0.13 to 0.14
- *(deps)* update deltalake requirement from 0.30 to 0.31
- *(deps)* update lance and lance-index requirements from 1.0 to 2.0

### Documentation

- Update docs to version `0.3`

### Fixed

- Get away from deprecated funcs for `object_store`

## [0.3.0](https://github.com/adobe/lake-pulse/compare/v0.2.2...v0.3.0) - 2026-01-23

### Added

- [**breaking**] Add support for Apache Paimon table format

### Documentation

- Update documentation to contain Apache Paimon

## [0.2.2](https://github.com/adobe/lake-pulse/compare/v0.2.1...v0.2.2) - 2026-01-20

### Added

- Better formatting for bytes related values

### Dependencies

- Fix matching on Iceberg table version
- *(deps)* update iceberg requirement from 0.7.0 to 0.8.0
- *(deps)* update apache-avro requirement from 0.17 to 0.21

### Fixed

- Badge case to lower case

## [0.2.1](https://github.com/adobe/lake-pulse/compare/v0.2.0...v0.2.1) - 2026-01-12

### Documentation

- Fix the table formats badges
- Minor updates
- Minor improvements on docs

## [0.2.0](https://github.com/adobe/lake-pulse/compare/v0.1.4...v0.2.0) - 2026-01-10

### Added

- [**breaking**] Add support for HTTP/WebDAV
- [**breaking**] Add HDFS support

### Documentation

- Document supported storages

## [0.1.4](https://github.com/adobe/lake-pulse/compare/v0.1.3...v0.1.4) - 2026-01-08

### Documentation

- Fix table formats badge texts

## [0.1.3](https://github.com/adobe/lake-pulse/compare/v0.1.2...v0.1.3) - 2026-01-08

### Documentation

- Fix Lake Pulse logo for lib.rs

## [0.1.2](https://github.com/adobe/lake-pulse/compare/v0.1.1...v0.1.2) - 2026-01-08

### Documentation

- Minor cosmetic fixes
- Add downloads badge to Readme

## [0.1.1](https://github.com/adobe/lake-pulse/compare/v0.1.0...v0.1.1) - 2026-01-06

### Fixed

- Minor fix crate root page

## [0.1.0] - 2025-11-11

### Added
- Initial release of Lake Pulse
- Support for analyzing Delta Lake tables
- Support for analyzing Apache Iceberg tables
- Support for analyzing Apache Hudi tables
- Support for analyzing Lance tables
- Multi-cloud storage support (AWS S3, Azure Data Lake, GCP)
- Local filesystem support
- Comprehensive health metrics including:
  - File organization and compaction opportunities
  - Metadata analysis and schema evolution
  - Partition statistics
  - Time travel/snapshot metrics
  - Storage efficiency insights
- Builder pattern API for analyzer configuration
- Pretty-printed report output
- Examples for all supported table formats and storage providers

[Unreleased]: https://github.com/adobe/lake-pulse/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/adobe/lake-pulse/releases/tag/v0.1.0

