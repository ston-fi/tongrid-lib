# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.2](https://github.com/ston-fi/tongrid-lib/compare/v0.2.1...v0.2.2) - 2026-12-15

### Fixed

- *(db)* return an empty page when an address has no synced transactions
- *(grpc)* distinguish missing transactions from database failures

## [0.2.1](https://github.com/ston-fi/tongrid-lib/compare/v0.2.0...v0.2.1) - 2026-12-07

### Fixed

- *(client)* connect to https:// endpoints over TLS
- *(db)* clamp latest-tx seqno and skip non-positive wallet limits

### Other

- delete invalid data for ZERO owners
- drop outdated table
- support zero-address holders
- bypass is_legit cache for zero address

## [0.2.0](https://github.com/ston-fi/tongrid-lib/releases/tag/v0.2.0) - 2026-11-05

### Other

- init
