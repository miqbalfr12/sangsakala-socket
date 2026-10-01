# Changelog

All notable changes to this project will be documented in this file.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [2.10.0] - 2026-10-01
### Changed
- feat(log): implementasi winston logging system

## [2.9.2] - 2026-10-01
### Added
- Initial production release of Sangsakala Socket Server Gen-2.
- High-efficiency WebSocket broadcasting using Socket.io and Express.
- Redis-backed distributed mutex locking for concurrent score table edits.
- Graceful in-memory fallback for local offline development.
- Event-isolated channels for concurrent multi-tournament live feeds.
- HTTP `/health` and diagnostic endpoint with dynamic package version.
