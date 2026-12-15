# Changelog

All notable changes are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/). Before 1.0, a minor release may
change the API.

## [Unreleased]

First release, 0.1.0, not yet published.

### Added

- Managed producer task per stream, with buffers bounded by event count and bytes.
- `Block`, `FailFast` and `Coalesce` delivery policies.
- Cancellation when the consumer is dropped. The producer is dropped at once
  unless `disconnect_grace` is set.
- A grace period (2 s by default) and hard stop for explicit cancel and shutdown.
- One recorded termination reason per stream, plus finalizers and observer hooks.
- Runtime-wide shutdown with a deadline.
- `channel()` for callers who manage their own tasks.
- `stream-runtime-axum`: Server-Sent Events adapter.
