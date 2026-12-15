# Changelog

All notable changes are documented here. Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/);
versioning: [SemVer](https://semver.org/spec/v2.0.0.html), see [docs/releasing.md](docs/releasing.md).

## [Unreleased]

## [0.1.1] - 2026-12-15

### Upgrading
- No configuration changes. Migration `0004_retention_indexes` adds indexes at startup; this is fast.
- The first retention sweep then works through any backlog of expired webhook deliveries in short batches. Webhooks
  are accepted throughout.

### Fixed
- The retention sweep no longer holds the database writer for the whole sweep. A large backlog of expired webhook
  deliveries could keep it busy for hours, closing webhook admission (503) and pausing the pollers. Deleting a
  delivery cleared `observations.inbox_id` with a scan of all observations; a new migration adds the
  `observations_inbox` index, and indexes for the inbox retention queries. The sweep now runs in batches of up to
  2,000 rows, each in its own short transaction, releases the writer between batches, stops between batches when the
  service shuts down, and logs one line per sweep with all deleted counts.

### Changed
- Bump `go-pulse` to v0.1.7 and Go to 1.27.4 (module, CI and image).
- Bump Go to 1.27.5 (module, CI and image).

### Security
- GO-2026-6859 (`net/http`), fixed by Go 1.27.4. Reachable: the webhook receiver is an HTTP server.
- CVE-2026-78661 (`golang.org/x/net`), fixed in v0.62.0, which is pulled in through `go-pulse` v0.1.7.
- GO-2026-6865 (`klauspost/compress`), fixed by the bump to v1.20.2. Not reachable; a hygiene bump.

## [0.1.0] - 2026-10-27

First release.

### Added
- GitHub App webhook receiver: HMAC verification with secret rotation, size and time limits, and a durable SQLite
  inbox. GitHub gets its 2xx only after the delivery is committed. Unknown events and actions are kept and published.
- Personal notifications polling (`GET /notifications`, classic PAT) with state-change detection, periodic full
  sweeps for read-state changes and optional, rate-budgeted enrichment of the referenced resources.
- Events API feeds (user, received, user-org, org, repository) with ETag polling and gap detection, plus the optional
  Enterprise Cloud organization audit log.
- Installation and repository-access reconciliation, and bounded, resumable snapshot jobs (repositories, issues,
  pull requests, releases, workflow runs) for periodic reconciliation and `backfill`.
- At-least-once publication to Pulse through the Go SDK v0.1.3: deterministic event IDs, a per-account FIFO outbox,
  durable queuing during NATS outages, blob offload for oversized documents and a quarantine with replay.
- Account-scoped subjects `evt.github.<account>.<source>.<event>.<action>` with a collision-free token encoding,
  validated with Pulse's own subject validator before storage.
- Commands: `run`, `version`, `config validate`, `doctor`, `backfill`, `quarantine list|replay|purge`, `status`,
  `healthcheck`.
- Distroless, non-root, multi-arch container image; Compose example, commented configuration and Prometheus alerts.
- Documentation website (VitePress, GitHub Pages) with coverage, event contract, configuration and operations guides.

### Known limitations
- Not tested against live GitHub credentials: GitHub behaviour is tested against a fake server built from GitHub's
  documentation. GitHub Enterprise Server and the audit-log query format are unverified.
- One active process per state database; no high availability.
- Delivery is at least once: consumers deduplicate by event ID.

[Unreleased]: https://github.com/aurimasniekis/go-pulse-github/compare/v0.1.1...HEAD
[0.1.1]: https://github.com/aurimasniekis/go-pulse-github/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/aurimasniekis/go-pulse-github/releases/tag/v0.1.0
