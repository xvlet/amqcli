# CHANGELOG

## [v0.1.3] - 2026-12-03
### Added
- **ActiveMQ Artemis 2.55.0 Web Console Parity**: Dedicated 4-tab Artemis TUI (`[1] Artemis`, `[2] Artemis JMX`, `[3] JMX`, `[4] Runtime`) with Status dashboard, Broker Diagram, Topology/Diverts, Addresses CRUD & Send, extended Queue creation, Topics, Connections/Sessions/Consumers/Producers lifecycle controls, inline `/` filtering, `s` column sorting, and live 12-section diagnostic snapshots.
- **Messaging & Protocol Support**: Added Artemis `protocol: jolokia` (Jolokia-only mode), AMQP 1.0 `TargetCapabilities`/durable delivery, STOMP non-destructive Jolokia browse routing on Artemis, and end-to-end TLS/mTLS configuration (`tls.enabled`, `ca_file`, `cert_file`, `key_file`, `server_name`, `insecure_skip_verify`).
- **Classic Topic Usage & Dynamic Columns**: Added `'U'` System Usage (`Memory`/`Disk`) support on Classic Topics and content-aware dynamic column sizing across Classic and Artemis tables.
- **Fail-Closed Per-Environment Config & Runtime Options**: Strict `${VAR}` / `${VAR:-default}` env expansion per selected environment, configurable timeouts/JMX pagination/thresholds/snapshot options, explicit `danger` badge control, and `--ascii` / `--no-color` flags with `NO_COLOR` / `TERM=dumb` detection.

### Changed
- Consolidated legacy monolithic UI into dedicated Classic and Artemis Bubble Tea models with full mouse click/wheel navigation and infinite-scroll message browsing.
- Hardened Jolokia fallback invariants (blocking fallback on auth/security errors) and MBean quoting/wildcard escaping.

## [v0.1.2] - 2026-08-24
### Added
- **Message Payload Copy**: Added clipboard copy functionality (`c` / `y`) in the message detail view.

### Changed
- Centralized UI colors into a unified `AppTheme` struct across components.
- Extracted and injected a `UseCase` interface into the UI layer for cleaner architecture boundaries.
- Resolved `ST1005` `golangci-lint` warnings.

### Fixed
- Prevented temporary queue leaks by propagating queue deletion errors during message inspection.
- Fixed false "Disconnected" broker status caused by clipboard copy notifications.

## [v0.1.1] - 2026-08-20
### Added
- **Diagnostic Snapshot Export**: Added contextual snapshot feature via the `<o>` hotkey. Generates full broker dumps from the main list or queue-specific deep-dive dumps from the queue detail view.
- **Environment Safety Controls**: Added per-environment `readonly` settings in `config.yml`. Production environments can now be locked by default, overrideable via the `--readonly=false` CLI flag.
- **Visual Environment Badge**: The current environment (e.g., `[DEV]`, `[PROD]`) is now prominently displayed with color-coding on the connection status bar to prevent accidental operations in production.
- **Enhanced Consumer Metrics**: Consumers now display `Destination Name`, extracted `PID`, and `Uptime`.

### Changed
- Improved TUI sorting: Queues, Topics, and Consumers are now sorted case-insensitively for better readability.


## [v0.1.0] - 2026-07-30
### Added
- Initial public release of amqcli
- Support for ActiveMQ management via Jolokia (JMX)
- Support for message sending via AMQP 1.0 and STOMP
- Interactive TUI using charmbracelet/bubbletea
- Cross-platform support for Linux, macOS, Windows
