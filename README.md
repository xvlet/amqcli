<p align="center">
  <img src="https://img.shields.io/badge/amqcli-ActiveMQ%20TUI%20Client-4A90D9?style=for-the-badge&logo=apache-activemq&logoColor=white" alt="amqcli banner">
</p>

<h1 align="center">💫 amqcli — ActiveMQ TUI Client</h1>

<p align="center">
  <b>Manage your Apache ActiveMQ brokers right from the terminal.</b><br>
  Browse messages. Manage queues. Monitor statistics. All within a modern TUI.
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Go-1.25+-00ADD8?style=for-the-badge&logo=go&logoColor=white" alt="Go Version">
  <a href="https://amqcli.pages.dev/"><img src="https://img.shields.io/badge/Website-amqcli.pages.dev-4A90D9?style=for-the-badge&logo=cloudflarepages&logoColor=white" alt="Website"></a>
  <img src="https://img.shields.io/badge/License-MIT-green?style=for-the-badge" alt="License: MIT">
  <img src="https://img.shields.io/badge/Platform-Linux%20%7C%20macOS%20%7C%20Windows-lightgrey?style=for-the-badge" alt="Platform">
  <img src="https://img.shields.io/badge/Arch-amd64%20%7C%20arm64-blueviolet?style=for-the-badge" alt="Architecture">
  <img src="https://img.shields.io/badge/CGO-Disabled-orange?style=for-the-badge" alt="CGO Disabled">
  <a href="README.ko-KR.md"><img src="https://img.shields.io/badge/Lang-한국어-red?style=for-the-badge" alt="Korean"></a>
</p>

---

## Overview

**amqcli** is a high-performance, **Terminal User Interface (TUI)** tool designed to simplify the management and monitoring of [Apache ActiveMQ](https://activemq.apache.org/) brokers. Built using Go and [charmbracelet/bubbletea](https://github.com/charmbracelet/bubbletea), it provides a fast, keyboard-driven alternative to web-based administration consoles.

By integrating Jolokia (JMX) and AMQP/STOMP protocols natively, `amqcli` offers a rich ecosystem of features without leaving your terminal environment.

```mermaid
flowchart LR
    %% Styles
    classDef default fill:#f9f9f9,stroke:#333,stroke-width:1px,color:#333
    classDef highlight fill:#e1f5fe,stroke:#0288d1,stroke-width:2px,color:#01579b,font-weight:bold
    classDef engine fill:#fff3e0,stroke:#f57c00,stroke-width:2px,color:#e65100,font-weight:bold
    classDef amqcli fill:#e8eaf6,stroke:#3f51b5,stroke-width:2px,color:#1a237e,font-weight:bold

    A["💻 User Terminal<br/>(Keyboard Actions)"]:::highlight -->|Interact| B("⚡ amqcli<br/>(TUI Engine)"):::amqcli
    B -->|Jolokia / JMX| C{"📦 Apache ActiveMQ"}:::engine
    B -->|AMQP / STOMP| C
    C -.->|Broker Stats<br/>& Messages| B
```

---

## Demo

<img src="https://raw.githubusercontent.com/xvlet/amqcli/master/demo.gif" width="100%">

---

## Key Features

<table>
<tr><td><b>TUI Experience</b></td><td>Modern, cross-platform terminal interface powered by Bubbletea, providing fluid navigation and color-rich Catppuccin themes with VT100 fallback.</td></tr>
<tr><td><b>Queue Management</b></td><td>List all queues, view consumer counts, enqueued/dequeued metrics. Support for creating, purging, and deleting queues.</td></tr>
<tr><td><b>Message Browsing</b></td><td>Browse messages inside queues directly from the UI, view detailed properties, payloads, and correlation IDs.</td></tr>
<tr><td><b>Message Sending</b></td><td>Quickly send messages to a target queue directly via AMQP 1.0 or STOMP protocols.</td></tr>
<tr><td><b>Broker Statistics</b></td><td>Toggle in-depth system usage (CPU, Memory, Disk) and broker storage limits directly on the queue list.</td></tr>
<tr><td><b>Advanced Deletion</b></td><td>Delete multiple messages at once or filter messages older than a specific time frame.</td></tr>
<tr><td><b>Connection Info</b></td><td>Inspect active client connections, remote addresses, and uptime to monitor broker health.</td></tr>
<tr><td><b>Diagnostic Snapshots</b></td><td>Export contextual, formatted diagnostic text dumps (Full Broker or Target Queue) instantly via the <code>o</code> hotkey for easy sharing and troubleshooting.</td></tr>
<tr><td><b>Safety Controls</b></td><td>Define <code>readonly: true</code> per environment in <code>config.yml</code> or run with <code>--readonly</code> to disable destructive actions and prevent production incidents. Visual <code>[PROD]</code> badges automatically appear based on environment names.</td></tr>
</table>

---

## Prerequisites

`amqcli` is a statically compiled Go binary with **no external dependencies required** to run.

| Tool | Purpose |
|------|---------|
| [Apache ActiveMQ](https://activemq.apache.org/) | Target broker to manage. Ensure Jolokia / REST API and AMQP/STOMP ports are accessible. |

### Compatibility Matrix

| Broker Type | Versions | TUI Dashboard (Jolokia) | Messaging (AMQP/STOMP) | Notes |
| :--- | :--- | :---: | :---: | :--- |
| **ActiveMQ Classic** | 5.x ~ 6.x | 🟢 Fully Supported | 🟢 Fully Supported | Native JMX/Jolokia MBean management. |
| **ActiveMQ Artemis** | 2.x ~ 3.x | 🚧 Work In Progress | 🚧 Work In Progress | Development in progress. |

> *Note: `amqcli` automatically detects whether the target broker is Classic or Artemis. The Jolokia (JMX) metrics displayed in the TUI represent the broker's real-time runtime memory view.*


---

## Installation

You can install `amqcli` using one of the following methods.

### 1. Homebrew (macOS / Linux)
You can easily install or upgrade `amqcli` using Homebrew via our custom tap:
```bash
brew tap xvlet/amqcli
brew trust xvlet/amqcli
brew install amqcli
```

### 2. Quick Install Scripts
The easiest way to install the latest release is by using the provided installation scripts for your operating system.

**macOS / Linux (Shell)**
```bash
curl -fsSL https://amqcli.pages.dev/install.sh | sh
```

**Windows (PowerShell)**
```powershell
powershell -ExecutionPolicy Bypass -c "irm https://amqcli.pages.dev/install.ps1 | iex"
```

### 3. Using Go (go install)
If you have Go (1.25+) installed, you can easily install `amqcli` via `go install`:
```bash
go install github.com/xvlet/amqcli/cmd/amqcli@latest
```

### 4. Download Pre-built Binary
If you don't have Go installed and just want to use the executable, download the latest pre-built release.
- [Download binary from Releases](https://github.com/xvlet/amqcli/releases)

After downloading, extract the archive and run it:
```bash
tar -xzf amqcli_linux_amd64.tar.gz
chmod +x amqcli
./amqcli -h
```

### 5. Docker (GHCR)
You can run `amqcli` directly via Docker using our official image hosted on GitHub Container Registry (GHCR):
```bash
docker run -it --rm -v $(pwd)/config.yml:/app/config.yml ghcr.io/xvlet/amqcli:latest
```
> **Note:** Ensure that a `config.yml` file is created in your current directory **before** running this command. If the file does not exist locally, Docker will incorrectly create and mount it as a directory.

---

## Quick Start

### 1. Configuration (`config.yml`)

`amqcli` uses a `config.yml` file to manage global settings and environment profiles (e.g., `dev`, `prod`). The CLI automatically searches for configuration in the following order:
1. File specified via `--config <path>` or local `./config.yml`
2. User configuration: `~/.config/amqcli/config.yml` (or `$XDG_CONFIG_HOME/amqcli/config.yml`), `%APPDATA%\amqcli\config.yml` on Windows, or `~/.amqcli.yml`
3. System directories: `/etc/amqcli/config.yml`, `/opt/homebrew/etc/amqcli/config.yml`, `/usr/local/etc/amqcli/config.yml`

```yaml
# ==============================================================================
# AMQCLI Configuration
# ==============================================================================

# [Global] Global UI and system defaults
global:
  refresh_interval: 1s          # TUI auto-refresh interval (default: 1s)
  encoding: "utf-8"             # Message body decoding charset ("utf-8", "iso-8859-1", "shift_jis", "gbk", "cp949", etc.)
  view_stats: false             # Show broker/JVM metrics on top by default

# [Environments] Target broker environment profiles
environments:
  dev:
    # 1. Connection (Broker connection parameters)
    broker_type: "auto"         # Broker type: "auto", "classic", "artemis"
    protocol: "stomp"           # Messaging protocol: "stomp" or "amqp"
    host: "${MQ_HOST:-127.0.0.1}"
    username: "${MQ_USER}"
    password: "${MQ_PASS}"
    readonly: false             # Read-only mode (blocks message send/delete/purge)

    # 2. Ports & Paths
    ports:
      stomp: "61613"            # STOMP port (default: 61613)
      amqp: "5672"              # AMQP 1.0 port (default: 5672)
      web: "8161"               # Web console port (default: 8161)

    # 3. Timeouts (Network and protocol operation timeouts)
    timeouts:
      jolokia: 10s              # Jolokia HTTP request timeout
      probe: 2s                 # Broker type auto-detection probe timeout
      stomp_receive: 2s         # STOMP message receive timeout
      stomp_delete: 1s          # STOMP message purge/delete timeout
      amqp_session: 5s          # AMQP session open/close timeout
      amqp_receive: 2s          # AMQP message receive timeout

    # 4. Messaging & Queue Operations
    messaging:
      default_ttl: 30s          # Default message TTL when sending
      browse_limit: 1000        # Messages fetched per batch
      stomp_prefetch: 10000     # STOMP activemq.prefetchSize header value
      temp_queue_prefix: "CLI.TEMP." # Temporary queue prefix for large payload reads

    # 5. JMX & Jolokia Tuning
    jmx:
      max_depth: 10             # Jolokia maxDepth
      max_collection_size: 10000 # Jolokia maxCollectionSize

  prod:
    broker_type: "auto"
    protocol: "amqp"
    host: "${MQ_PROD_HOST}"
    username: "${MQ_PROD_USER}"
    password: "${MQ_PROD_PASS}"
    readonly: true
    ports:
      amqp: "5672"
      web: "8161"
    timeouts:
      amqp_session: 10s
      amqp_receive: 3s
    messaging:
      default_ttl: 60s
      browse_limit: 500
```

*(Note: Legacy flat configuration fields such as `stomp_port`, `jolokia_timeout`, etc., remain fully backward compatible.)*

> 💡 **Environment Variable Substitution & Security Policy**
> - **`${VAR}` (required, fail-closed):** Fails immediately if `VAR` is unset or set to an empty string (`""`). Use this for credentials (`MQ_USER`, `MQ_PASS`, `MQ_PROD_USER`, `MQ_PROD_PASS`) and production hosts (`MQ_PROD_HOST`) so no default credentials are ever assumed.
> - **`${VAR:-default}` (optional default):** Uses `VAR` when non-empty, or falls back to `default` when `VAR` is unset or empty (for example, `${MQ_HOST:-127.0.0.1}` for local development).
> - **Strict `${...}`-only expansion:** Only explicit `${...}` placeholders are expanded; bare `$` characters in passwords or values (such as `pa$word` or `$100`) are preserved literally.
> - **Per-environment selective expansion:** Launching with `--env dev` only expands `global` settings and `environments.dev`, so `MQ_PROD_*` variables are not required when targeting `dev`.
> - **`.env` / `run_amqcli.sh`:** Export required variables in your shell or define them in a local `.env` file (mode `0600`, excluded from Git) and launch with `build/run_amqcli.sh` (or source `.env` before running `./amqcli`).

### 2. Run amqcli

```bash
# Run with default environment ('dev')
./amqcli

# Specify a different environment from config.yml
./amqcli --env prod

# Override the readonly setting explicitly (e.g., allow writes in prod)
./amqcli --env prod --readonly=false

# Use a custom configuration file path
./amqcli --config /path/to/custom_config.yml

# Show application version
./amqcli --version
```

### 3. Keyboard Shortcuts

- `↑`/`↓`, `j`/`k`, `PgUp`/`PgDn`, `Home`/`End` : Navigate items and pages (Vim-style supported).
- `Enter` : Select / Browse Queue / View Message Details.
- `Space` : Multi-select messages in the message list.
- `c` : Copy Message Payload to Clipboard (in Message Details).
- `C` : Create Queue.
- `S` : Send Message.
- `P` : Purge Queue (or open Time-based Delete in Message List).
- `d` / `D` : Delete Selected Message(s) / Purge Queue.
- `M` : Move Message (in Message Details).
- `R` : Retry Message (in Message Details, useful for DLQ) / Refresh.
- `I` : View Queue Info & Statistics.
- `N` : View active Connections.
- `U` : Toggle System Usage (Memory/Disk/CPU).
- `O` : Export Diagnostic Snapshot (Full or Queue-Specific).
- `F3` / `Ctrl+F` : Search messages.
- `1`–`4` : Switch Artemis top-level tabs (`[1] Artemis`, `[2] Artemis JMX`, `[3] JMX`, `[4] Runtime`).
- `t` / `[` / `]` : In `[2] Artemis JMX`, cycle target type (`Queue` ↔ `Address` ↔ `Acceptor`) and target item.
- `/` / `e` : Filter JMX attributes inline (`/`), or edit writable Broker JMX attributes (`e` in `[3] JMX`).
- `Esc` : Go Back / clear active inline filter.
- `q` / `Ctrl+C` : Quit application.

---

## Advanced

### Client ID Formatting

If you are developing your own AMQP or STOMP clients and want `amqcli` to correctly display the **Uptime** and **PID** of your client connections (in the Connections `N` or Consumers views), you should format your `client-id` (STOMP) or `ContainerID` (AMQP) to include them.

`amqcli` parses the client ID using the following regular expressions:
- **PID**: A 4 to 8 digit number.
- **Timestamp**: A 10 to 14 digit Unix timestamp (Seconds or Milliseconds).

**Recommended Format**:
```text
[Prefix]-[PID]-[UnixTimestamp]-[WorkerID (or DrainerID)]
```

**Example (Go)**:
```go
// 12345 = PID, 1698765432000 = Unix Milliseconds
clientID := fmt.Sprintf("my-worker-%d-%d", os.Getpid(), time.Now().UnixMilli())
```
By including these numeric blocks in your client ID, `amqcli` will automatically extract them and display beautiful monitoring metrics for your active clients!
