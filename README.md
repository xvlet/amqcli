<p align="center">
  <img src="https://img.shields.io/badge/amqcli-ActiveMQ%20Classic%20%26%20Artemis%20TUI-4A90D9?style=for-the-badge&logo=apache-activemq&logoColor=white" alt="amqcli banner">
</p>

<h1 align="center">💫 amqcli — ActiveMQ Classic &amp; Artemis TUI Client</h1>

<p align="center">
  <b>Manage Apache ActiveMQ Classic &amp; Apache ActiveMQ Artemis brokers from the terminal.</b><br>
  Browse messages, manage queues/addresses/topics, and inspect JMX &amp; runtime metrics in a keyboard and mouse TUI.
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Go-1.25+-00ADD8?style=for-the-badge&logo=go&logoColor=white" alt="Go Version">
  <a href="https://amqcli.pages.dev/"><img src="https://img.shields.io/badge/Website-amqcli.pages.dev-4A90D9?style=for-the-badge&logo=cloudflarepages&logoColor=white" alt="Website"></a>
  <img src="https://img.shields.io/badge/License-MIT-green?style=for-the-badge" alt="License: MIT">
  <img src="https://img.shields.io/badge/Platform-Linux%20%7C%20macOS%20%7C%20Windows%20%7C%20AIX-lightgrey?style=for-the-badge" alt="Platform">
  <img src="https://img.shields.io/badge/Arch-amd64%20%7C%20arm64%20%7C%20ppc64-00ADD8?style=for-the-badge" alt="Architecture">
  <img src="https://img.shields.io/badge/CGO-Disabled-orange?style=for-the-badge" alt="CGO Disabled">
  <a href="README.ko-KR.md"><img src="https://img.shields.io/badge/Lang-한국어-red?style=for-the-badge" alt="Korean"></a>
</p>

---

## Overview

**amqcli** is a **Terminal User Interface (TUI)** tool for managing and monitoring [Apache ActiveMQ Classic](https://activemq.apache.org/components/classic/) and [Apache ActiveMQ Artemis](https://activemq.apache.org/components/artemis/) brokers. Built with Go and [charmbracelet/bubbletea](https://github.com/charmbracelet/bubbletea), it provides a keyboard- and mouse-driven terminal interface for broker administration.

`amqcli` detects whether the target broker is **Classic** or **Artemis** via Jolokia (JMX) and switches to the TUI model for that broker, combining JMX management with AMQP 1.0, STOMP, or Jolokia-only messaging.

```mermaid
flowchart LR
    %% Styles
    classDef default fill:#f9f9f9,stroke:#333,stroke-width:1px,color:#333
    classDef highlight fill:#e1f5fe,stroke:#0288d1,stroke-width:2px,color:#01579b,font-weight:bold
    classDef engine fill:#fff3e0,stroke:#f57c00,stroke-width:2px,color:#e65100,font-weight:bold
    classDef amqcli fill:#ccfbf1,stroke:#0d9488,stroke-width:2px,color:#134e4a,font-weight:bold

    A["💻 User Terminal<br/>(Keyboard & Mouse)"]:::highlight -->|Interact| B("⚡ amqcli<br/>(Classic / Artemis TUI)"):::amqcli
    B -->|Jolokia / JMX<br/>Auto-Detect & Mgmt| C{"📦 ActiveMQ Classic<br/>or ActiveMQ Artemis"}:::engine
    B -->|AMQP 1.0 / STOMP<br/>or Jolokia-Only| C
    C -.->|Real-Time Metrics<br/>JMX & Messages| B
```

---

## Demo

### ActiveMQ Classic

<img src="https://raw.githubusercontent.com/xvlet/amqcli/master/classic_demo.gif" width="100%">

### ActiveMQ Artemis

<img src="https://raw.githubusercontent.com/xvlet/amqcli/master/artemis_demo.gif" width="100%">

---

## Key Features

<table>
<tr><td><b>Dual-Broker Auto-Detection</b></td><td>Detects <b>ActiveMQ Classic</b> vs <b>ActiveMQ Artemis</b> via Jolokia (or explicit <code>broker_type</code>) and launches the corresponding TUI model.</td></tr>
<tr><td><b>ActiveMQ Classic TUI</b></td><td>Dedicated Classic views: <b>Queues</b>, <b>Topics</b>, <b>Queue Info / Topic Detail</b> (Consumers/Subscribers &amp; Producers including <code>dynamicProducer</code>), <b>Connections</b>, <b>Message List / Detail</b>, toggleable <b>System Usage &amp; JVM</b> overlay (<code>U</code>, with per-queue/topic <code>Memory</code>/<code>Disk</code> columns), and 7-section Broker / Queue diagnostic snapshots (<code>O</code>).</td></tr>
<tr><td><b>ActiveMQ Artemis 4-Tab TUI</b></td><td>4-tab Artemis interface: <code>[1] Artemis</code> (Status view with memory/disk gauges &amp; Acceptors, Broker Diagram, Topology/Diverts, Addresses, Queues, Topics, Connections, Sessions/SessionDetail, Consumers, Producers), <code>[2] Artemis JMX</code> (Queue/Address/Acceptor attributes &amp; operations), <code>[3] JMX</code> (~90 broker attributes with <code>/</code> filter &amp; inline edit), and <code>[4] Runtime</code> (JVM metrics, System Properties, Thread dump viewer).</td></tr>
<tr><td><b>Queue, Address &amp; Topic Management</b></td><td>Create, purge, and delete queues/topics on Classic and Artemis; additionally supports pause/resume, counter reset, Artemis Addresses (<code>ANYCAST</code> / <code>MULTICAST</code> / dual routing), and queue options (filter, durable, maxConsumers, purgeOnNoConsumers).</td></tr>
<tr><td><b>Message Browsing &amp; Operations</b></td><td>Common: browse with infinite scroll pagination (up to 10,000 rows), search/filter, payload preview/copy, Send, Delete, Multi-Delete, Time-based Delete, Move, and Retry. Artemis-extended: Copy, MoveAll, RetryAll, Expire (with filter), and Priority change (<code>0</code>–<code>9</code>).</td></tr>
<tr><td><b>Messaging Protocols &amp; TLS</b></td><td>Supports <b>STOMP</b> (default for Classic, with <code>activemq.prefetchSize</code> browse and non-destructive Jolokia browse routing on Artemis), <b>AMQP 1.0</b> (default for Artemis, with <code>TargetCapabilities</code>, <code>Durable: true</code>, and <code>msg.Value</code> decoding), <b>Jolokia-only</b> mode (<code>protocol: jolokia</code> on Artemis), and <b>TLS/mTLS</b> (HTTPS, AMQPS, STOMP+SSL) with custom CA/client certificates.</td></tr>
<tr><td><b>Client &amp; Lifecycle Monitoring</b></td><td>Inspect active Connections, Sessions, Consumers, and Producers (including Classic <code>dynamicProducer</code> MBeans) with remote addresses, PID/Uptime extraction, and disconnect/close controls on Artemis.</td></tr>
<tr><td><b>Live Diagnostic Snapshots</b></td><td>Export live-fetched diagnostic text reports with <code>0600</code> file permissions: Broker snapshots (Classic 7 sections / Artemis 12 sections) and Queue snapshots (metrics, consumers, producers, and Top 20 message preview).</td></tr>
<tr><td><b>Mouse &amp; TUI Controls</b></td><td>Catppuccin theme with VT100 fallback, clickable top tabs/shortcuts, table row click &amp; wheel scrolling, inline <code>/</code> filtering, and <code>s</code> column sorting.</td></tr>
<tr><td><b>Safety Controls (Read-Only &amp; Confirm)</b></td><td>Set <code>readonly: true</code> per environment or pass <code>--readonly</code> to block mutating operations (displays <code>[READ-ONLY]</code> and <code>[PROD]</code> badges). Mutating JMX operations and bulk expirations require explicit <code>y</code> two-step confirmation.</td></tr>
</table>

---

## Prerequisites

`amqcli` is a statically compiled Go binary (`CGO_ENABLED=0`) with **no external runtime dependencies**.

| Tool | Purpose |
|------|---------|
| [Apache ActiveMQ Classic](https://activemq.apache.org/components/classic/) or [Apache ActiveMQ Artemis](https://activemq.apache.org/components/artemis/) | Target message broker. Ensure Jolokia HTTP/REST endpoint (and AMQP/STOMP port unless using Artemis `protocol: jolokia`) is accessible. |

### Compatibility Matrix

| Broker Type | Versions | TUI Dashboard &amp; JMX (Jolokia) | Messaging (AMQP / STOMP / Jolokia) | Notes |
| :--- | :--- | :---: | :---: | :--- |
| **ActiveMQ Classic** | 5.x ~ 6.x | 🟢 Supported | 🟢 Supported | Tested on ActiveMQ Classic 6.2.0. Supports static &amp; `dynamicProducer` MBeans. |
| **ActiveMQ Artemis** | 2.x | 🟢 Supported | 🟢 Supported | Tested on ActiveMQ Artemis 2.55.0. AMQP 1.0 (default), STOMP, and Jolokia-only supported. |

> *Note: `amqcli` detects Classic vs Artemis when `broker_type: "auto"`. On Artemis, `protocol: "amqp"` is the default when `broker_type: "artemis"`, and `protocol: "jolokia"` supports management and messaging over the Jolokia HTTP port alone.*

---

## TUI Overview

### ActiveMQ Classic TUI

When connected to an **ActiveMQ Classic** broker, `amqcli` provides the following views and overlays:

| View / Overlay | Capabilities |
| :--- | :--- |
| **Queues** (default) | Displays Pending, Consumers, Enqueued, Dequeued (plus `Memory`/`Disk` when Usage is enabled). Supports Create (`C`), Send (`S`), Purge (`P`), Delete (`D`), Browse (`Enter`), Queue Info (`I`), Connections (`N`), Usage toggle (`U`), and Full Broker Snapshot (`O`). |
| **Topics** (`Tab` / `T`) | Displays Consumers, Enqueued, Dequeued (plus `Memory`/`Disk` when Usage is enabled). Supports Create (`C`), Send (`S`), Delete (`D`), Topic Detail (`Enter`), Connections (`N`), Usage toggle (`U`), and Full Broker Snapshot (`O`). |
| **Queue Info &amp; Topic Detail** (`I` / `Enter`) | Displays destination metrics (including Memory/Store usage) and split Consumers/Subscribers ↔ Producers sub-tables (`Tab` / `1` / `2` / `←` / `→`, including `dynamicProducer` MBeans). Queue Info supports Queue Snapshot (`O`). |
| **Connections** (`N`) | Lists active client connections with remote address, client ID, and extracted PID / Uptime. |
| **Message List &amp; Detail** (`Enter` on Queue) | Infinite scroll pagination, `/` / `F3` / `Ctrl+F` search, `Space` multi-select, single/multi Delete (`d`), Purge (`D`), Time-based Delete (`P`), Payload Copy (`c`), Move (`m`), and Retry (`r`). |
| **System Usage &amp; JVM Overlay** (`U` / `global.view_stats`) | Toggleable top panel showing CPU, Memory%, Store% (with limit), Temp%, and JVM Heap/Threads, synchronized with per-queue and per-topic `Memory`/`Disk` columns. |

### ActiveMQ Artemis TUI

When connected to an **ActiveMQ Artemis** broker, `amqcli` is organized into 4 top-level tabs:

| Top Tab | Views &amp; Capabilities |
| :--- | :--- |
| **`[1] Artemis`** | 9 switchable views: **Status** (`H`, memory/disk gauges, Acceptors, Broker Network &amp; Topology toggle), **Broker Diagram** (`B`), **Addresses** (`A`, CRUD, Pause/Resume, Send, New Queue), **Queues** (`Tab`, CRUD with queue options, Pause/Resume, Purge, Expire, Reset, MoveAll, RetryAll, Browse, Queue Info), **Topics** (`T`, CRUD &amp; Topic Detail), **Connections** (`N`, drill-down &amp; close), **Sessions** (`e`, SessionDetail with Consumers/Producers &amp; close), **Consumers** (`U`, close), **Producers** (`O`). |
| **`[2] Artemis JMX`** | Multi-target inspection cycling between **Queue ↔ Address ↔ Acceptor** (`t`), target switching (`[`/`]`), Attributes (`/` filter), Operations (including Acceptor `start()`/`stop()`/`reload()`), and Chart. |
| **`[3] JMX`** | Broker JMX inspection (~90 attributes with `/` inline filter and `e` inline editing for writable attributes), Broker Operations, and Broker Chart. |
| **`[4] Runtime`** | JVM Metrics (Heap/Non-Heap/System Memory, CPU, Threads, File Descriptors), System Properties (`/` filter), and Threads list with stack-trace inspection. |

---

## Installation

You can install `amqcli` using one of the following methods.

### 1. Homebrew (macOS / Linux)
Install or upgrade `amqcli` using Homebrew via the custom tap:
```bash
brew install xvlet/amqcli/amqcli
```

### 2. Quick Install Scripts
Install the latest release using the install script for your operating system.

**macOS / Linux (Shell)**
```bash
curl -fsSL https://amqcli.pages.dev/install.sh | sh
```

**Windows (PowerShell)**
```powershell
powershell -ExecutionPolicy Bypass -c "irm https://amqcli.pages.dev/install.ps1 | iex"
```
> **Note:** The install scripts place a default configuration at `~/.amqcli.yml` if none exists. Its `dev` profile requires `MQ_USER` and `MQ_PASS` environment variables (fail-closed) before launching `amqcli`.

### 3. Using Go (go install)
If you have Go (1.25+) installed, install `amqcli` via `go install`:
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
> **Note:** Ensure that a `config.yml` file is created in your current directory **before** running this command. If the file does not exist locally, Docker will incorrectly create and mount it as a directory. Because the container runs as non-root user `amqcli` (UID `10001`), make sure the mounted `config.yml` is readable (e.g., `chmod 644 config.yml` or owned by UID `10001`).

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
  view_stats: false             # Show broker/JVM metrics on top by default (Classic)
  # ascii_mode: false           # Force ASCII glyphs (auto-detected on TERM=dumb/vt/aix or non-UTF-8 LANG)
  # default_time_delete: "3d"   # Default age in time-delete popup (e.g. "3d", "12h", "30m")
  # thresholds:
  #   warn_percent: 70          # Warning threshold % across tables, donuts, and runtime bars
  #   crit_percent: 85          # Critical threshold % across tables, donuts, and runtime bars
  # snapshot:
  #   output_dir: "."           # Directory where snapshot files are written
  #   message_preview_limit: 20 # Max message previews per queue in snapshots

# [Environments] Target broker environment profiles
environments:
  dev:
    # 1. Connection (Broker connection parameters)
    broker_type: "auto"         # Broker type: "auto", "classic", "artemis"
    protocol: "stomp"           # "stomp", "amqp", or "jolokia" (Artemis Jolokia-only mode)
    host: "${MQ_HOST:-127.0.0.1}"
    username: "${MQ_USER}"
    password: "${MQ_PASS}"
    readonly: false             # Read-only mode (blocks all mutating/destructive actions)
    # danger: false             # Highlight environment badge as danger/prod (omit for "prod" heuristic)

    # 2. Ports, TLS & Paths
    ports:
      stomp: "${MQ_STOMP_PORT:-61613}" # STOMP port (default: 61613)
      amqp: "${MQ_AMQP_PORT:-5672}"    # AMQP 1.0 port (default: 5672)
      web: "${MQ_WEB_PORT:-8161}"      # Web console / Jolokia port (default: 8161)
    # tls:
    #   enabled: false          # Enable HTTPS / AMQPS / STOMP+SSL
    #   ca_file: ""             # Custom CA bundle PEM path
    #   cert_file: ""           # Optional mTLS client certificate PEM path
    #   key_file: ""            # Optional mTLS client private key PEM path
    #   insecure_skip_verify: false
    #   server_name: ""
    # paths:
    #   jolokia_url: ""         # Full Jolokia URL override (for HTTPS/reverse proxies)
    #   jolokia_path: ""        # Custom Jolokia endpoint path (e.g. "/console/jolokia")
    #   jolokia_origin: ""      # Explicit Origin header for strict CORS / reverse proxies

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
      browse_limit: 1000        # Messages fetched per batch (infinite scroll up to 10,000)
      stomp_prefetch: 10000     # STOMP activemq.prefetchSize header value (Classic)
      temp_queue_prefix: "CLI.TEMP." # Temporary queue prefix for large payload reads

    # 5. JMX & Jolokia Tuning
    jmx:
      max_depth: 10             # Jolokia maxDepth
      max_collection_size: 10000 # Jolokia maxCollectionSize
      # max_response_bytes: 67108864 # Max Jolokia HTTP response body size (default: 64 MiB)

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

*(Note: Legacy flat configuration fields such as `stomp_port`, `jolokia_timeout`, etc., remain backward compatible.)*

> 💡 **Environment Variable Substitution & Security Policy**
> - **`${VAR}` (required, fail-closed):** Fails immediately if `VAR` is unset or set to an empty string (`""`). Use this for credentials (`MQ_USER`, `MQ_PASS`, `MQ_PROD_USER`, `MQ_PROD_PASS`) and production hosts (`MQ_PROD_HOST`) so no default credentials are ever assumed.
> - **`${VAR:-default}` (optional default):** Uses `VAR` when non-empty, or falls back to `default` when `VAR` is unset or empty (for example, `${MQ_HOST:-127.0.0.1}` for local development).
> - **Strict `${...}`-only expansion:** Only explicit `${...}` placeholders are expanded; bare `$` characters in passwords or values (such as `pa$word` or `$100`) are preserved literally.
> - **Per-environment selective expansion:** Launching with `--env dev` only expands `global` settings and `environments.dev`, so `MQ_PROD_*` variables are not required when targeting `dev`.
> - **`.env` / `run_amqcli.sh`:** Export required variables in your shell or define them in a local `.env` file (mode `0600`, excluded from Git) and launch with `build/run_amqcli.sh` (or source `.env` before running `./amqcli`).

### 2. Run amqcli

```bash
# Run with default environment ('dev', auto-detects Classic or Artemis)
./amqcli

# Specify a different environment from config.yml (e.g., read-only 'prod')
./amqcli --env prod

# Override the readonly setting explicitly (e.g., allow writes in prod)
./amqcli --env prod --readonly=false

# Use a custom configuration file path
./amqcli --config /path/to/custom_config.yml

# Force ASCII glyphs (auto-detected on TERM=dumb/vt/aix) / disable ANSI colors (also honors NO_COLOR)
./amqcli --ascii --no-color

# Show application version
./amqcli --version
```

### 3. Keyboard &amp; Mouse Shortcuts

#### Common Navigation &amp; Message Operations
- `↑`/`↓`, `j`/`k`, `PgUp`/`PgDn`, `Home`/`End` : Navigate items and pages (Vim-style + mouse click &amp; wheel supported).
- `Enter` : Select / Browse Queue / View Message Details / Drill into Session Detail.
- `Space` : Multi-select messages in Message List (or Pause/Resume Address on Artemis).
- `c` : Copy Message Payload to Clipboard (in Message Details).
- `C` : Create Queue / Address / Topic.
- `S` : Send Message.
- `d` / `D` : Delete selected item(s) or Queue/Address/Topic.
- `p` / `P` : Open Time-based Delete popup in Message List (or Purge/Pause Queue depending on view).
- `m` / `M` : Move Message (or MoveAll Messages on Artemis).
- `r` / `R` : Refresh current view / Retry Message in Message Details (useful for DLQ).
- `I` : View Queue Info &amp; Statistics (Consumers &amp; Producers).
- `F3` / `Ctrl+F` / `/` : Search messages or filter tables/JMX attributes inline.
- `Esc` : Go Back / clear active filter.
- `q` / `Ctrl+C` : Quit application.

#### ActiveMQ Classic Specific
- `Tab` / `T` : Switch between Queues and Topics views (`Tab` / `1` / `2` / `←` / `→` switches Consumers/Subscribers ↔ Producers inside Queue Info / Topic Detail).
- `I` / `Enter` : Open Queue Info (`I` on Queues), browse Queue messages (`Enter` on Queues), or open Topic Detail (`Enter` on Topics).
- `P` : Purge selected Queue (on Queues) or open Time-based Delete popup (in Message List).
- `N` : Open active Connections view.
- `U` : Toggle System Usage &amp; JVM panel (CPU/Memory/Store/Temp/Heap/Threads) and per-queue/topic `Memory`/`Disk` columns.
- `O` : Export Live Diagnostic Snapshot (7-section Full Broker snapshot on Queues/Topics; Queue snapshot inside Queue Info).

#### ActiveMQ Artemis Specific
- `1`–`4` : Switch top-level tabs (`[1] Artemis`, `[2] Artemis JMX`, `[3] JMX`, `[4] Runtime`).
- `H` / `B` / `A` / `T` / `N` / `e` / `U` / `O` / `Tab` : Switch `[1] Artemis` views (Status, Broker Diagram, Addresses, Topics, Connections, Sessions, Consumers, Producers, cycle views).
- `s` : Cycle sort column on filterable Artemis tables.
- `P` / `E` / `R` / `M` / `Y` : On Queues — Pause/Resume (`P`), Expire Messages (`E`), Reset Counter (`R`), MoveAll (`M`), RetryAll (`Y`).
- `H` (in Message List) : Change Message Priority (`0`–`9`).
- `W` / `Ctrl+S` : Export Live Full Artemis Diagnostic Snapshot from `[1] Artemis` views (`o`/`O` inside Queue Info or `[2] Artemis JMX` Queue view exports a Queue Snapshot).
- `t` / `[` / `]` : In `[2] Artemis JMX`, cycle target type (`Queue` ↔ `Address` ↔ `Acceptor`) and target item.
- `/` / `e` : Filter JMX attributes inline (`/`), or edit writable Broker JMX attributes (`e` in `[3] JMX` with `y` confirmation).

---

## Advanced

### Client ID Formatting

If you are developing your own AMQP or STOMP clients and want `amqcli` to display **PID** and **Uptime** metrics for your client connections/consumers (on Classic, and as a fallback on Artemis when broker-native `CreationTime` is not populated), you can include them in your `client-id` (STOMP) or `ContainerID` (AMQP):

- **PID**: A 4 to 8 digit number (automatically skipped on default ActiveMQ `ID:...` client IDs so ephemeral ports are never misidentified as PIDs).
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
By including these numeric blocks in your client ID, `amqcli` extracts them alongside broker metadata to display PID and Uptime fields for active clients.
