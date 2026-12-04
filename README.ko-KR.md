<p align="center">
  <img src="https://img.shields.io/badge/amqcli-ActiveMQ%20Classic%20%26%20Artemis%20TUI-4A90D9?style=for-the-badge&logo=apache-activemq&logoColor=white" alt="amqcli banner">
</p>

<h1 align="center">💫 amqcli — ActiveMQ Classic &amp; Artemis TUI Client</h1>

<p align="center">
  <b>터미널 환경에서 Apache ActiveMQ Classic과 Apache ActiveMQ Artemis 브로커를 관리할 수 있습니다.</b><br>
  메시지 조회, 큐/주소/토픽 관리, JMX·런타임 모니터링을 키보드와 마우스로 제어합니다.
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Go-1.25+-00ADD8?style=for-the-badge&logo=go&logoColor=white" alt="Go Version">
  <a href="https://amqcli.pages.dev/"><img src="https://img.shields.io/badge/Website-amqcli.pages.dev-4A90D9?style=for-the-badge&logo=cloudflarepages&logoColor=white" alt="Website"></a>
  <img src="https://img.shields.io/badge/License-MIT-green?style=for-the-badge" alt="License: MIT">
  <img src="https://img.shields.io/badge/Platform-Linux%20%7C%20macOS%20%7C%20Windows%20%7C%20AIX-lightgrey?style=for-the-badge" alt="Platform">
  <img src="https://img.shields.io/badge/Arch-amd64%20%7C%20arm64%20%7C%20ppc64-00ADD8?style=for-the-badge" alt="Architecture">
  <img src="https://img.shields.io/badge/CGO-Disabled-orange?style=for-the-badge" alt="CGO Disabled">
  <a href="README.md"><img src="https://img.shields.io/badge/Lang-English-red?style=for-the-badge" alt="English"></a>
</p>

---

## 프로젝트 개요

**amqcli**는 [Apache ActiveMQ Classic](https://activemq.apache.org/components/classic/) 및 [Apache ActiveMQ Artemis](https://activemq.apache.org/components/artemis/) 브로커를 관리·모니터링하기 위한 **TUI(Terminal User Interface)** 도구입니다. Go 언어와 [charmbracelet/bubbletea](https://github.com/charmbracelet/bubbletea) 기반으로 작성되었으며, 키보드·마우스 기반 터미널 인터페이스를 제공합니다.

Jolokia(JMX)로 대상 브로커가 **Classic**인지 **Artemis**인지 판별해 해당 브로커 전용 TUI를 실행하며, AMQP 1.0·STOMP·Jolokia 단독 모드를 지원합니다.

```mermaid
flowchart LR
    %% Styles
    classDef default fill:#f9f9f9,stroke:#333,stroke-width:1px,color:#333
    classDef highlight fill:#e1f5fe,stroke:#0288d1,stroke-width:2px,color:#01579b,font-weight:bold
    classDef engine fill:#fff3e0,stroke:#f57c00,stroke-width:2px,color:#e65100,font-weight:bold
    classDef amqcli fill:#ccfbf1,stroke:#0d9488,stroke-width:2px,color:#134e4a,font-weight:bold

    A["💻 터미널 사용자<br/>(키보드 & 마우스)"]:::highlight -->|Interact| B("⚡ amqcli<br/>(Classic / Artemis TUI)"):::amqcli
    B -->|Jolokia / JMX<br/>자동 감지 및 관리| C{"📦 ActiveMQ Classic<br/>또는 ActiveMQ Artemis"}:::engine
    B -->|AMQP 1.0 / STOMP<br/>또는 Jolokia 단독| C
    C -.->|실시간 메트릭<br/>JMX 및 메시지 반환| B
```

---

## 실행 화면

### ActiveMQ Classic

<img src="https://raw.githubusercontent.com/xvlet/amqcli/master/classic_demo.gif" width="100%">

### ActiveMQ Artemis

<img src="https://raw.githubusercontent.com/xvlet/amqcli/master/artemis_demo.gif" width="100%">

---

## 주요 기능

<table>
<tr><td><b>듀얼 브로커 자동 감지</b></td><td>Jolokia를 통해 <b>ActiveMQ Classic</b>과 <b>ActiveMQ Artemis</b>를 판별(또는 <code>broker_type</code> 명시)하여 브로커별 TUI를 실행합니다.</td></tr>
<tr><td><b>ActiveMQ Classic TUI</b></td><td><b>Queues</b>, <b>Topics</b>, <b>Queue Info / Topic Detail</b>(Consumers/Subscribers 및 <code>dynamicProducer</code> 포함 Producers), <b>Connections</b>, <b>Message List / Detail</b>, 토글형 <b>System Usage &amp; JVM</b> 패널(<code>U</code>, 큐/토픽별 <code>Memory</code>/<code>Disk</code> 컬럼 연동), 7섹션 브로커·큐 진단 스냅샷(<code>O</code>)을 제공합니다.</td></tr>
<tr><td><b>ActiveMQ Artemis 4-탭 TUI</b></td><td><code>[1] Artemis</code>(Status 메모리/디스크 게이지·Acceptors, Broker Diagram, Topology/Diverts, Addresses, Queues, Topics, Connections, Sessions/SessionDetail, Consumers, Producers), <code>[2] Artemis JMX</code>(Queue/Address/Acceptor 속성·연산), <code>[3] JMX</code>(~90개 브로커 속성 <code>/</code> 필터 및 인라인 편집), <code>[4] Runtime</code>(JVM 메트릭, System Properties, Threads 스택 트레이스)를 제공합니다.</td></tr>
<tr><td><b>큐·주소·토픽 관리</b></td><td>Classic·Artemis 공통으로 큐/토픽 생성·퍼지(Purge)·삭제를 지원하며, Artemis에서는 일시중지/재개, 카운터 초기화, Address(<code>ANYCAST</code> / <code>MULTICAST</code> / 복합 라우팅), 큐 옵션(Filter, Durable, MaxConsumers, PurgeOnNoConsumers)을 추가로 지원합니다.</td></tr>
<tr><td><b>메시지 조회 및 제어</b></td><td>공통: 무한 스크롤 페이징(최대 10,000행), 검색/필터, 페이로드 미리보기·클립보드 복사, 전송(Send), 단건/다중 삭제, 시간 기준 일괄 삭제, 이동(Move), 재시도(Retry). Artemis 확장: 복사(Copy), 전체 이동(MoveAll), 전체 재시도(RetryAll), 만료(Expire), 우선순위 변경(<code>0</code>~<code>9</code>).</td></tr>
<tr><td><b>메시징 프로토콜 및 TLS</b></td><td><b>STOMP</b>(Classic 기본값, <code>activemq.prefetchSize</code> 브라우즈 및 Artemis 비파괴 Jolokia 우회), <b>AMQP 1.0</b>(Artemis 기본값, <code>TargetCapabilities</code>·<code>Durable: true</code>·<code>msg.Value</code> 디코딩), <b>Jolokia 단독 모드</b>(<code>protocol: jolokia</code>, Artemis), 사용자 지정 CA/클라이언트 인증서 기반 <b>TLS/mTLS</b>(HTTPS, AMQPS, STOMP+SSL)를 지원합니다.</td></tr>
<tr><td><b>클라이언트 및 라이프사이클 모니터링</b></td><td>활성 Connections, Sessions, Consumers, Producers(Classic <code>dynamicProducer</code> 포함)의 원격 주소·PID·Uptime을 조회하고, Artemis에서 Connection/Session/Consumer 종료를 지원합니다.</td></tr>
<tr><td><b>진단 스냅샷 추출</b></td><td>브로커 데이터를 조회하여 <code>0600</code> 권한의 텍스트 리포트로 저장합니다. 전체 브로커 스냅샷(Classic 7섹션 / Artemis 12섹션)과 개별 큐 스냅샷(메트릭, 컨슈머, 프로듀서, 상위 20건 메시지 미리보기)을 지원합니다.</td></tr>
<tr><td><b>키보드·마우스 조작</b></td><td>Catppuccin 테마(VT100 Fallback), 상단 탭/단축키 클릭, 테이블 행 클릭 및 마우스 휠 스크롤, 인라인 <code>/</code> 필터링, <code>s</code> 정렬을 지원합니다.</td></tr>
<tr><td><b>운영 안전 제어 (Read-Only &amp; 2단계 확인)</b></td><td><code>config.yml</code>의 <code>readonly: true</code> 또는 <code>--readonly</code> 플래그로 변경/삭제 작업을 차단(<code>[READ-ONLY]</code>·<code>[PROD]</code> 뱃지 표시)하며, 변경성 JMX 연산 및 전체 만료에는 명시적 <code>y</code> 2단계 확인을 요구합니다.</td></tr>
</table>

---

## 요구 사항

`amqcli`는 단일 바이너리로 정적 컴파일(`CGO_ENABLED=0`)되므로, 실행 시 **외부 라이브러리 의존성을 요구하지 않습니다**.

| 도구 | 목적 |
|------|---------|
| [Apache ActiveMQ Classic](https://activemq.apache.org/components/classic/) 또는 [Apache ActiveMQ Artemis](https://activemq.apache.org/components/artemis/) | 대상 메시지 브로커입니다. Jolokia(REST/HTTP) 엔드포인트와 AMQP/STOMP 포트 접근이 허용되어야 합니다(Artemis `protocol: jolokia` 사용 시 Jolokia 포트만으로 동작). |

### 호환성 매트릭스 (Compatibility Matrix)

| Broker Type | 버전 | TUI 대시보드 &amp; JMX (Jolokia) | 메시지 송수신 (AMQP / STOMP / Jolokia) | 비고 |
| :--- | :--- | :---: | :---: | :--- |
| **ActiveMQ Classic** | 5.x ~ 6.x | 🟢 지원 | 🟢 지원 | ActiveMQ Classic 6.2.0 테스트 완료. `dynamicProducer` MBean 포함. |
| **ActiveMQ Artemis** | 2.x | 🟢 지원 | 🟢 지원 | ActiveMQ Artemis 2.55.0 테스트 완료. AMQP 1.0(기본값), STOMP, Jolokia 단독 모드 지원. |

> *참고: `broker_type: "auto"` 설정 시 Classic/Artemis를 판별합니다. Artemis 환경에서는 `protocol: "amqp"`(생략 시 기본값)를 사용하며, 메시징 포트가 차단된 환경에서는 `protocol: "jolokia"`로 관리 및 메시지 조회/전송을 수행할 수 있습니다.*

---

## TUI 구성

### ActiveMQ Classic TUI 구성

**ActiveMQ Classic** 브로커에 접속하면 다음 화면과 오버레이를 제공합니다:

| 화면 / 오버레이 | 제공 기능 |
| :--- | :--- |
| **Queues** (기본 화면) | Pending, Consumers, Enqueued, Dequeued(Usage 활성화 시 `Memory`/`Disk` 포함) 표시. 생성(`C`), 전송(`S`), 퍼지(`P`), 삭제(`D`), 메시지 브라우즈(`Enter`), 큐 상세(`I`), 연결 목록(`N`), Usage 토글(`U`), 전체 브로커 스냅샷(`O`). |
| **Topics** (`Tab` / `T`) | Consumers, Enqueued, Dequeued(Usage 활성화 시 `Memory`/`Disk` 포함) 표시. 생성(`C`), 전송(`S`), 삭제(`D`), 토픽 상세(`Enter`), 연결 목록(`N`), Usage 토글(`U`), 전체 브로커 스냅샷(`O`). |
| **Queue Info &amp; Topic Detail** (`I` / `Enter`) | 대상별 메트릭(Memory/Store 사용량 포함) 및 Consumers/Subscribers ↔ Producers 분할 테이블(`Tab` / `1` / `2` / `←` / `→`, `dynamicProducer` MBean 포함). Queue Info에서 큐 스냅샷(`O`) 추출 지원. |
| **Connections** (`N`) | 활성 클라이언트 연결 목록(원격 주소, Client ID, 추출된 PID 및 Uptime) 조회. |
| **Message List &amp; Detail** (Queue에서 `Enter`) | 무한 스크롤 페이징, `/` / `F3` / `Ctrl+F` 검색, `Space` 다중 선택, 단건/다중 삭제(`d`), 퍼지(`D`), 시간 기준 일괄 삭제(`P`), 페이로드 복사(`c`), 이동(`m`), 재시도(`r`). |
| **System Usage &amp; JVM 오버레이** (`U` / `global.view_stats`) | 상단 토글 패널에 CPU, Memory%, Store%(상한 포함), Temp%, JVM Heap/Threads를 표시하고 큐·토픽 목록의 `Memory`/`Disk` 컬럼과 동기화. |

### ActiveMQ Artemis TUI 구성

**ActiveMQ Artemis** 브로커에 접속하면 4개 상단 탭 구조로 표시됩니다:

| 상단 탭 | 제공 화면 및 주요 기능 |
| :--- | :--- |
| **`[1] Artemis`** | 9개 뷰 전환: **Status** (`H`, 메모리/디스크 게이지·Acceptors·Broker Network/Topology 토글), **Broker Diagram** (`B`), **Addresses** (`A`, 생성/삭제/일시중지·재개/전송/큐 생성), **Queues** (`Tab`, 옵션 지정 큐 생성·일시중지/재개·퍼지·만료·카운터 초기화·MoveAll/RetryAll·메시지 브라우즈·큐 상세), **Topics** (`T`, CRUD 및 토픽 상세), **Connections** (`N`, 세션 드릴다운·종료), **Sessions** (`e`, SessionDetail 컨슈머/프로듀서 조회·종료), **Consumers** (`U`, 종료), **Producers** (`O`). |
| **`[2] Artemis JMX`** | **Queue ↔ Address ↔ Acceptor** 다중 대상 순환(`t`), 항목 전환(`[`, `]`), 속성 인라인 필터(`/`), JMX 연산 실행(Acceptor `start()`/`stop()`/`reload()` 포함), 차트. |
| **`[3] JMX`** | 브로커 JMX 검사(~90개 속성, `/` 필터 및 쓰기 가능 속성 `e` 인라인 편집), 브로커 JMX 연산, 차트. |
| **`[4] Runtime`** | JVM 메트릭(Heap/Non-Heap/시스템 메모리, CPU, 스레드, FD), System Properties(`/` 필터), Threads 목록 및 스택 트레이스 조회. |

---

## 설치 방법

다음 방법 중 하나를 선택하여 `amqcli`를 설치할 수 있습니다.

### 1. Homebrew (macOS / Linux)
커스텀 탭을 통해 Homebrew로 설치 및 업그레이드할 수 있습니다:
```bash
brew install xvlet/amqcli/amqcli
```

### 2. 설치 스크립트 (Quick Install)
운영체제에 맞는 설치 스크립트로 최신 릴리즈를 설치합니다.

**macOS / Linux (Shell)**
```bash
curl -fsSL https://amqcli.pages.dev/install.sh | sh
```

**Windows (PowerShell)**
```powershell
powershell -ExecutionPolicy Bypass -c "irm https://amqcli.pages.dev/install.ps1 | iex"
```
> **참고:** 설치 스크립트는 `~/.amqcli.yml`이 없을 때 기본 설정 파일을 복사합니다. 기본 `dev` 프로필은 Fail-Closed 정책으로 `MQ_USER`와 `MQ_PASS` 환경 변수가 설정되어 있어야 실행됩니다.

### 3. Go 명령어 사용 (go install)
Go(1.25 이상)가 설치된 환경에서는 `go install` 명령어로 설치할 수 있습니다:
```bash
go install github.com/xvlet/amqcli/cmd/amqcli@latest
```

### 4. 컴파일된 바이너리 다운로드
Go가 설치되어 있지 않고 실행 파일만 바로 사용하고 싶다면, 최신 릴리즈에서 바이너리를 직접 다운로드하세요.
- [Releases 페이지에서 바이너리 다운로드](https://github.com/xvlet/amqcli/releases)

다운로드 후 압축을 풀고 실행 권한을 부여한 뒤 실행합니다:
```bash
tar -xzf amqcli_linux_amd64.tar.gz
chmod +x amqcli
./amqcli -h
```

### 5. Docker (GHCR)
GitHub Container Registry(GHCR)를 통해 배포되는 공식 Docker 이미지를 이용해 바로 실행할 수 있습니다:
```bash
docker run -it --rm -v $(pwd)/config.yml:/app/config.yml ghcr.io/xvlet/amqcli:latest
```
> **주의:** 이 명령어를 실행하기 **전**에 현재 디렉토리에 반드시 `config.yml` 파일이 존재해야 합니다. 로컬에 파일이 없을 경우 Docker가 이를 폴더(디렉토리)로 인식하고 생성하여 마운트하므로 실행 에러가 발생합니다. 또한 컨테이너가 비루트 유저 `amqcli`(UID `10001`)로 실행되므로, 마운트하는 `config.yml`에 읽기 권한(`chmod 644 config.yml` 등)이 부여되어 있어야 합니다.

---

## 시작하기

### 1. 설정 파일 (`config.yml`) 구성

`amqcli`는 환경(예: `dev`, `prod`) 단위로 브로커를 관리하기 위해 `config.yml` 설정 파일을 사용합니다. 실행 파일과 동일한 경로에 파일을 생성하거나, 전역으로 사용할 수 있도록 사용자 홈 디렉토리에 `~/.amqcli.yml`(또는 `~/.config/amqcli/config.yml`, `/etc/amqcli/config.yml`)을 생성할 수 있습니다.

```yaml
# config.yml 예시
global:
  refresh_interval: 1s
  encoding: "utf-8"
  view_stats: false
  # ascii_mode: false           # ASCII 글리프 강제 (TERM=dumb/vt/aix 또는 비-UTF-8 LANG 자동 감지)
  # default_time_delete: "3d"   # 기간 삭제 팝업 기본값 (예: "3d", "12h", "30m")
  # thresholds:
  #   warn_percent: 70          # 경고 임계치(%) — 테이블·도넛·런타임 바 공통
  #   crit_percent: 85          # 위험 임계치(%) — 테이블·도넛·런타임 바 공통
  # snapshot:
  #   output_dir: "."           # 스냅샷 파일 저장 디렉터리
  #   message_preview_limit: 20 # 큐 스냅샷 메시지 미리보기 최대 건수

environments:
  dev:
    broker_type: "auto" # "auto", "classic", 또는 "artemis" (기본값: auto)
    protocol: "stomp"   # "stomp", "amqp", 또는 "jolokia" (Artemis 전용 단독 모드)
    host: "${MQ_HOST:-127.0.0.1}"
    username: "${MQ_USER}"
    password: "${MQ_PASS}"
    readonly: false
    # danger: false     # 위험/운영 뱃지 강조 여부 (미지정 시 환경명 "prod" 기준 판별)
    ports:
      stomp: "${MQ_STOMP_PORT:-61613}" # 선택 사항 (기본값: 61613)
      amqp: "${MQ_AMQP_PORT:-5672}"    # 선택 사항 (기본값: 5672)
      web: "${MQ_WEB_PORT:-8161}"      # 선택 사항 (기본값: 8161)
    # tls:
    #   enabled: false          # HTTPS / AMQPS / STOMP+SSL 활성화
    #   ca_file: ""             # 사용자 지정 CA 번들 PEM 경로
    #   cert_file: ""           # 선택 mTLS 클라이언트 인증서 PEM 경로
    #   key_file: ""            # 선택 mTLS 클라이언트 개인키 PEM 경로
    #   insecure_skip_verify: false
    #   server_name: ""
    # paths:
    #   jolokia_url: ""         # Jolokia 전체 URL 직접 지정 (HTTPS/리버스 프록시용)
    #   jolokia_path: ""        # 사용자 지정 Jolokia 경로 (예: "/console/jolokia")
    #   jolokia_origin: ""      # CORS/리버스 프록시용 명시적 Origin 헤더
    timeouts:
      jolokia: 10s
      probe: 2s
      stomp_receive: 2s
      stomp_delete: 1s
      amqp_session: 5s
      amqp_receive: 2s
    messaging:
      default_ttl: 30s
      browse_limit: 1000
      stomp_prefetch: 10000
      temp_queue_prefix: "CLI.TEMP."
    jmx:
      max_depth: 10
      max_collection_size: 10000
      # max_response_bytes: 67108864 # Jolokia HTTP 응답 최대 바이트 (기본값: 64 MiB)

  prod:
    broker_type: "auto"
    protocol: "amqp"
    host: "${MQ_PROD_HOST}"
    username: "${MQ_PROD_USER}"
    password: "${MQ_PROD_PASS}"
    readonly: true
    ports:
      amqp: "5672"      # 선택 사항 (기본값: 5672)
      web: "8161"       # 선택 사항 (기본값: 8161)
    timeouts:
      amqp_session: 10s
      amqp_receive: 3s
    messaging:
      default_ttl: 60s
      browse_limit: 500
```

> 💡 **환경 변수 치환 및 Fail-Closed 보안 정책**
> - **`${VAR}` (필수, fail-closed):** 환경 변수가 미설정이거나 빈 문자열(`""`)이면 즉시 오류를 반환하고 실행을 중단합니다. 자격증명(`MQ_USER`, `MQ_PASS`, `MQ_PROD_USER`, `MQ_PROD_PASS`) 및 운영 호스트(`MQ_PROD_HOST`)에 사용하여 기본 비밀번호나 리터럴 노출을 방지합니다.
> - **`${VAR:-default}` (선택 기본값):** 변수가 설정되어 있고 비어 있지 않으면 그 값을 사용하고, 미설정 또는 빈 값일 때 `default`를 사용합니다(예: 로컬 개발용 `${MQ_HOST:-127.0.0.1}`).
> - **엄격한 `${...}` 전용 치환:** 명시적인 `${...}` 형식만 치환되며, 비밀번호 등에 포함된 단독 `$` 문자(예: `pa$word`, `$100`)는 변경 없이 원문 그대로 보존됩니다.
> - **환경별 선택 확장:** `--env dev`로 실행하면 `global` 설정과 `environments.dev`만 확장·검증하므로 `dev` 실행 시 `MQ_PROD_*` 환경 변수는 필요하지 않습니다.
> - **`.env` 및 `run_amqcli.sh` 활용:** 셸에서 환경 변수를 export하거나 Git에 추적되지 않는 로컬 `.env` 파일(권한 `0600` 권장)에 정의한 뒤 `build/run_amqcli.sh`로 실행(또는 `.env`를 로드한 후 `./amqcli` 실행)할 수 있습니다.

### 2. amqcli 실행 및 플래그 옵션

```bash
# 기본 환경('dev', Classic/Artemis 자동 감지)으로 실행할 경우
./amqcli

# config.yml 내에 정의된 특정 환경(예: 읽기 전용 'prod')으로 실행할 경우
./amqcli --env prod

# 읽기 전용 설정을 명시적으로 무시하고 쓰기 권한 활성화 (예: 운영 긴급 조치)
./amqcli --env prod --readonly=false

# 특정 경로의 설정 파일을 명시하여 실행할 경우
./amqcli --config /path/to/custom_config.yml

# ASCII 글리프 강제(TERM=dumb/vt/aix 자동 감지) 및 ANSI 색상 비활성화(NO_COLOR 자동 반영)
./amqcli --ascii --no-color

# 버전 확인
./amqcli --version
```

### 3. 주요 단축키 (키보드 &amp; 마우스)

#### 공통 조작 및 메시지 제어
- `↑`/`↓`, `j`/`k`, `PgUp`/`PgDn`, `Home`/`End` : 리스트 상하 이동 및 페이징 (Vim 스타일 키바인딩 및 마우스 클릭·휠 스크롤 지원)
- `Enter` : 항목 선택 / 큐 메시지 조회 / 메시지 상세 보기 / 세션 상세 드릴다운
- `Space` : 메시지 리스트 다중 선택 (Artemis Addresses 화면에서는 일시중지/재개)
- `c` : 메시지 상세 화면에서 페이로드 클립보드 복사
- `C` : 큐 / 주소 / 토픽 생성 (Create)
- `S` : 메시지 전송 (Send)
- `d` / `D` : 선택한 메시지/큐/주소/토픽 삭제
- `p` / `P` : 메시지 리스트에서 기간 단위 일괄 삭제 팝업 열기 (큐 화면에서는 Purge/Pause)
- `m` / `M` : 메시지 이동 (상세 화면 또는 목록) / MoveAll (Artemis)
- `r` / `R` : 현재 화면 새로고침 / 메시지 상세 화면에서 재시도(Retry, DLQ 재처리)
- `I` : 큐 통계 및 상세 정보 확인 (Consumers &amp; Producers)
- `F3` / `Ctrl+F` / `/` : 메시지 검색 또는 테이블·JMX 속성 인라인 필터링
- `Esc` : 뒤로 가기 / 활성 필터 해제
- `q` / `Ctrl+C` : 애플리케이션 종료

#### ActiveMQ Classic 전용
- `Tab` / `T` : Queues ↔ Topics 화면 전환 (Queue Info / Topic Detail 화면에서는 `Tab` / `1` / `2` / `←` / `→`로 Consumers/Subscribers ↔ Producers 전환)
- `I` / `Enter` : Queue Info 조회(`I`, Queues 화면), 큐 메시지 브라우즈(`Enter`, Queues 화면), Topic Detail 조회(`Enter`, Topics 화면)
- `P` : 선택한 큐 퍼지(Queues 화면) / 시간 기준 일괄 삭제 팝업 열기(메시지 리스트 화면)
- `N` : 활성 연결(Connections) 목록 조회
- `U` : 상단 System Usage &amp; JVM 패널(CPU/Memory/Store/Temp/Heap/Threads) 및 큐·토픽 `Memory`/`Disk` 컬럼 토글
- `O` : 실시간 진단 스냅샷 추출 (Queues/Topics 화면: 7섹션 전체 브로커 / Queue Info 화면: 해당 큐 전용)

#### ActiveMQ Artemis 전용
- `1`~`4` : 상단 탭 전환 (`[1] Artemis`, `[2] Artemis JMX`, `[3] JMX`, `[4] Runtime`)
- `H` / `B` / `A` / `T` / `N` / `e` / `U` / `O` / `Tab` : `[1] Artemis` 9개 뷰 전환 (Status, Broker Diagram, Addresses, Topics, Connections, Sessions, Consumers, Producers, 순환)
- `s` : 필터 가능 테이블 정렬 컬럼 순환
- `P` / `E` / `R` / `M` / `Y` : Queues 화면 — 일시중지/재개(`P`), 메시지 만료(`E`), 카운터 초기화(`R`), 전체 이동(`M`), 전체 재시도(`Y`)
- `H` (메시지 리스트) : 메시지 우선순위 변경 (`0`~`9`)
- `W` / `Ctrl+S` : `[1] Artemis` 메인 화면에서 실시간 전체 진단 스냅샷 추출 (`QueueInfo` 또는 `[2] Artemis JMX` 큐 검사 중 `o`/`O`는 큐 전용 스냅샷 추출)
- `t` / `[` / `]` : `[2] Artemis JMX`에서 대상 타입(`Queue` ↔ `Address` ↔ `Acceptor`) 및 대상 항목 순환
- `/` / `e` : JMX 속성 인라인 필터링(`/`), `[3] JMX`에서 쓰기 가능 브로커 속성 편집(`e`, `y` 2단계 확인)

---

## 고급 설정

### Client ID 포맷팅 및 연동 (Advanced)

AMQP나 STOMP 클라이언트를 직접 개발할 때, `amqcli`의 연결(Connection) 및 컨슈머 목록 화면에서 클라이언트의 **PID(프로세스 ID)**와 **Uptime(실행 시간)**을 모니터링할 수 있습니다. (Artemis는 브로커 네이티브 `CreationTime`을 우선 사용하며, 미제공 시 아래 포맷으로 자동 보완합니다.)

`amqcli`는 `client-id`(STOMP) 또는 `ContainerID`(AMQP)에서 다음 패턴을 추출합니다:
- **PID**: 4~8자리의 연속된 숫자 (ActiveMQ 기본 자동 생성 `ID:...` 접두사는 임시 포트를 PID로 오인하지 않도록 자동 제외)
- **Timestamp**: 10~14자리의 Unix Timestamp (초 또는 밀리초)

**권장 포맷**:
```text
[어플리케이션명]-[PID]-[UnixTimestamp]-[WorkerID (또는 DrainerID)]
```

**적용 예시 (Go 언어)**:
```go
// 12345 = PID, 1698765432000 = Unix Timestamp(ms)
clientID := fmt.Sprintf("my-worker-%d-%d", os.Getpid(), time.Now().UnixMilli())
```
위 형식으로 클라이언트 ID를 지정하면 `amqcli`에서 브로커 메타데이터와 함께 PID와 Uptime이 표시됩니다.
