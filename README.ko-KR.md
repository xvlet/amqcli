<p align="center">
  <img src="https://img.shields.io/badge/amqcli-ActiveMQ%20TUI%20Client-4A90D9?style=for-the-badge&logo=apache-activemq&logoColor=white" alt="amqcli banner">
</p>

<h1 align="center">💫 amqcli — ActiveMQ TUI Client</h1>

<p align="center">
  <b>터미널 환경에서 Apache ActiveMQ 브로커를 손쉽게 관리하세요.</b><br>
  메시지 조회, 큐 관리, 통계 모니터링 기능이 세련된 TUI 환경에서 모두 제공됩니다.
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Go-1.25+-00ADD8?style=for-the-badge&logo=go&logoColor=white" alt="Go Version">
  <a href="https://amqcli.pages.dev/"><img src="https://img.shields.io/badge/Website-amqcli.pages.dev-4A90D9?style=for-the-badge&logo=cloudflarepages&logoColor=white" alt="Website"></a>
  <img src="https://img.shields.io/badge/License-MIT-green?style=for-the-badge" alt="License: MIT">
  <img src="https://img.shields.io/badge/Platform-Linux%20%7C%20macOS%20%7C%20Windows-lightgrey?style=for-the-badge" alt="Platform">
  <img src="https://img.shields.io/badge/Arch-amd64%20%7C%20arm64-blueviolet?style=for-the-badge" alt="Architecture">
  <img src="https://img.shields.io/badge/CGO-Disabled-orange?style=for-the-badge" alt="CGO Disabled">
  <a href="README.md"><img src="https://img.shields.io/badge/Lang-English-red?style=for-the-badge" alt="English"></a>
</p>

---

## 프로젝트 개요

**amqcli**는 [Apache ActiveMQ](https://activemq.apache.org/) 브로커를 손쉽게 관리하고 모니터링하기 위해 설계된 **TUI(Terminal User Interface)** 도구입니다. Go 언어와 [charmbracelet/bubbletea](https://github.com/charmbracelet/bubbletea) 프레임워크 기반으로 개발되어, 웹 관리자 콘솔을 대체할 수 있는 빠르고 키보드 친화적인 환경을 제공합니다.

Jolokia(JMX) 및 AMQP/STOMP 프로토콜과 직접 연동되므로, 터미널을 벗어나지 않고도 강력한 ActiveMQ 관리 기능을 모두 경험할 수 있습니다.

```mermaid
flowchart LR
    %% Styles
    classDef default fill:#f9f9f9,stroke:#333,stroke-width:1px,color:#333
    classDef highlight fill:#e1f5fe,stroke:#0288d1,stroke-width:2px,color:#01579b,font-weight:bold
    classDef engine fill:#fff3e0,stroke:#f57c00,stroke-width:2px,color:#e65100,font-weight:bold
    classDef amqcli fill:#e8eaf6,stroke:#3f51b5,stroke-width:2px,color:#1a237e,font-weight:bold

    A["💻 터미널 사용자<br/>(키보드 조작)"]:::highlight -->|Interact| B("⚡ amqcli<br/>(TUI Engine)"):::amqcli
    B -->|Jolokia / JMX| C{"📦 Apache ActiveMQ"}:::engine
    B -->|AMQP / STOMP| C
    C -.->|브로커 통계<br/>및 메시지 반환| B
```

---

## 실행 화면

<img src="https://raw.githubusercontent.com/xvlet/amqcli/master/demo.gif" width="100%">

---

## 주요 기능

<table>
<tr><td><b>TUI 기반 환경</b></td><td>Bubbletea로 구동되는 최신 크로스 플랫폼 터미널 인터페이스를 통해 부드러운 네비게이션과 Catppuccin 컬러 테마를 제공합니다. (구형 VT100 자동 Fallback 지원)</td></tr>
<tr><td><b>큐(Queue) 관리</b></td><td>모든 큐의 목록과 소비자(Consumer) 수, Enqueue/Dequeue 메트릭을 실시간으로 확인하고 큐 생성, 퍼지(Purge), 삭제 작업을 지원합니다.</td></tr>
<tr><td><b>메시지 조회</b></td><td>UI 환경 내에서 큐 내부의 메시지를 직접 조회하고, 메시지 속성과 페이로드(Payload), Correlation ID 등을 상세히 확인할 수 있습니다.</td></tr>
<tr><td><b>메시지 전송</b></td><td>AMQP 1.0 또는 STOMP 프로토콜을 통해 타겟 큐로 메시지를 즉시 전송할 수 있습니다.</td></tr>
<tr><td><b>브로커 통계</b></td><td>큐 리스트 화면에서 단축키(U)로 시스템 리소스(CPU, 메모리, 디스크) 사용량 및 스토어 크기 등의 상태를 토글하여 확인할 수 있습니다.</td></tr>
<tr><td><b>고급 삭제 기능</b></td><td>한 번에 여러 개의 메시지를 일괄 삭제하거나, 특정 시간 이전에 생성된 메시지를 필터링하여 일괄 삭제할 수 있습니다.</td></tr>
<tr><td><b>연결(Connection) 정보</b></td><td>활성화된 클라이언트 연결 정보, 리모트 주소, 유지 시간(Uptime) 등을 조회하여 브로커의 상태를 점검할 수 있습니다.</td></tr>
<tr><td><b>진단 스냅샷(Snapshot) 추출</b></td><td><code>o</code> 단축키를 통해 현재 컨텍스트에 맞춰 전체 브로커 덤프 또는 특정 큐의 심층 텍스트 리포트를 즉시 추출하여 장애 공유 및 티켓 발행에 활용할 수 있습니다.</td></tr>
<tr><td><b>운영 환경 안전 제어 (Read-Only)</b></td><td><code>config.yml</code>의 환경별로 <code>readonly: true</code>를 설정하거나 CLI 실행 시 <code>--readonly</code>를 부여해 치명적인 삭제/수정 작업을 원천 차단합니다. 또한 환경 이름에 맞게 시각적인 <code>[PROD]</code> 뱃지와 경고 색상이 UI에 자동 표출됩니다.</td></tr>
</table>

---

## 요구 사항

`amqcli`는 단일 바이너리로 정적 컴파일(Statically compiled) 되므로, 실행 시 **외부 라이브러리 의존성을 요구하지 않습니다**.

| 도구 | 목적 |
|------|---------|
| [Apache ActiveMQ](https://activemq.apache.org/) | 대상 메시지 브로커입니다. 내부적으로 Jolokia(REST API) 및 AMQP/STOMP 포트 접근이 허용되어야 정상 작동합니다. |

### 호환성 매트릭스 (Compatibility Matrix)

| Broker Type | 버전 | TUI 대시보드 (Jolokia) | 메시지 송수신 (AMQP/STOMP) | 비고 |
| :--- | :--- | :---: | :---: | :--- |
| **ActiveMQ Classic** | 5.x ~ 6.x | 🟢 완벽 지원 | 🟢 완벽 지원 | Native JMX/Jolokia MBean 기반 관리 지원 |
| **ActiveMQ Artemis** | 2.x ~ 3.x | 🚧 작업 중 (WIP) | 🚧 작업 중 (WIP) | 현재 개발 작업이 진행 중입니다. |

> *참고: `amqcli`는 브로커에 연결할 때 대상이 Classic인지 Artemis인지 자동으로 탐색하여 최적의 어댑터를 연결합니다.*


---

## 설치 방법

다음 방법 중 하나를 선택하여 `amqcli`를 설치할 수 있습니다.

### 1. Homebrew (macOS / Linux)
커스텀 탭을 통해 Homebrew로 매우 간단하게 설치 및 업그레이드할 수 있습니다:
```bash
brew tap xvlet/amqcli
brew trust xvlet/amqcli
brew install amqcli
```

### 2. 간편 설치 스크립트 (Quick Install)
운영체제에 맞는 설치 스크립트를 사용하여 최신 릴리즈를 가장 쉽게 설치하는 방법입니다.

**macOS / Linux (Shell)**
```bash
curl -fsSL https://amqcli.pages.dev/install.sh | sh
```

**Windows (PowerShell)**
```powershell
powershell -ExecutionPolicy Bypass -c "irm https://amqcli.pages.dev/install.ps1 | iex"
```

### 3. Go 명령어 사용 (go install)
Go(1.25 이상)가 설치된 환경이라면 `go install` 명령어로 쉽게 설치할 수 있습니다:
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
> **주의:** 이 명령어를 실행하기 **전**에 현재 디렉토리에 반드시 `config.yml` 파일이 존재해야 합니다. 로컬에 파일이 없을 경우 Docker가 이를 폴더(디렉토리)로 인식하고 생성하여 마운트하므로 실행 에러가 발생합니다.

---

## 시작하기

### 1. 설정 파일 (`config.yml`) 구성

`amqcli`는 환경(예: `dev`, `prod`) 단위로 브로커를 관리하기 위해 `config.yml` 설정 파일을 사용합니다. 실행 파일과 동일한 경로에 파일을 생성하거나, 전역으로 사용할 수 있도록 사용자 홈 디렉토리에 `~/.amqcli.yml`을 생성할 수 있습니다. (추가로 `/etc/amqcli/config.yml` 등 시스템 표준 경로도 자동 탐색합니다.)

```yaml
# config.yml 예시
global:
  refresh_interval: 1s
  encoding: "utf-8"
  view_stats: false

environments:
  dev:
    broker_type: "auto" # "auto", "classic", 또는 "artemis" (기본값: auto)
    protocol: "stomp"   # 또는 "amqp"
    host: "${MQ_HOST:-127.0.0.1}"
    username: "${MQ_USER}"
    password: "${MQ_PASS}"
    readonly: false
    ports:
      stomp: "61613"    # 선택 사항 (기본값: 61613)
      amqp: "5672"      # 선택 사항 (기본값: 5672)
      web: "8161"       # 선택 사항 (기본값: 8161)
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
# 기본 환경설정('dev')으로 실행할 경우
./amqcli

# config.yml 내에 정의된 특정 환경('prod')으로 실행할 경우
./amqcli --env prod

# 읽기 전용 설정을 명시적으로 무시하고 쓰기 권한 활성화 (예: 운영 긴급 조치)
./amqcli --env prod --readonly=false

# 특정 경로의 설정 파일을 명시하여 실행할 경우
./amqcli --config /path/to/custom_config.yml

# 버전 확인
./amqcli --version
```

### 3. 주요 단축키

- `↑`/`↓`, `j`/`k`, `PgUp`/`PgDn`, `Home`/`End` : 리스트 상하 이동 및 페이징 (Vim 스타일 키바인딩 지원)
- `Enter` : 항목 선택 / 큐 내부 메시지 조회 / 메시지 상세 보기
- `Space` : 메시지 리스트에서 다중 선택 (Multi-select)
- `C` : 새 큐 생성 (Create)
- `S` : 메시지 전송 (Send)
- `P` : 큐 비우기 (Purge) / 메시지 리스트에서 기간 단위 삭제 팝업 열기
- `D` : 큐 삭제 / 다중 선택된 메시지 일괄 삭제
- `M` : 메시지 이동 (상세 화면에서 타 큐로 이동)
- `R` : 메시지 재시도 (상세 화면에서 DLQ 재처리 등에 사용)
- `I` : 큐 통계 및 상세 정보 확인 (Info)
- `N` : 활성 연결(Connection) 목록 조회
- `U` : 시스템 Usage 통계(Memory/Disk/CPU 등) 토글 표시
- `O` : 진단 스냅샷 덤프 추출 (전체 화면 또는 큐 상세 화면 맞춤형)
- `F3` / `Ctrl+F` : 메시지 검색 (Search)
- `1`~`4` : Artemis 상단 탭 전환 (`[1] Artemis`, `[2] Artemis JMX`, `[3] JMX`, `[4] Runtime`)
- `t` / `[` / `]` : `[2] Artemis JMX`에서 대상 타입(`Queue` ↔ `Address` ↔ `Acceptor`) 및 대상 항목 순환
- `/` / `e` : JMX 속성 인라인 필터링(`/`), `[3] JMX`에서 쓰기 가능 브로커 속성 편집(`e`)
- `Esc` : 뒤로 가기 / 활성 인라인 필터 해제
- `q` / `Ctrl+C` : 애플리케이션 종료

---

## 고급 설정

### Client ID 포맷팅 및 연동 (Advanced)

AMQP나 STOMP 클라이언트를 직접 개발할 때, `amqcli`의 연결(Connection, `N`) 및 컨슈머 목록 화면에서 클라이언트의 **Uptime(실행 시간)**과 **PID(프로세스 ID)**가 예쁘게 노출되도록 연동할 수 있습니다.

`amqcli`는 클라이언트가 브로커에 접속할 때 제출하는 `client-id` (STOMP) 혹은 `ContainerID` (AMQP) 문자열 내부에서 다음 데이터를 자동 추출합니다:
- **PID**: 4~8자리의 연속된 숫자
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
위와 같은 형식으로 클라이언트 ID를 지정해주면 `amqcli` 환경에서 여러분이 만든 클라이언트 프로세스들의 상태를 훨씬 직관적으로 모니터링할 수 있습니다!
