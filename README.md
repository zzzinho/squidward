# squidward

LLM API를 쓸 수 없는 환경의 프로그램이, 외부에 노출하지 않은 내 머신의 LLM을 쓰게 하는 셀프 호스팅 서비스.

- **스트리밍 중계**: 요청 하나로 연결을 열고, LLM이 답을 만드는 대로 수신
- **비동기 처리**: 등록만 해 두고 나중에 결과 조회. LLM 머신이 자는 동안에도 등록 가능

> **상태: PoC 단계.** 스트리밍 중계, 비동기 처리, API 키 발급, 관리자 웹 UI, 워커 관리 CLI까지 동작. 아래 설명은 첫 버전의 목표이며 일부는 미구현([아직 없는 것](#아직-없는-것)).

## 목적

LLM을 쓸 수 있는 머신과 LLM이 필요한 프로그램의 환경이 서로 다른 경우를 위한 도구. 머신에 포트를 여는 방법은 간단하지만 개인 머신의 외부 노출이 문제.

squidward의 해법은 둘 사이의 작업 큐.

- 프로그램: 서버에 프롬프트를 등록하고, 스트림으로 받거나 나중에 조회
- LLM 머신: 서버에 접속해 작업을 가져와 실행
- LLM 머신으로 들어오는 연결 없음
- 머신이 자는 동안 작업은 큐에서 대기
- 제공하는 것은 LLM뿐. 작업에 필요한 문서나 이전 대화는 호출 프로그램이 요청에 포함하고, LLM 머신의 파일과 도구는 쓰지 않음

squidward가 필요 없는 경우:

- LLM API 키가 있고 프로그램에서 API 접속이 가능하며, 크레딧 소진 뒤의 대체 처리가 필요 없는 경우: API 직접 호출 권장
- 프로그램과 LLM 머신을 같은 VPN에 둘 수 있는 경우: 더 단순하고 빠른 직접 연결 권장

## 구조

```mermaid
flowchart LR
    caller["호출 프로그램"]
    admin["관리자 브라우저"]

    subgraph server_host["서버: 호출 환경에서 접속 가능한 곳"]
        api["작업 API"]
        ui["관리자 웹 UI<br/>별도 포트"]
        db[("SQLite 또는 PostgreSQL<br/>작업 큐와 결과")]
        api --> db
        consumer["API 처리<br/>API 키가 있을 때"]
        ui --> db
        consumer --> db
    end

    claude_api["Claude API"]

    subgraph llm_host["LLM 머신: 포트를 열지 않음"]
        worker["워커"]
        subgraph box["컨테이너: 작업마다 새로 생성"]
            claude["claude -p"]
        end
        relay["중계 컨테이너<br/>Claude API 만 통과"]
        worker -- "요청 내용만 전달" --> claude
        claude -- "외부와 끊긴 네트워크" --> relay
    end
    relay -- "크레딧 소진 뒤" --> claude_api

    caller -- "작업 등록, 스트림 수신, 결과 조회" --> api
    worker -- "작업 가져오기, 답 조각과 결과 전송" --> api
    admin -- "상태 확인, 작업 정리" --> ui
    consumer -- "크레딧이 있는 동안" --> claude_api
```

화살표는 연결을 거는 방향. LLM 머신 밖에서 안으로 들어가는 화살표 없음.

| 구성 요소 | 역할 |
|---|---|
| 서버 | 작업 저장, 워커에 작업 배정, 스트림 중계, 결과 반환. 큐는 DB 테이블. 기본은 SQLite 파일, 선택은 PostgreSQL |
| API 처리 | 서버 안에서 실행. API 키가 있으면 작업을 Claude API로 먼저 처리하고, 크레딧이 떨어지면 워커에 양보([4](#4-api-크레딧-우선-사용-선택)) |
| 워커 | LLM 머신에서 실행. 서버에서 가져온 작업을 처리. 스트리밍과 비동기 작업을 하나씩 동시에 실행 |
| 컨테이너 | `claude -p`를 실행하는 곳. 작업마다 새로 만들고 끝나면 삭제. LLM 머신의 폴더, 환경 변수, 계정 정보는 전달하지 않고 도구도 비활성화 |
| 중계 | 작업 컨테이너가 밖으로 나가는 유일한 길. Claude API만 통과. 워커가 켜져 있는 동안 하나 |
| 관리자 웹 UI | 워커 상태, 대기 중인 작업, 실패 이유 표시. 작업 취소와 다시 실행 |

서버, 워커, 웹 UI 모두 바이너리 하나에 포함.

## 실행

필요한 것:

- macOS 또는 Linux. Windows에서는 빌드되지 않음
- Go 1.27
- LLM 머신에 Docker Engine 28.0 이상. 확인한 환경은 macOS의 Docker Desktop
- Claude 구독과 `claude setup-token`으로 발급한 토큰. 발급에는 Claude Code 필요
- API 크레딧만 쓰는 구성이면 Docker, 토큰, 워커 불필요([4](#4-api-크레딧-우선-사용-선택))

저장소를 받아 빌드. 서버와 LLM 머신이 다르면 양쪽에서 실행.

```sh
git clone https://github.com/zzzinho/squidward.git
cd squidward
go build ./cmd/squidward
```

설정하기 전에 동작부터 확인하려면 `scripts/api.sh` 실행. 가짜 Claude API로 API 처리, 크레딧 소진 뒤의 워커 배정, 복귀를 시험하며, 워커 역할은 스크립트가 대신함. Claude 토큰, API 키, Docker 불필요. 과금 없음. `curl`, `jq`, `openssl` 필요. 줄마다 `ok`로 시작하면 정상.

```sh
scripts/api.sh
```

### 1. 서버

호출 프로그램과 LLM 머신이 모두 접속할 수 있는 곳에서 실행. 어떤 프로그램이 쓸지는 미리 정하지 않아도 되며, 프로그램이 쓸 API 키는 서버를 띄운 뒤 언제든 발급(3).

먼저 워커 토큰과 관리자 토큰을 만들어 본인만 읽을 수 있는 파일에 저장. 처음 한 번만 실행. 다시 실행하면 새 값으로 덮어씀.

```sh
(umask 077; cat > ~/squidward-server.env <<EOF
export SQUIDWARD_WORKER_TOKEN=$(openssl rand -hex 32)
export SQUIDWARD_ADMIN_TOKEN=$(openssl rand -hex 32)
EOF
)
```

파일의 값을 읽어 서버 실행. 서버를 다시 시작할 때도 이 명령을 그대로 사용.

```sh
. ~/squidward-server.env
./squidward server
```

- 값 확인은 `cat ~/squidward-server.env`. 워커 토큰은 LLM 머신의 `worker setup`(2)에, 관리자 토큰은 관리자 화면의 로그인(3)에 입력
- 재시작할 때 같은 값 필요. 워커 토큰이 바뀌면 워커의 접속이 거절되고, 관리자 토큰이 바뀌면 관리자 화면에 다시 로그인해야 함
- 두 토큰은 서로 다른 값

기본 주소는 `http://127.0.0.1:8080`. 다른 머신에서 접속하려면 앞단에 TLS 리버스 프록시 필요.

#### DB 고르기

| 설정 | 저장 위치 |
|---|---|
| 없음(기본) | `--db`의 SQLite 파일(기본값 `squidward.db`). DB 설치 불필요 |
| 환경 변수 `SQUIDWARD_DATABASE_URL` | PostgreSQL. `--db`는 무시. 로컬 디스크에 남는 상태 없음 |

```sh
export SQUIDWARD_DATABASE_URL='postgres://<계정>:<비밀번호>@<호스트>:5432/<DB>?sslmode=verify-full'
./squidward server
```

- 값은 `postgres://` 또는 `postgresql://`로 시작하는 URL. 비밀번호가 프로세스 목록에 드러나므로 실행 인자로는 받지 않음
- 첫 실행에 현재 스키마(`search_path`)에 표를 생성. 그 스키마의 다른 표는 바꾸지 않으며, 이름이 겹치면 아무것도 만들지 않고 종료
- 다른 DB와 섞지 않으려면 전용 DB나 스키마 사용. 스키마는 미리 만들고 URL에 `search_path=<스키마>` 추가
- 프로세스마다 연결 2개까지 사용
- 확인한 버전은 PostgreSQL 16
- **SQLite 파일의 내용을 PostgreSQL로 옮기는 기능은 없음.** 바꾸면 작업, 결과, API 키를 새로 시작

컨테이너로 실행하는 방법. DB는 `/data`에 저장되므로 볼륨 필요.

```sh
docker build -t squidward-server .
docker run -d --name squidward-server --restart unless-stopped \
  -p 127.0.0.1:8080:8080 -p 127.0.0.1:8081:8081 -v squidward-data:/data \
  -e SQUIDWARD_WORKER_TOKEN -e SQUIDWARD_ADMIN_TOKEN squidward-server
```

- 이미지의 서버는 컨테이너 안의 모든 주소로 수신. 공개 범위는 `-p`로 결정하며, 관리자 UI의 8081은 인터넷에 열지 않기
- 실행 인자를 바꾸면 기본 인자 전체를 대체. `server --addr=:8080 --admin-addr=:8081 --db=/data/squidward.db` 뒤에 추가
- 실행 사용자는 UID 65532. 폴더를 직접 연결하면 이 사용자의 쓰기 권한 필요
- 작업 API 서버는 하나만 실행. 스트리밍 조각과 API 전환 상태가 서버의 메모리에 있음
- SQLite 파일을 쓰면 업데이트할 때도 옛 컨테이너를 먼저 정지
- PostgreSQL을 쓰면 `-e SQUIDWARD_DATABASE_URL` 추가. 볼륨은 불필요
- 워커는 이미지가 아니라 LLM 머신에서 바이너리로 실행(2)

### 2. 워커

LLM 머신에서 실행. 먼저 Claude 토큰 발급. 브라우저에서 승인하면 터미널에 1년짜리 토큰이 표시됨.

```sh
claude setup-token
```

이 토큰은 API 키가 아니라 Claude 구독의 인증 수단. 작업은 [구독 한도에서 차감](https://support.claude.com/en/articles/15036540-use-the-claude-agent-sdk-with-your-claude-plan)되며 API 요금은 없음. 워커에서 추가 요금이 생기는 경우는 둘.

- 계정에서 [사용량 크레딧](https://support.claude.com/en/articles/12429409-manage-usage-credits-for-paid-claude-plans)을 켜 둔 상태로 구독 한도를 넘긴 경우
- 토큰 파일에 `ANTHROPIC_API_KEY`를 직접 적은 경우. LLM 머신의 환경 변수에 있는 API 키는 전달되지 않음

구독 한도에서 요금 없이 멈추게 하려면 claude.ai의 Settings > Usage에서 사용량 크레딧 끄기. 워커의 보조 장치(API 키를 쓰면 미적용):

- `claude`의 출력에서 추가 요금이 생겼거나 생길 수 있는 상태를 확인하면 그 작업의 결과를 보고한 뒤 정지. 이유와 해결 방법은 `worker status`와 관리자 화면에 표시. 다음 로그인의 자동 시작으로는 켜지지 않고 `worker start`로만 다시 시작. 확인은 요청이 처리된 뒤라 최소 한 건은 청구 가능
- 묻지 않고 크레딧에 청구될 수 있는 모델은 거절: Fable, `[1m]` 접미사, `default` 별칭

`setup`은 서버 주소, 워커 토큰(서버의 `SQUIDWARD_WORKER_TOKEN` 값), 워커 이름, Claude 토큰을 묻고, 접속을 확인한 뒤 저장. 첫 `start`는 `claude`를 실행할 이미지를 빌드하므로 1분 안팎 소요.

```sh
./squidward worker setup
./squidward worker start    # macOS. 그 밖의 운영체제는 ./squidward worker run
./squidward worker status
```

| 명령 | 동작 |
|---|---|
| `worker setup` | 서버 주소, 워커 토큰, 이름, Claude 토큰 저장. 다시 실행하면 빈 입력은 기존 값 유지 |
| `worker start` | Docker, Claude 토큰, 이미지, 서버, 워커 토큰을 점검하고 백그라운드 실행. 다음 로그인부터 자동 시작 |
| `worker stop` | 하던 작업을 서버에 반납하고 정지. 자동 시작 해제. 컨테이너, 중계, 네트워크 삭제 |
| `worker status` | 지금 일할 수 있는지와 이유, 해결 명령. 정상이면 exit 0, 아니면 1 |
| `worker logs` | 최근 로그. `-f`로 이어 보기 |
| `worker run` | 터미널에서 직접 실행. 설정은 `worker run -h` |

- `start`, `stop`은 macOS(`launchd`)만 지원
- `squidward`를 업그레이드하거나 설정을 바꾼 뒤에는 `worker start`를 다시 실행
- 설정과 로그의 위치는 macOS의 `~/Library/Application Support/squidward`, Linux의 `~/.config/squidward`. 토큰이 든 파일의 권한은 0600
- Claude 토큰은 같은 위치의 `claude.env`에 저장. 구독 대신 Anthropic API 키를 쓰려면 이 파일에 `ANTHROPIC_API_KEY=...` 지정
- Docker가 꺼져 있으면 워커는 멈추지 않고 대기. 켜지면 자동으로 이어서 처리
- 작업 컨테이너가 접속할 수 있는 곳은 `api.anthropic.com:443`뿐. LLM 게이트웨이를 쓰려면 `claude.env`에 `ANTHROPIC_BASE_URL` 지정. 그 host:port만 통과
- 프록시가 필요한 망에서는 Docker 설정(`~/.docker/config.json`)의 `proxies` 사용. `http://` 프록시만 지원. 바꾼 뒤 `worker stop`, `worker start`
- 중계의 거절 기록은 `docker logs squidward-relay-<설치 ID>`. 설치 ID는 `docker ps`의 컨테이너 이름에서 확인
- Docker가 꺼진 상태의 `worker stop` 뒤에는 컨테이너와 네트워크가 남을 수 있음. Docker를 켜고 `worker stop` 다시 실행
- 환경 변수 `SQUIDWARD_SERVER`, `SQUIDWARD_WORKER_TOKEN`, `SQUIDWARD_WORKER_NAME`은 `setup`과 `run`에서 저장된 값보다 우선. 백그라운드 워커에는 미전달
- `squidward` 실행 파일을 옮기면 `worker start` 재실행 필요
- 시험용으로 `SQUIDWARD_HOME`을 지정하면 설정, 상태, 로그, 서비스 등록이 실제 설치와 분리

### 3. 작업 보내기

먼저 API 키 발급. [관리자 UI](#관리자-웹-ui)(`http://127.0.0.1:8081`)에 `SQUIDWARD_ADMIN_TOKEN` 값으로 로그인한 뒤, **API 키** 메뉴에서 프로그램 이름을 적고 발급. 키는 발급 화면에서 한 번만 표시되므로 키 옆의 복사 버튼으로 바로 보관. 서버 재시작 없이 바로 사용 가능.

요청과 응답의 형식은 작업 API의 `/openapi.json`에서 OpenAPI 3.1 문서로 제공. API 키 없이 받을 수 있으며, 클라이언트 코드 생성기나 API 도구에 그대로 입력. 문서의 서버 주소는 상대 주소(`/`)라 도구에 따라 서버 주소의 별도 지정 필요.

```sh
curl -s http://127.0.0.1:8080/openapi.json
```

브라우저로 보려면 작업 API의 `/docs`(`http://127.0.0.1:8080/docs`). 같은 명세를 Swagger UI로 표시하며, 화면에서 바로 호출 가능.

1. **Authorize**를 눌러 API 키 입력. `Bearer `는 붙이지 않음
2. 호출할 API를 펼치고 값을 확인한 뒤 **Execute**

- **화면에서 보낸 요청은 실제 작업이 되어 사용량을 씀.** `POST /v1/jobs`는 시험용이 아님
- 스트리밍 응답은 조각마다 보이지 않고 작업이 끝난 뒤 한꺼번에 표시. 실시간 수신은 아래의 `curl -N`으로 확인
- 키는 브라우저에 저장하지 않아 새로 고치면 다시 입력
- 화면에 표시되는 `curl` 명령에는 키가 그대로 들어가므로 화면 공유와 사진에 주의
- 화면의 파일은 바이너리에 포함되어 있어 외부 접속 없이 열림

요청 본문은 UTF-8이어야 하며, `system`, `prompt`, `Idempotency-Key`에 NUL 문자가 있으면 400. 워커나 API가 낸 결과와 실패 이유의 NUL 문자는 U+FFFD로 바뀜.

#### 스트리밍

`"stream": true`로 등록하면 같은 연결에서 답을 만드는 대로 수신. 형식은 SSE(`text/event-stream`).

```sh
curl -sN http://127.0.0.1:8080/v1/jobs \
  -H "Authorization: Bearer <API 키>" \
  -d '{"model":"haiku","prompt":"Say hello.","stream":true}'
```

```
event: job
data: {"id":"..."}

event: delta
data: {"text":"Hello"}

event: delta
data: {"text":"! How can I help you today?"}

event: done
data: {"status":"succeeded","result":"Hello! How can I help you today?","source":"local"}
```

- `delta`를 이어 붙이면 `done`의 `result`와 같음
- `reset`이 오면 앞에서 받은 조각을 버리기. 실패해 다시 실행한다는 뜻
- `done` 없이 연결이 끊겨도 작업은 계속 진행. `GET /v1/jobs/<id>/stream`으로 처음부터 다시 받거나, 아래처럼 결과만 조회
- 워커는 스트리밍 요청을 한 번에 하나씩 처리. 비동기 작업이 도는 중에도 바로 시작
- `json_schema`를 쓰면 조각 없이 결과를 끝에 한 번에 전달
- 앞단 프록시의 응답 버퍼링을 꺼야 실시간으로 도착. nginx는 서버가 보내는 헤더로 자동 해제

#### 비동기

등록하면 바로 ID를 받고, 결과는 나중에 조회. `wait`는 결과를 기다릴 최대 시간(초)이며 상한은 30.

```sh
curl -s http://127.0.0.1:8080/v1/jobs \
  -H "Authorization: Bearer <API 키>" \
  -d '{"model":"haiku","prompt":"Say hello."}'

curl -s "http://127.0.0.1:8080/v1/jobs/<id>?wait=30" \
  -H "Authorization: Bearer <API 키>"
```

#### API 키 관리

프로그램마다 다른 이름으로 키를 발급하면, 다른 프로그램의 작업은 ID를 알아도 조회되지 않고(없는 작업과 같은 404) `Idempotency-Key`도 섞이지 않음.

- 이름: 영문이나 숫자로 시작하는 32자 이하의 영문, 숫자, `.`, `_`, `-`. 로그와 관리자 화면에 그대로 표시
- **분실**: 서버는 키의 해시만 저장하므로 다시 확인 불가. 새로 발급
- **교체**: 같은 이름으로 새 키를 발급해 프로그램에 적용한 뒤 옛 키 폐기. 작업은 키가 아닌 이름에 속하므로 대기 작업과 결과는 유지
- **폐기**: 바로 401이 되며 되돌리기 불가. 남은 대기 작업은 취소되지 않고 만료 전까지 계속 처리. 필요 없으면 관리자 UI에서 취소
- 같은 이름으로 다시 발급하면 그 이름의 옛 작업에 접근 가능. 다른 프로그램에 옛 이름을 재사용하지 않기
- 발급과 폐기는 관리자 UI에서만 가능. UI를 끈 서버에서도 이미 발급한 키는 계속 동작
- 옛 환경 변수 `SQUIDWARD_CALLER_TOKEN`은 지원하지 않음
- **이름은 프로그램의 구분이며 사람의 구분이 아님.** 다른 사람에게 키를 나눠 주고 구독 로그인으로 그 요청을 처리하면 [약관](#약관) 위반

대기 작업이 있는 호출자는 번갈아 배정. 한 프로그램이 작업을 많이 넣어도 다른 프로그램의 작업이 그 뒤에서 기다리지 않음. 같은 호출자 안에서는 등록 순서. 우선순위와 호출자별 한도는 없음.

### 4. API 크레딧 우선 사용 (선택)

Max, Ultra, Team 구독에 포함된 [월간 API 크레딧](https://platform.claude.com/docs/en/about-claude/api-credits-for-subscribers)을 서버가 먼저 쓰고, 떨어지면 워커(구독 한도)로 넘기는 설정. 호출 프로그램은 바뀌는 것이 없음.

1. claude.ai의 **Settings > Billing**(Team은 **Organization settings > Billing**)의 **API credits**에서 크레딧을 받을 Console 조직 연결
2. 그 조직에서 API 키 발급
3. 서버에 키를 지정하고 실행

```sh
export SQUIDWARD_ANTHROPIC_API_KEY=<API 키>
./squidward server
```

**추가 요금이 없는 조건**: 그 조직에서 크레딧을 구매하지 않고 자동 충전(auto-reload)을 켜지 않아야 함. 구매한 크레딧이 있으면 포함 크레딧 다음에 [구매분이 쓰임](https://platform.claude.com/docs/en/about-claude/api-credits-for-subscribers). 청구서 결제 조직은 초과분이 청구됨. squidward는 잔액을 알 수 없어 검사하지 못함. 크레딧은 이월되지 않음.

전환 규칙:

- 평소에는 API로 처리. 이때 워커는 작업을 받지 않고 대기
- 크레딧 소진, `billing_error`, 지출 상한 응답을 받으면 그 작업을 시도 차감 없이 반납하고 워커로 전환
- 10분마다(`--api-recheck`) 작업 하나로 API를 시험. 성공하면 복귀
- 속도 제한, 과부하, 연결 오류는 전환하지 않고 재시도. 인증 실패와 잘못된 요청은 작업 실패
- 서버를 다시 시작하면 API 처리부터

조회 응답과 `done`의 `source`가 처리한 곳(`api` 또는 `local`). 현재 상태는 관리자 UI의 개요에 표시.

- 키는 `SQUIDWARD_ANTHROPIC_API_KEY`만 읽음. `ANTHROPIC_API_KEY` 등 다른 환경 변수는 무시
- 워커 없이 API만 쓰려면 `SQUIDWARD_WORKER_TOKEN` 생략. 이때 크레딧이 떨어지면 작업은 큐에서 대기하다 만료
- 동시 처리는 스트리밍과 비동기 각각 8개(`--api-concurrency`)
- 모델 `haiku`, `sonnet`, `opus`, `fable`은 `claude-haiku-5-5`, `claude-sonnet-5-6`, `claude-opus-5-6`, `claude-fable-5-2`. 그 밖의 이름은 API에 그대로 전달
- `fable`은 크레딧이 있을 때만 성공. 크레딧이 떨어진 동안에는 구독 워커가 [추가 요금 방지](#2-워커)를 위해 거절하므로 바로 실패. 계속 처리돼야 하는 작업에는 `opus` 등 다른 모델 사용
- `max_tokens`는 모델의 최대 출력(위 네 모델 128K, 그 밖 64K). 잘리거나 거절된 답은 작업 실패
- `json_schema`는 [structured outputs](https://platform.claude.com/docs/en/build-with-claude/structured-outputs/schema-rules)로 전달. `additionalProperties`가 없는 객체에는 `false`를 추가. 지원하지 않는 schema는 작업 실패. 두 경로 모두 `structured_output`이 결과 값이고 조각 없이 끝에 전달. `result`는 API에서는 `structured_output`과 같은 JSON 문자열, 워커에서는 `claude`가 낸 글
- 워커의 `claude -p`와 effort, thinking 등의 기본값이 달라 같은 요청의 답이 다를 수 있음

### 전체 시나리오 확인

실제 Claude 토큰을 쓰므로 구독 한도 사용. 토큰 파일은 `CLAUDE_CODE_OAUTH_TOKEN=...` 한 줄. 추가로 `curl`, `jq`, `sqlite3`, `lsof`, `openssl`, `shasum` 필요. macOS에서는 `launchd`에 임시 서비스를 등록했다가 해제.

```sh
SQUIDWARD_POC_CLAUDE_ENV=<토큰 파일> scripts/poc.sh
```

Claude 토큰 없이 격리만 확인하는 시험. 가짜 API를 사용하며 Docker 필요.

```sh
SQUIDWARD_DOCKER_TEST=1 go test ./internal/claude
```

`go test ./...`의 DB는 SQLite. `SQUIDWARD_TEST_DATABASE_URL`에 PostgreSQL URL을 지정하면 같은 시험이 PostgreSQL에서 실행됨. 시험마다 `sqw_test_`로 시작하는 스키마를 만들고 끝나면 삭제하므로, 스키마를 만들 수 있는 계정 필요.

```sh
SQUIDWARD_TEST_DATABASE_URL='postgres://<계정>:<비밀번호>@127.0.0.1:5432/<DB>?sslmode=disable' go test ./...
```

### 관리자 웹 UI

서버가 API와 다른 포트에서 제공. 기본 주소는 `http://127.0.0.1:8081`, 로그인에는 `SQUIDWARD_ADMIN_TOKEN` 사용.

- 개요: 지금 작업이 처리되는지, 호출자별 대기 수, 워커별 상태와 멈춘 이유, 토큰의 예상 만료일, 상태별 작업 수, 최근 실패
- 작업: 상태와 호출자로 거르는 목록, 요청과 결과, 시도 이력, 토큰 수
  - 목록: 작업마다 입력과 출력의 앞부분(각 두 줄까지), 입력과 출력의 토큰 합계
  - 검색: 시스템 지시, 입력, 출력에서 글자 그대로의 부분 문자열 검색. 영문 대소문자 무시. 줄바꿈을 건너뛴 문구는 찾지 못함. 검색 결과 화면은 자동 갱신 안 함
- API 키: 프로그램별 키의 발급과 폐기, 마지막 사용 시각
- 조작: 대기 작업 취소, 실패 작업 다시 실행

설정:

- `server --admin-addr <주소>`: 관리자 UI의 주소. 빈 문자열(`--admin-addr=""`)이면 비활성
- `server --addr ""`: 작업 API 없이 관리자 화면만 실행(아래)
- 관리자 토큰은 워커 토큰과 다른 값. UI를 켠 상태에서 관리자 토큰이 없으면 서버 실행 불가
- 화면에 보이는 워커 이름은 `worker setup`에서 지정. 기본값은 hostname
- 세션은 12시간 뒤 종료. DB에 저장하므로 서버를 다시 시작해도 유지되며, 관리자 토큰을 바꾸면 모두 무효
- 개요의 Claude API 상태는 작업 API 서버가 DB에 마지막으로 기록한 값

관리자 화면은 작업 API와 다른 프로세스로 실행 가능. 두 프로세스는 같은 DB를 사용.

```sh
# 작업 API
SQUIDWARD_WORKER_TOKEN=... ./squidward server --admin-addr ""
# 관리자 화면. 워커 토큰과 API 키 불필요
SQUIDWARD_ADMIN_TOKEN=... ./squidward server --addr ""
```

- 같은 DB는 같은 `SQUIDWARD_DATABASE_URL`, SQLite라면 같은 머신의 같은 `--db` 파일. 네트워크 파일 시스템의 SQLite 파일 공유는 금지
- `--ttl`, `--max-attempts`는 두 프로세스에 같은 값 지정. 관리자 화면의 조회와 다시 실행에도 만료와 시도 횟수가 적용됨
- 관리자 화면만 실행하는 프로세스는 API 처리를 하지 않고, 작업 API 서버가 기록한 API 상태를 바꾸지 않음
- 워커 토큰을 주면 관리자 토큰과 다른지 확인. 주지 않으면 이 확인은 생략
- `--addr`과 `--admin-addr`이 모두 비면 실행 불가

서버의 임대 시간(`--lease`)은 워커의 하트비트 간격(`--heartbeat`)보다 길어야 함. 나머지 설정은 `server -h`, `worker run -h`로 확인.

서버를 업그레이드하면 SQLite 파일의 스키마를 자동으로 이전. PostgreSQL은 지금 버전의 스키마만 지원. 이전한 파일은 옛 버전의 서버로 열 수 없음. 대상은 버전 3(API 키를 도입한 버전)부터이며, 더 옛 파일이거나 새 버전이 만든 파일이면 이유를 출력하고 종료. 업그레이드 전 DB 파일 백업 권장. 세션 처리(`squidward mcp`)를 쓰던 버전에서 올리면 끝나지 않은 세션 작업은 실패로 끝나며, 서버를 올리기 전에 Claude Code의 `squidward` MCP 등록과 서브에이전트 파일 삭제 필요. 남아 있으면 옛 세션이 워커의 작업을 가져갈 수 있음.

### 아직 없는 것

- 완료 7일 뒤 프롬프트와 결과 삭제. PoC에서는 계속 보관
- 작업 중 잠자기 방지(`caffeinate`)
- 서버와 워커의 버전 확인
- 토큰 생성 명령
- `claude -p` 이외의 실행부

## 주의사항

### 약관

- **구독 로그인으로 띄운 서버를 다른 사람에게 여는 것은 금지.** Claude 구독 자격증명으로 다른 사용자의 요청을 대신 처리하는 것은 [약관](https://code.claude.com/docs/en/legal-and-compliance) 위반. 운영자 한 명이 자기 프로그램에 쓰는 것이 squidward의 전제.
- **개인 자동화의 허용 여부는 보장 불가.** 구독 한도의 전제는 일반적인 개인 사용. 약관 확인과 판단은 운영자의 몫.
- **Claude 토큰은 LLM 머신에만 저장.** 서버나 프로젝트 개발자에게 전송하지 않음. 발급은 운영자가 직접 할 일.

### 보안과 개인정보

- **서버 앞단에 TLS 필수.** 서버는 평문 HTTP로 수신. 리버스 프록시 없이 외부에 열면 토큰과 프롬프트가 그대로 노출.
- **관리자 웹 UI 포트의 인터넷 공개 금지.** 보관 중인 모든 프롬프트와 결과가 보이는 화면. 원격 접속은 SSH 포트 포워딩이나 VPN 사용.
- **API 처리를 켜면 프롬프트가 서버에서 Anthropic API로 전송.** Anthropic 키는 서버에만 두고 로그와 화면에 남기지 않음.
- **프롬프트와 결과는 DB(SQLite 파일 또는 PostgreSQL)에 평문 저장.** 자동 삭제가 아직 없어 완료 후에도 계속 보관([아직 없는 것](#아직-없는-것)).
- **`claude`는 LLM 머신의 파일과 계정 정보에 접근 불가.** 작업마다 새 컨테이너에서 실행하고 폴더를 연결하지 않음. 그 머신의 다른 서비스와 인터넷에도 접속 불가, 나가는 곳은 Claude API뿐. 컨테이너에 있는 비밀은 Claude 토큰뿐이며, 도구와 파일 읽기를 꺼서 보호.
- **요청에 담은 내용은 모두 LLM에 전달.** 맥락으로 넣을 문서의 선별은 호출 프로그램의 몫.
- **회사 망에서는 조직 정책 확인이 먼저.** 프롬프트가 호출 환경 밖으로 나가는 구조.
- **취약점은 공개 이슈가 아니라 비공개로 신고.** 방법은 [SECURITY.md](SECURITY.md).

### 동작

- **응답 시간 보장 없음.** 로컬 처리 중에는 스트리밍도 LLM 머신이 깨어 있을 때만 시작. 기본 24시간 안에 실행되지 못한 작업은 만료.
- **같은 프롬프트의 중복 실행 가능.** 실행 중에 머신이 멈추면 재시도.
- **평소에 쓰는 Claude 한도를 공유.** 작업이 몰리면 직접 쓰는 Claude Code도 한도에 걸릴 가능성.
- **OpenAI·Anthropic API와 호환되지 않음.** `temperature`, `max_tokens`, 도구 사용 미지원. 스트리밍의 이벤트 형식도 다름.
- **Claude Code의 버전은 고정.** 이미지에 확인한 버전을 설치. LLM 머신의 Claude Code를 업데이트해도 워커에는 영향 없음.

## 문서

- [DESIGN.md](DESIGN.md): 설계 결정과 이유, 버린 대안, 위험

## 이름

주문을 받아 주방에 넘기는 계산원에서 따온 이름. 스폰지밥의 저작권자와 관련 없는 독립 프로젝트.

## 라이선스

[MIT](LICENSE)
