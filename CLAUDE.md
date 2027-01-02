# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## 프로젝트

LLM API를 쓸 수 없는 환경의 프로그램이, 외부에 노출하지 않은 머신의 LLM을 쓰게 하는 셀프 호스팅 서비스. 제공하는 기능은 스트리밍 중계와 비동기 처리 둘. Go 바이너리 하나(`squidward server`, `squidward worker`).

사용법은 README.md, 설계 결정과 이유는 DESIGN.md. 동작을 바꾸면 두 문서의 해당 절도 함께 수정.

## 명령

```sh
go build ./cmd/squidward
gofmt -l . && go vet ./...
go test -race ./...
GOOS=linux go build -o /dev/null ./cmd/squidward   # 개발은 macOS, 서버는 Linux 도 대상

SQUIDWARD_TEST_DATABASE_URL=<접속 URL> go test -race ./...    # 같은 테스트를 PostgreSQL 로. 테스트마다 임시 스키마 생성
go test ./internal/store -run TestMigrate                    # 테스트 하나
go test ./internal/store -run '^$' -bench Claim              # 큐 배정 벤치마크
SQUIDWARD_DOCKER_TEST=1 go test ./internal/claude            # 컨테이너 격리. Docker 28 이상 필요. 이 변수가 없으면 건너뜀
SQUIDWARD_DOCKER_TEST=1 go test ./internal/claude -run 'TestDockerEgress$'

scripts/api.sh                                               # API 처리 → 소진 → 워커 전환 → 복귀. 가짜 API, 약 15초
SQUIDWARD_POC_CLAUDE_ENV=<토큰 파일> scripts/poc.sh          # 실제 claude 로 전체 시나리오. 구독 한도 사용, 1분 남짓
```

- `scripts/poc.sh`는 macOS에서 `launchd`에 임시 서비스를 등록했다가 해제. 토큰 파일에 `ANTHROPIC_BASE_URL`을 함께 적으면 가짜 API로 실행 가능
- 워커를 직접 시험할 때는 `SQUIDWARD_HOME=<임시 폴더>`로 설정, 상태, 로그, 서비스 등록을 실제 설치와 분리

## 구조

```
호출 프로그램 ─▶ internal/server ─▶ internal/store (큐. SQLite 또는 PostgreSQL)
                      │                    ▲
                      ├─ API 소비자 ───────┤   internal/anthropic ─▶ Claude API
                      └─ 워커 API ◀─ HTTP ─┘   internal/worker ─▶ internal/claude ─▶ 컨테이너의 claude -p
```

- **실행부의 경계는 `llm.Runner`.** `internal/anthropic`(서버 안, API)과 `internal/claude`(워커, 컨테이너) 둘이 구현. 실행부 고유의 오류는 각자의 `classify`에서 `llm.Verdict`로 변환하고, 그 뒤의 코드는 Verdict만 사용
- **`internal/api`는 서버와 워커가 공유하는 타입.** 워커와 서버의 버전이 다를 수 있으므로 필드 변경은 양쪽 호환 확인
- **SQL은 `internal/store`에만 위치.** 상태 전이, 임대, 시도 차감, 호출자별 번갈아 배정도 이 패키지의 책임. DB에 접속하는 것은 서버뿐. SQL 문장은 두 DB가 한 벌을 공유하고 차이는 `dialect`에만 둠. `store`를 바꾸면 두 DB 모두에서 테스트
- **모든 트랜잭션은 하나씩 실행** (DESIGN.md 3.2). SQLite는 연결 하나, PostgreSQL은 `pg_advisory_xact_lock`. DB 접근은 `store.access`를 거치며, `tx`에 넘긴 함수는 인자로 받은 `ctx`만 사용(바깥의 `ctx`에는 기한이 없음)
- **`internal/workerctl`은 `squidward worker` 하위 명령**, `internal/service`는 `launchd` 등록. `start`와 `stop`은 macOS만 지원
- **`internal/admin`은 작업 API와 다른 포트.** `--addr ""`로 관리자 화면만 실행할 수 있어, 작업 API의 메모리에 있는 값은 DB를 거쳐 표시. 서버 렌더링 HTML이며 템플릿과 정적 파일은 바이너리에 포함

여러 파일에 걸친 규칙:

- **작업 문제와 환경 문제의 구분** (DESIGN.md 3.6). 같은 요청을 다시 보내도 실패하면 작업 실패, 일시 오류는 시도 차감 후 재시도, 로그인·한도·Docker·중계 문제는 시도 차감 없이 반납. 새 오류를 다룰 때는 어느 쪽인지부터 결정
- **API와 워커 사이의 전환** (DESIGN.md 3.13). `server/upstream.go`가 스위치, `server/consume.go`가 API 소비자. 크레딧 소진에만 워커로 전환하고, 재확인 간격마다 작업 하나로 시험해 복귀. 작업을 반납하기 전에 `done`을 먼저 불러야 반납한 작업이 API로 다시 가지 않음
- **스트리밍과 비동기는 별도 통로.** 워커의 lane, API의 동시 처리 상한, 큐의 순서가 모두 `stream` 값으로 분리되어 비동기 작업이 밀려도 스트리밍이 바로 시작
- **조각은 메모리에만 존재.** `server/relay.go`의 버퍼가 시도 단위로 보관하고 `server/stream.go`가 SSE로 전달. 재시도하면 `reset`, 최종 결과는 항상 DB의 값
- **격리** (DESIGN.md 3.7). 작업마다 새 컨테이너, 폴더 연결 없음, 외부와 끊긴 네트워크. 밖으로 나가는 길은 `claude/relay.js`를 실행하는 중계 컨테이너 하나이고 Claude API만 통과. `internal/claude`를 바꾸면 `SQUIDWARD_DOCKER_TEST=1` 테스트 필수
- **Claude Code 버전은 `internal/claude/Dockerfile`에 고정.** `claude`의 출력 형식과 옵션 동작을 이 버전에서 확인했으므로, 올릴 때는 Docker 테스트와 `scripts/poc.sh` 재실행

DB 스키마를 바꾸는 순서: `store.go`의 스키마 수정, `migrateVn` 추가, `schemaVersion` 증가. 이전한 파일의 스키마는 새로 만든 것과 같아야 하며 `TestMigrate`가 확인. PostgreSQL의 스키마(`postgres.go`)도 함께 수정하며, 이전 함수가 아직 없어 첫 변경 때 추가.

## 지켜야 할 제약

- **맥락은 호출 프로그램이 요청에 담음.** LLM 머신의 파일, 환경 변수, 도구, 계정 정보를 작업에 쓰거나 답에 섞는 기능은 추가하지 않음
- **추가 요금이 생기는 경로 금지.** 구독 한도와 포함 크레딧 안에서만 처리하고, 넘으면 중단. 서버는 `SQUIDWARD_ANTHROPIC_API_KEY`만 읽고 `ANTHROPIC_*`는 무시. 워커는 과금 신호를 보면 정지하고 `worker start`나 터미널에서 확인한 `worker run`으로만 다시 시작
- **`Reason`은 호출자와 관리자 화면에 표시되는 값.** 토큰, API 키, 이 머신의 경로와 주소를 넣지 않음. 로그에는 프롬프트와 결과도 남기지 않음
- **공개 저장소.** 문서, 코드, 테스트 데이터에 특정 개인이나 설치 환경의 정보를 넣지 않음

## 작성 방식

- 문서, 주석, CLI와 화면의 문구는 한국어. 문장은 체언 종결(명사, ~함, ~임)
- DESIGN.md의 사실에는 근거 표시: `[측정]`은 직접 실행해 확인, `[문서](링크)`는 공식 문서, `[가정]`은 미확인. 측정하지 않은 값에 `[측정]`을 붙이지 않음
- 테스트는 표 형식이고, 행 이름은 기대하는 동작을 적은 한국어 문장
