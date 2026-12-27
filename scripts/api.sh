#!/usr/bin/env bash
# API 우선 처리, 크레딧 소진 시 워커 배정, 복귀의 전체 흐름. 가짜 API 를 써서 실제 키와 과금 없음.
# 워커는 claim 과 finish 를 HTTP 로 부르는 이 스크립트가 대신함. 띄운 프로세스만 PID 로 종료.
set -u

ROOT=$(cd "$(dirname "$0")/.." && pwd)
for tool in go curl jq openssl; do
	command -v "$tool" >/dev/null || { echo "필요한 도구 없음: $tool" >&2; exit 2; }
done

T=$(mktemp -d)
PIDS=()
cleanup() {
	local pid
	for pid in ${PIDS[@]+"${PIDS[@]}"}; do
		kill "$pid" 2>/dev/null && wait "$pid" 2>/dev/null
	done
	rm -rf "$T"
}
trap cleanup EXIT

fail() {
	echo "FAIL $1" >&2
	cat "$T/server.log" >&2
	exit 1
}
pass() { echo "ok   $1"; }
expect() { [ "$2" = "$3" ] || fail "$1: '$2', 기대 '$3'"; }

# 로그에 형식이 나타날 때까지 대기한 뒤 뒷부분 출력.
await_line() { # 파일, 접두 패턴
	local i value
	for i in $(seq 100); do
		value=$(sed -n "s/.*$2//p" "$1" | head -1)
		[ -n "$value" ] && { echo "$value"; return; }
		sleep 0.1
	done
	return 1
}

(cd "$ROOT" && go build -o "$T/squidward" ./cmd/squidward && go build -o "$T/fakeapi" ./scripts/fakeapi) || exit 1

"$T/fakeapi" --exhausted "$T/exhausted" >"$T/api.log" 2>&1 &
PIDS+=($!)
API=$(await_line "$T/api.log" 'listening ') || fail "가짜 API 시작"

export SQUIDWARD_ANTHROPIC_API_KEY=sk-ant-fake-key
SQUIDWARD_WORKER_TOKEN=$(openssl rand -hex 24)
SQUIDWARD_ADMIN_TOKEN=$(openssl rand -hex 24)
export SQUIDWARD_WORKER_TOKEN SQUIDWARD_ADMIN_TOKEN
"$T/squidward" server --addr 127.0.0.1:0 --admin-addr 127.0.0.1:0 --db "$T/jobs.db" \
	--api-url "http://$API" --api-recheck 3s >"$T/server.log" 2>&1 &
PIDS+=($!)
URL=http://$(await_line "$T/server.log" 'msg=listening addr=') || fail "서버 시작"
ADMIN=http://$(await_line "$T/server.log" 'msg="admin listening" addr=') || fail "관리자 UI 시작"

curl -sS -m 5 -o /dev/null -c "$T/cookie" --data-urlencode "token=$SQUIDWARD_ADMIN_TOKEN" "$ADMIN/login"
KEY=$(curl -sS -m 5 -b "$T/cookie" --data-urlencode name=blog "$ADMIN/keys" | grep -oE 'sqw_[A-Z2-7]+' | head -1)
[ -n "$KEY" ] || fail "키 발급"

submit() { # stream 여부
	curl -sS -m 10 -H "Authorization: Bearer $KEY" --data-binary "{\"model\":\"haiku\",\"prompt\":\"p\",\"stream\":$1}" "$URL/v1/jobs"
}
job() { curl -sS -m 20 -H "Authorization: Bearer $KEY" "$URL/v1/jobs/$1?wait=10"; }
claim() { curl -sS -m 5 -X POST -w '\n%{http_code}' -H "Authorization: Bearer $SQUIDWARD_WORKER_TOKEN" "$URL/v1/worker/claim"; }
# 배정될 때까지 claim 을 반복해 가져온 작업 하나를 성공으로 보고.
work() { # 기대하는 작업 ID
	local i got
	for i in $(seq 50); do
		got=$(claim)
		[ "$(tail -1 <<<"$got")" = 200 ] && break
		sleep 0.1
	done
	got=$(head -1 <<<"$got")
	expect "워커가 받은 작업" "$(jq -r .id <<<"$got")" "$1"
	jq -c '{lease_token: .lease_token, outcome: {kind: "success", result: "local answer"}}' <<<"$got" |
		curl -sS -m 5 -H "Authorization: Bearer $SQUIDWARD_WORKER_TOKEN" --data-binary @- "$URL/v1/worker/jobs/$1/finish"
}
state_of() { jq -r '"\(.status) \(.source) \(.result)"'; }

id=$(submit false | jq -r .id)
expect "비동기 작업" "$(job "$id" | state_of)" "succeeded api api answer"
pass "비동기 작업을 API 로 처리"

stream=$(submit true)
grep -q 'event: delta' <<<"$stream" || fail "스트리밍 delta 없음: $stream"
grep -q '"result":"api answer","source":"api"' <<<"$stream" || fail "스트리밍 done: $stream"
pass "스트리밍 작업을 API 로 처리"

id=$(submit false | jq -r .id)
job "$id" >/dev/null
expect "API 사용 중의 claim" "$(claim | tail -1)" 204
pass "API 사용 중에는 워커에 배정하지 않음"

touch "$T/exhausted"
id=$(submit false | jq -r .id)
work "$id"
expect "소진 뒤의 작업" "$(job "$id" | state_of)" "succeeded local local answer"
pass "크레딧 소진 뒤 워커가 처리"

refused=$(grep -c refused "$T/api.log")
id=$(submit false | jq -r .id)
work "$id"
expect "재확인 전의 API 요청 수" "$(grep -c refused "$T/api.log")" "$refused"
pass "재확인 전에는 API 를 부르지 않음"

rm "$T/exhausted"
sleep 3.5
id=$(submit false | jq -r .id)
expect "복귀한 작업" "$(job "$id" | state_of)" "succeeded api api answer"
expect "복귀 뒤의 claim" "$(claim | tail -1)" 204
pass "크레딧이 다시 들어오면 API 로 복귀"

grep -q "$SQUIDWARD_ANTHROPIC_API_KEY" "$T/server.log" && fail "로그에 API 키"
pass "로그에 API 키 없음"
