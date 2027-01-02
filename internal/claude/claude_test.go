package claude

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/llm"
)

// 출력 표본은 Claude Code 2.1.358 의 실제 출력에서 판정에 쓰는 필드만 남긴 것. 429 와 5xx 는 직접 보지 못한 가정.
func TestClassify(t *testing.T) {
	tests := []struct {
		name       string
		stdout     string
		stderr     string
		wantSchema bool
		verdict    llm.Verdict
		authCheck  bool
		output     string
	}{
		{name: "init 과 assistant 줄 뒤의 result 로 성공", stdout: "{\"type\":\"system\"}\n{\"type\":\"assistant\"}\n{\"type\":\"result\",\"is_error\":false,\"result\":\"hi\"}\n", verdict: llm.Succeeded, output: "hi"},
		{name: "result 줄 중간에 끊긴 출력은 로그인 확인 대상", stdout: "{\"type\":\"system\"}\n{\"type\":\"result\",\"is_error\":false,\"result\":\"h", verdict: llm.Transient, authCheck: true},
		{name: "객체 하나로 온 성공", stdout: `{"type":"result","subtype":"success","is_error":false,"result":"hi"}`, verdict: llm.Succeeded, output: "hi"},
		{name: "스키마 요청에 structured_output 이 있으면 성공", stdout: `{"type":"result","is_error":false,"result":"{}","structured_output":{}}`, wantSchema: true, verdict: llm.Succeeded, output: "{}"},
		{name: "스키마 요청에 structured_output 이 없으면 일시 오류", stdout: `{"type":"result","is_error":false,"result":"no"}`, wantSchema: true, verdict: llm.Transient},
		{name: "없는 모델의 404 는 작업 실패", stdout: `{"type":"result","subtype":"success","is_error":true,"api_error_status":404,"result":"issue with the selected model"}`, verdict: llm.TaskFailed},
		{name: "401 은 로그인 문제", stdout: `{"type":"result","subtype":"success","is_error":true,"api_error_status":401}`, verdict: llm.LoggedOut},
		{name: "429 는 한도", stdout: `{"type":"result","is_error":true,"api_error_status":429}`, verdict: llm.RateLimited},
		{name: "5xx 는 일시 오류", stdout: `{"type":"result","is_error":true,"api_error_status":529}`, verdict: llm.Transient},
		{name: "상태 코드 없는 오류는 로그인 확인 대상", stdout: `{"type":"result","subtype":"success","is_error":true,"api_error_status":null,"api_error":"no_credential","result":"Not logged in · Please run /login"}`, verdict: llm.Transient, authCheck: true},
		{name: "출력이 없으면 로그인 확인 대상", stdout: "", stderr: "crash", verdict: llm.Transient, authCheck: true},
		{name: "잘못된 JSON Schema 는 작업 실패", stderr: "Error: --json-schema is not a valid JSON Schema: data/type must be array", wantSchema: true, verdict: llm.TaskFailed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := &events{}
			e.Write([]byte(tt.stdout))
			got, authCheck := classify(e.finish(), []byte(tt.stderr), tt.wantSchema)
			if got.Verdict != tt.verdict || authCheck != tt.authCheck || got.Output != tt.output {
				t.Errorf("got (%s, %v, %q), want (%s, %v, %q)", got.Verdict, authCheck, got.Output, tt.verdict, tt.authCheck, tt.output)
			}
		})
	}
}

// fake 는 docker 자리에 세운 셸 스크립트의 하위 명령별 내용. 빈 항목은 정상 동작.
type fake struct {
	// run 은 `docker run` 의 내용. auth 는 그중 `claude auth status`.
	run, auth, version, image, build, ps, rm, inspect string
}

const testToken = "sk-ant-oat01-SECRET"

// fakeDocker 는 호출을 rec/calls 에 남기는 docker 와 토큰 파일을 가진 Runner.
func fakeDocker(t *testing.T, f fake) (r *Runner, rec string) {
	rec = t.TempDir()
	body := func(script, fallback string) string {
		if script == "" {
			return fallback
		}
		return script
	}
	script := "#!/bin/sh\nREC=" + rec + "\n" + `printf '%s\n' "$*" >>"$REC/calls"
case "$1" in
version)
` + body(f.version, "echo 29.0") + `
;;
image)
` + body(f.image, "echo abc123") + `
;;
build)
` + body(f.build, "cat >/dev/null") + `
;;
context) echo ctx ;;
network) : ;;
create | start) : ;;
logs) echo '중계 시작' ;;
inspect)
` + body(f.inspect, `cat "$REC/relay"`) + `
;;
ps)
` + body(f.ps, ":") + `
;;
rm)
` + body(f.rm, ":") + `
;;
run)
case "$*" in
*"claude auth status") ` + body(f.auth, "exit 0") + ` ;;
esac
` + body(f.run, `echo '{"type":"result","is_error":false,"result":"ok"}'`) + `
;;
esac
`
	docker, envFile := filepath.Join(rec, "docker"), filepath.Join(rec, "claude.env")
	if err := errors.Join(os.WriteFile(docker, []byte(script), 0o700),
		os.WriteFile(envFile, []byte("CLAUDE_CODE_OAUTH_TOKEN="+testToken+"\n"), 0o600)); err != nil {
		t.Fatal(err)
	}
	r = &Runner{Docker: docker, EnvFile: envFile, Install: "inst", grace: 2 * time.Second}
	// 정상인 중계의 inspect 출력.
	relay := "true " + relayConfig(defaultAPI) + " bridge " + r.networkName() + "\n"
	if err := os.WriteFile(filepath.Join(rec, "relay"), []byte(relay), 0o600); err != nil {
		t.Fatal(err)
	}
	return r, rec
}

func read(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	return string(b)
}

func TestRunIsolation(t *testing.T) {
	t.Setenv("ANTHROPIC_API_KEY", "leak-key")
	t.Setenv("SQUIDWARD_WORKER_TOKEN", "leak-token")
	t.Setenv("DOCKER_HOST", "unix:///x.sock")
	r, rec := fakeDocker(t, fake{run: `env >"$REC/env"; for a in "$@"; do printf '%s\n' "$a"; done >"$REC/args"; cat >"$REC/stdin"
echo '{"type":"result","is_error":false,"result":"ok"}'`})
	got := r.Run(context.Background(), api.JobRequest{Model: "m", System: "비밀-system", Prompt: "/context"}, nil)
	if got.Verdict != llm.Succeeded {
		t.Fatalf("got %+v", got)
	}
	args := "\n" + read(t, filepath.Join(rec, "args"))
	env, stdin := read(t, filepath.Join(rec, "env")), read(t, filepath.Join(rec, "stdin"))
	has := func(seq ...string) bool { return strings.Contains(args, "\n"+strings.Join(seq, "\n")+"\n") }
	tests := []struct {
		name string
		ok   bool
	}{
		{"끝나면 삭제되는 컨테이너", has("--rm", "--interactive", "--init", "--pull=never")},
		{"설치를 가리키는 label", has("--label", installLabel+"=inst")},
		{"읽기 전용과 tmpfs", has("--read-only", "--tmpfs", "/tmp", "--tmpfs", "/home/claude:uid=10001,gid=10001,mode=0700")},
		{"권한 제거와 상한", has("--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--memory", "1g", "--pids-limit", "256")},
		{"호스트 폴더 연결 없음", !has("-v") && !has("--volume") && !has("--mount") && !strings.Contains(args, "\n--volume=") && !strings.Contains(args, "\n--mount=")},
		{"토큰은 파일 경로로만 전달", has("--env-file", r.EnvFile) && !strings.Contains(args, testToken) && !strings.Contains(env, testToken)},
		{"재시도 횟수는 낮춰서 전달", has("--env", "CLAUDE_CODE_MAX_RETRIES=2")},
		{"사용 통계 같은 부가 통신은 끔", has("--env", "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1")},
		{"docker 에는 호스트의 비밀 환경 변수를 주지 않음", !strings.Contains(env, "leak-")},
		{"docker 접속 환경 변수는 전달", strings.Contains(env, "DOCKER_HOST=unix:///x.sock\n")},
		{"system 은 인자에 없음", !strings.Contains(args, "비밀-system")},
		{"system 의 바이트 수를 알림", has(splitSystem, "sh", strconv.Itoa(len("비밀-system")), systemFile, "claude", "-p")},
		{"stdin 은 system 뒤에 개행을 붙인 슬래시 프롬프트", stdin == "비밀-system\n/context"},
		{"파일 읽기 차단 옵션 전달", has("--restricted") && has("--settings="+denyReads)},
		{"작업 네트워크에만 연결", has("--network", "squidward-net-inst") && strings.Count(args, "\n--network\n") == 1},
		{"프록시는 대·소문자 모두 중계", has("--env", "https_proxy="+proxyURL, "--env", "HTTPS_PROXY="+proxyURL) && has("--env", "http_proxy="+proxyURL, "--env", "HTTP_PROXY="+proxyURL)},
		{"프록시 예외와 다른 프록시 변수는 비움", has("--env", "no_proxy=", "--env", "NO_PROXY=") && has("--env", "all_proxy=", "--env", "ALL_PROXY=")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.ok {
				t.Errorf("args:%s\nenv:\n%s\nstdin: %q", args, env, stdin)
			}
		})
	}
}

func TestRunFailures(t *testing.T) {
	const noStatus = `echo '{"type":"result","is_error":true,"api_error_status":null}'; exit 1`
	// downAfterRun 은 run 뒤에 Docker 가 꺼진 상황.
	const downAfterRun = `if [ -e "$REC/down" ]; then exit 1; fi; echo 29.0`
	const imageDownAfterRun = `if [ -e "$REC/down" ]; then exit 1; fi; echo abc123`
	tests := []struct {
		name    string
		fake    fake
		change  func(*Runner)
		verdict llm.Verdict
		reason  string
	}{
		{name: "auth status 가 exit 1 이면 로그아웃", fake: fake{run: noStatus, auth: "exit 1"}, verdict: llm.LoggedOut},
		{name: "auth status 가 exit 0 이면 일시 오류", fake: fake{run: noStatus}, verdict: llm.Transient},
		{name: "docker 실행 파일이 없으면 워커 사용 불가", change: func(r *Runner) { r.Docker = "/nonexistent/docker" }, verdict: llm.Unavailable},
		{name: "토큰 파일이 없으면 로그아웃", change: func(r *Runner) { r.EnvFile += ".none" }, verdict: llm.LoggedOut, reason: "토큰 필요"},
		{name: "접속 실패의 exit 1 은 claude 오류로 보지 않음", fake: fake{run: `touch "$REC/down"; exit 1`, version: downAfterRun, image: imageDownAfterRun}, verdict: llm.NotReady, reason: "Docker"},
		{name: "로그인 확인 중의 접속 실패는 로그아웃이 아님", fake: fake{run: noStatus, auth: `touch "$REC/down"; exit 1`, version: downAfterRun}, verdict: llm.NotReady, reason: "Docker"},
		{name: "이미지가 없어지면 다시 갖출 때까지 대기", fake: fake{run: "exit 125", image: ":"}, verdict: llm.NotReady, reason: "이미지 없음"},
		{name: "Docker 가 정상인데 exit 125 면 워커 사용 불가", fake: fake{run: "echo 'bad line " + testToken + "' >&2; exit 125"}, verdict: llm.Unavailable, reason: "exit 125"},
		{name: "컨테이너가 메모리 상한에 죽으면 일시 오류", fake: fake{run: "exit 137"}, verdict: llm.Transient},
		{name: "네트워크가 없어 난 exit 125 는 워커를 멈추지 않음", fake: fake{run: "exit 125", inspect: "exit 1"}, verdict: llm.NotReady, reason: "중계 없음"},
		{name: "중계가 죽어 난 접속 실패는 시도를 차감하지 않음", fake: fake{run: noStatus, inspect: "echo false x squidward-net-inst"}, verdict: llm.NotReady, reason: "중계 없음"},
		{name: "중계가 없어도 API 가 답한 오류는 그대로 판정", fake: fake{run: `echo '{"type":"result","is_error":true,"api_error_status":429}'; exit 1`, inspect: "exit 1"}, verdict: llm.RateLimited},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, _ := fakeDocker(t, tt.fake)
			var progress bytes.Buffer
			r.Progress = &progress
			if tt.change != nil {
				tt.change(r)
			}
			got := r.Run(context.Background(), api.JobRequest{Model: "m", Prompt: "p"}, nil)
			if got.Verdict != tt.verdict || !strings.Contains(got.Reason, tt.reason) {
				t.Errorf("got (%s, %q), want (%s, %q)", got.Verdict, got.Reason, tt.verdict, tt.reason)
			}
			if strings.Contains(got.Reason+progress.String(), testToken) {
				t.Errorf("토큰 노출: %q %q", got.Reason, progress.String())
			}
		})
	}
}

// limitEvent 는 Claude Code 2.1.358 이 낸 rate_limit_event 에서 overage 필드의 값만 바꾼 것.
func limitEvent(overage string) string {
	return `{"type":"rate_limit_event","rate_limit_info":{"status":"allowed","resetsAt":1798365600,"rateLimitType":"five_hour",` + overage + `}}`
}

func TestBilling(t *testing.T) {
	const (
		// observed 는 실제로 받은 값 그대로.
		observed = `"overageStatus":"rejected","overageDisabledReason":"out_of_credits","isUsingOverage":false`
		charged  = "추가 요금 발생"
		possible = "추가 요금 가능"
	)
	tests := []struct {
		name   string
		events []string
		want   string
	}{
		{name: "이벤트가 없으면 알 수 없어 계속"},
		{name: "실제로 받은 크레딧 거절은 계속", events: []string{limitEvent(observed)}},
		{name: "overage 필드가 없으면 계속", events: []string{`{"type":"rate_limit_event","rate_limit_info":{"status":"rejected"}}`}},
		{name: "크레딧으로 처리 중이면 과금 발생", events: []string{limitEvent(`"overageStatus":"allowed","isUsingOverage":true`)}, want: charged},
		{name: "overageStatus allowed 는 과금 가능", events: []string{limitEvent(`"overageStatus":"allowed","isUsingOverage":false`)}, want: possible},
		{name: "overageStatus allowed_warning 은 과금 가능", events: []string{limitEvent(`"overageStatus":"allowed_warning"`)}, want: possible},
		{name: "overageEnabled 는 과금 가능", events: []string{limitEvent(`"overageEnabled":true`)}, want: possible},
		{name: "뒤의 거절 이벤트가 앞의 판정을 지우지 않음", events: []string{limitEvent(`"isUsingOverage":true`), limitEvent(observed)}, want: charged},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := &events{}
			e.Write([]byte(strings.Join(tt.events, "\n")))
			e.finish()
			got := e.billing()
			if (tt.want == "") != (got == "") || !strings.HasPrefix(got, tt.want) {
				t.Errorf("billing() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestRunBilling(t *testing.T) {
	event := limitEvent(`"overageStatus":"allowed"`)
	ok := `echo '` + event + `'; echo '{"type":"result","is_error":false,"result":"ok"}'`
	tests := []struct {
		name    string
		run     string
		apiKey  bool
		verdict llm.Verdict
		billing bool
	}{
		{name: "구독의 성공 결과에 과금 상태를 함께 전달", run: ok, verdict: llm.Succeeded, billing: true},
		{name: "result 없이 끝난 실행도 과금 상태 전달", run: `echo '` + event + `'; exit 137`, verdict: llm.Transient, billing: true},
		{name: "API 키 운영자는 정지하지 않음", run: ok, apiKey: true, verdict: llm.Succeeded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, _ := fakeDocker(t, fake{run: tt.run})
			if tt.apiKey {
				useAPIKey(t, r)
			}
			got := r.Run(context.Background(), api.JobRequest{Model: "m", Prompt: "p"}, nil)
			if got.Verdict != tt.verdict || (got.Billing != "") != tt.billing {
				t.Errorf("got %+v", got)
			}
		})
	}
}

func useAPIKey(t *testing.T, r *Runner) {
	t.Helper()
	if err := os.WriteFile(r.EnvFile, []byte("ANTHROPIC_API_KEY=fake-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestRunCreditModels(t *testing.T) {
	tests := []struct {
		name   string
		model  string
		apiKey bool
		refuse bool
	}{
		{name: "fable 별칭 거절", model: "fable", refuse: true},
		{name: "Fable 전체 ID 거절", model: "claude-fable-5-2", refuse: true},
		{name: "제공자 접두사가 붙은 Fable 거절", model: "us.anthropic.claude-fable-5-1", refuse: true},
		{name: "대소문자와 공백이 달라도 Fable 거절", model: " Claude-FABLE-5 ", refuse: true},
		{name: "fable[1m] 거절", model: "fable[1m]", refuse: true},
		{name: "구독 요금제의 크레딧 대상인 Sonnet 4.6 1M 거절", model: "claude-sonnet-4-6[1m]", refuse: true},
		{name: "4.6 으로 풀릴 수 있는 opus[1M] 거절", model: "opus[1M]", refuse: true},
		{name: "opusplan[1m] 거절", model: "opusplan[1m]", refuse: true},
		{name: "계정 설정을 따르는 default 거절", model: "Default", refuse: true},
		{name: "opus 와 같은 best 는 처리", model: "best"},
		{name: "opusplan 은 처리", model: "opusplan"},
		{name: "opus 는 처리", model: "opus"},
		{name: "sonnet 전체 ID 는 처리", model: "claude-sonnet-4-6"},
		{name: "haiku 는 처리", model: "haiku"},
		{name: "API 키 운영자는 Fable 처리", model: "fable", apiKey: true},
		{name: "API 키 운영자는 [1m] 처리", model: "sonnet[1m]", apiKey: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, rec := fakeDocker(t, fake{})
			if tt.apiKey {
				useAPIKey(t, r)
			}
			got := r.Run(context.Background(), api.JobRequest{Model: tt.model, Prompt: "p"}, nil)
			want := llm.Succeeded
			if tt.refuse {
				want = llm.TaskFailed
			}
			started := read(t, filepath.Join(rec, "calls")) != ""
			if got.Verdict != want || started == tt.refuse || (tt.refuse && got.Reason == "") {
				t.Errorf("got %+v, docker started = %v", got, started)
			}
		})
	}
}

func TestRunCanceled(t *testing.T) {
	// created 는 컨테이너. rm 은 컨테이너가 있을 때만 docker run 을 끝냄.
	const rm = `if [ -e "$REC/created" ]; then kill "$(cat "$REC/pid")"; rm "$REC/created"; fi`
	const running = `echo $$ >"$REC/pid"; touch "$REC/created"; exec sleep 60`
	tests := []struct {
		name    string
		run, rm string
	}{
		{"실행 중이면 컨테이너를 이름으로 삭제", running, rm},
		{"만들어지기 전의 중단은 생긴 뒤에 다시 삭제", "sleep 1; " + running, rm},
		{"삭제가 듣지 않으면 docker 명령을 종료", "exec sleep 60", ":"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, rec := fakeDocker(t, fake{run: tt.run, rm: tt.rm})
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			start := time.Now()
			got := r.Run(ctx, api.JobRequest{Model: "m", Prompt: "p"}, nil)
			if got.Verdict != llm.Transient || time.Since(start) > 8*time.Second {
				t.Fatalf("got %+v after %s", got, time.Since(start))
			}
			calls := read(t, filepath.Join(rec, "calls"))
			_, name, _ := strings.Cut(calls, "--name ")
			name, _, _ = strings.Cut(name, " ")
			if !strings.HasPrefix(name, "squidward-") || !strings.Contains(calls, "rm --force "+name+"\n") {
				t.Errorf("calls:\n%s", calls)
			}
			if _, err := os.Stat(filepath.Join(rec, "created")); err == nil {
				t.Error("컨테이너가 남음")
			}
		})
	}
}

func TestPrepare(t *testing.T) {
	const down = "exit 1"
	tests := []struct {
		name   string
		fake   fake
		sweep  bool
		err    string
		builds int
		// removed 는 Prepare 두 번 동안의 정리 명령 수.
		removed int
	}{
		{name: "이미지가 있으면 빌드하지 않음"},
		{name: "이미지가 없으면 빌드", fake: fake{image: ":"}, builds: 2},
		{name: "Docker 에 접속할 수 없음", fake: fake{image: down, version: down}, err: "Docker 에 접속할 수 없음"},
		{name: "빌드 실패의 문구에는 출력을 담지 않음", fake: fake{image: ":", build: "echo /Users/x >&2; exit 1"}, err: "Claude 실행 이미지 빌드 실패", builds: 2},
		{name: "남은 컨테이너는 처음 한 번만 삭제", fake: fake{ps: "echo c1; echo c2"}, sweep: true, removed: 1},
		{name: "Sweep 이 아니면 삭제하지 않음", fake: fake{ps: "echo c1"}},
		{name: "정리에 실패하면 다음에 다시 시도", fake: fake{ps: "echo c1", rm: "exit 1"}, sweep: true, err: "컨테이너 정리 실패", removed: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, rec := fakeDocker(t, tt.fake)
			r.Sweep = tt.sweep
			for range 2 {
				err := r.Prepare(context.Background())
				if (err == nil) != (tt.err == "") || err != nil && (!strings.Contains(err.Error(), tt.err) || strings.Contains(err.Error(), "/")) {
					t.Fatalf("Prepare() = %v, want %q", err, tt.err)
				}
			}
			calls := read(t, filepath.Join(rec, "calls"))
			if strings.Count(calls, "build --tag "+Image+" -\n") != tt.builds || strings.Count(calls, "rm --force c1") != tt.removed {
				t.Errorf("calls:\n%s", calls)
			}
			if tt.sweep && !strings.Contains(calls, "ps --all --quiet --filter label="+installLabel+"=inst\n") {
				t.Errorf("label 로 거르지 않음:\n%s", calls)
			}
		})
	}
}

func TestImage(t *testing.T) {
	if !strings.Contains(string(dockerfile), "@anthropic-ai/claude-code@"+Version+" ") || !strings.HasPrefix(Image, "squidward-claude:"+Version+"-") {
		t.Errorf("Dockerfile 과 Version 불일치: %s", Image)
	}
}

func TestRunStream(t *testing.T) {
	delta := func(kind, field, text string) string {
		return `echo '{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"` + kind + `","` + field + `":"` + text + `"}}}'` + "\n"
	}
	const done = `echo '{"type":"result","is_error":false,"result":"ab"}'`
	// pad 는 n 바이트의 x 를 개행 없이 출력.
	pad := func(n int) string { return fmt.Sprintf("head -c %d /dev/zero | tr '\\0' x\n", n) }
	longResult := `printf '{"type":"result","is_error":false,"result":"'` + "\n" + pad(3<<20) + `printf '"}\n'`
	// 1MiB 짜리 이벤트 9개로 상한 8MiB 를 넘김.
	manyEvents := "i=0; while [ $i -lt 9 ]; do\n" + `printf '{"type":"assistant","message":"'` + "\n" + pad(1<<20) + `printf '"}\n'` + "\ni=$((i+1)); done\n"
	tooLong := pad(9<<20) + "echo\n"
	tests := []struct {
		name    string
		script  string
		stream  bool
		verdict llm.Verdict
		chunks  []string
		output  int
	}{
		{"글 조각만 순서대로 전달", delta("thinking_delta", "thinking", "hmm") + delta("text_delta", "text", "a") +
			delta("signature_delta", "signature", "sig") + delta("input_json_delta", "partial_json", "{") + delta("text_delta", "text", "b") + done,
			true, llm.Succeeded, []string{"a", "b"}, 2},
		{"수 MiB 의 result 줄을 유지", longResult, true, llm.Succeeded, nil, 3 << 20},
		{"이벤트 총량이 상한을 넘어도 결과 유지", manyEvents + done, true, llm.Succeeded, nil, 2},
		{"상한을 넘는 줄은 버리고 뒤의 결과를 읽음", tooLong + done, false, llm.Succeeded, nil, 2},
		{"조각 뒤 result 없이 끝나면 일시 오류", delta("text_delta", "text", "a") + "exit 1", true, llm.Transient, []string{"a"}, 0},
		{"개행 없이 끝난 result 도 읽음", `printf '{"type":"result","is_error":false,"result":"ab"}'`, false, llm.Succeeded, nil, 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, _ := fakeDocker(t, fake{run: tt.script})
			var chunks []string
			got := r.Run(context.Background(), api.JobRequest{Model: "m", Prompt: "p", Stream: tt.stream},
				func(s string) { chunks = append(chunks, s) })
			if got.Verdict != tt.verdict || !slices.Equal(chunks, tt.chunks) || len(got.Output) != tt.output {
				t.Errorf("got (%s %q, %q, %d bytes), want (%s, %q, %d bytes)", got.Verdict, got.Reason, chunks, len(got.Output), tt.verdict, tt.chunks, tt.output)
			}
		})
	}
}

func TestRunArgs(t *testing.T) {
	tests := []struct {
		name    string
		stream  bool
		partial bool
	}{
		{"stream 작업은 부분 메시지 요청", true, true},
		{"stream 이 아니면 부분 메시지 미요청", false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, rec := fakeDocker(t, fake{})
			r.Run(context.Background(), api.JobRequest{Model: "m", Prompt: "p", Stream: tt.stream}, nil)
			args := read(t, filepath.Join(rec, "calls"))
			if !strings.Contains(args, "--output-format stream-json --verbose") || strings.Contains(args, "--include-partial-messages") != tt.partial {
				t.Errorf("args = %s", args)
			}
		})
	}
}

func TestDescribe(t *testing.T) {
	r, rec := fakeDocker(t, fake{})
	saved := time.Date(2027, 1, 16, 14, 58, 13, 0, time.UTC)
	if err := os.WriteFile(r.EnvFile, SetToken(nil, testToken, saved), 0o600); err != nil {
		t.Fatal(err)
	}
	got := r.Describe(context.Background())
	if got.Version != Version || !got.LoginExpiresAt.Equal(saved.Add(tokenLifetime)) {
		t.Errorf("got %+v", got)
	}
	if calls := read(t, filepath.Join(rec, "calls")); calls != "" {
		t.Errorf("docker 호출: %s", calls)
	}
}

func TestPrepareRelay(t *testing.T) {
	// stale 은 처음 inspect 만 내용이 다르고 만든 뒤에는 정상.
	healthy := `cat "$REC/relay"`
	after := func(before string) string {
		return `if [ -e "$REC/started" ]; then ` + healthy + `; else ` + before + `; fi`
	}
	tests := []struct {
		name string
		fake fake
		env  string
		err  string
		// creates 는 Prepare 두 번 동안 중계를 만든 횟수.
		creates int
		network int
	}{
		{name: "정상이면 만들지 않음"},
		{name: "없으면 네트워크와 중계를 만듦", fake: fake{inspect: after("exit 1")}, creates: 1, network: 1},
		{name: "죽었으면 다시 만듦", fake: fake{inspect: after("echo false x squidward-net-inst")}, creates: 1, network: 1},
		{name: "작업 네트워크에서 빠졌으면 다시 만듦", fake: fake{inspect: after("echo true x bridge")}, creates: 1, network: 1},
		{name: "목적지가 바뀌면 다시 만듦", env: "ANTHROPIC_BASE_URL=http://gw.test:8", creates: 2, network: 2},
		{name: "오래된 Docker 는 버전을 알림", fake: fake{inspect: "exit 1", version: "echo 27.5.1"}, err: "Docker Engine 28.0 이상 필요"},
		{name: "해석할 수 없는 목적지", env: "ANTHROPIC_BASE_URL=gw.test", err: "ANTHROPIC_BASE_URL"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, rec := fakeDocker(t, tt.fake)
			if tt.env != "" {
				if err := os.WriteFile(r.EnvFile, []byte(tt.env+"\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			for range 2 {
				err := r.Prepare(context.Background())
				if (err == nil) != (tt.err == "") || err != nil && (!strings.Contains(err.Error(), tt.err) || strings.Contains(err.Error(), "gw.test")) {
					t.Fatalf("Prepare() = %v, want %q", err, tt.err)
				}
				os.WriteFile(filepath.Join(rec, "started"), nil, 0o600)
			}
			calls := read(t, filepath.Join(rec, "calls"))
			if strings.Count(calls, "start squidward-relay-inst\n") != tt.creates || strings.Count(calls, "network create --internal") != tt.network {
				t.Errorf("calls:\n%s", calls)
			}
			// 정상일 때의 확인은 이미지와 중계 한 번씩.
			if tt.creates == 0 && tt.err == "" && strings.Count(calls, "\n") != 4 {
				t.Errorf("calls:\n%s", calls)
			}
			// claude 토큰은 중계에 전달하지 않음.
			if strings.Contains(calls, testToken) || strings.Contains(calls, "--env-file") {
				t.Errorf("calls:\n%s", calls)
			}
		})
	}
}

func TestGatewayMask(t *testing.T) {
	tests := []struct {
		name, baseURL, message, want string
	}{
		{"host:port 만 가리고 원인은 남김", "http://gw.test:8080", "API Error: 500 down. check your inference gateway (gw.test:8080).", "API Error: 500 down. check your inference gateway ([게이트웨이])."},
		{"URL 은 경로와 계정까지 가림", "https://op:pa@ss@gw.test/tenant-7/", "bad URL: https://op:pa@ss@gw.test/tenant-7/v1/messages", "bad URL: [게이트웨이]/v1/messages"},
		{"설정과 대소문자나 포트 표기가 달라도 가림", "https://GW.test", "GW.TEST, gw.test:443, https://gw.test", "[게이트웨이], [게이트웨이], [게이트웨이]"},
		{"조사, 이스케이프, 하위 도메인에 붙은 host 도 가림", "http://gw.test", `gw.test에 접속 실패 \ngw.test a.gw.test`, `[게이트웨이]에 접속 실패 \n[게이트웨이] a.[게이트웨이]`},
		{"host 의 점은 다른 글자와 같지 않음", "http://10.0.0.1:80", "10.0.0.1 10a0b0c1", "[게이트웨이] 10a0b0c1"},
		{"짧은 host 는 낱말 전체일 때만 가림", "http://opus:8080", "claude-opus-5-6 opuscule opus opus:8080 http://opus/v1 opus.", "claude-opus-5-6 opuscule [게이트웨이] [게이트웨이] [게이트웨이]/v1 [게이트웨이]."},
		{"IPv6 은 줄인 표기와 괄호 유무에 관계없이 가림", "http://[FD00:0:0:0:0:0:0:1]:8080", "[fd00::1]:8080 fd00::1 http://[fd00:0:0:0:0:0:0:1]:8080/v1", "[게이트웨이] [게이트웨이] [게이트웨이]/v1"},
		{"host 끝의 점은 있으나 없으나 가림", "http://gw.test.:8080", "gw.test.:8080 gw.test:8080", "[게이트웨이] [게이트웨이]"},
		{"게이트웨이가 없으면 문구를 바꾸지 않음", "", "Unable to connect to https://api.anthropic.com:443", "Unable to connect to https://api.anthropic.com:443"},
		{"기본 주소를 직접 적어도 문구를 바꾸지 않음", "https://api.anthropic.com", "Unable to connect to api.anthropic.com", "Unable to connect to api.anthropic.com"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := &Runner{EnvFile: filepath.Join(t.TempDir(), "claude.env")}
			if err := os.WriteFile(r.EnvFile, []byte("ANTHROPIC_BASE_URL="+tt.baseURL+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if got := r.gatewayMask()(tt.message); got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestRunHidesGateway(t *testing.T) {
	tests := []struct {
		name, run, reason, output string
	}{
		{"실패한 이유에서 게이트웨이를 가림", `echo '{"type":"result","is_error":true,"api_error_status":500,"result":"down (gw.test:8080)"}'; exit 1`, "down ([게이트웨이])", ""},
		{"성공한 결과 본문은 바꾸지 않음", `echo '{"type":"result","is_error":false,"result":"see gw.test:8080"}'`, "", "see gw.test:8080"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, _ := fakeDocker(t, fake{run: tt.run})
			if err := os.WriteFile(r.EnvFile, []byte("ANTHROPIC_BASE_URL=http://gw.test:8080\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			got := r.Run(context.Background(), api.JobRequest{Model: "m", Prompt: "p"}, nil)
			if got.Reason != tt.reason || got.Output != tt.output {
				t.Errorf("got (%q, %q), want (%q, %q)", got.Reason, got.Output, tt.reason, tt.output)
			}
		})
	}
}

func TestTarget(t *testing.T) {
	tests := []struct {
		name, env, want string
	}{
		{"기본은 Claude API", "", defaultAPI},
		{"빈 값은 기본", "ANTHROPIC_BASE_URL=\n", defaultAPI},
		{"https 의 기본 포트", "ANTHROPIC_BASE_URL=https://GW.test/v1", "https://gw.test:443"},
		{"http 와 지정한 포트", "ANTHROPIC_BASE_URL=http://host.docker.internal:18911\n", "http://host.docker.internal:18911"},
		{"마지막 줄이 유효", "ANTHROPIC_BASE_URL=https://a.test\nANTHROPIC_BASE_URL=https://b.test", "https://b.test:443"},
		{"주석은 무시", "# ANTHROPIC_BASE_URL=https://a.test", defaultAPI},
		{"http 도 https 도 아니면 거절", "ANTHROPIC_BASE_URL=ftp://a.test", ""},
		{"scheme 없는 값은 거절", "ANTHROPIC_BASE_URL=a.test:443", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, _ := fakeDocker(t, fake{})
			if err := os.WriteFile(r.EnvFile, []byte(tt.env), 0o600); err != nil {
				t.Fatal(err)
			}
			got, err := r.target()
			if got != tt.want || (err != nil) != (tt.want == "") {
				t.Errorf("target() = %q, %v", got, err)
			}
		})
	}
}
