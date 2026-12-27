package claude

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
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

// fakeClaude 는 셸 스크립트를 claude 자리에 세움.
func fakeClaude(t *testing.T, script string) Runner {
	path := filepath.Join(t.TempDir(), "claude")
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+script), 0o700); err != nil {
		t.Fatal(err)
	}
	return Runner{Path: path}
}

func TestRunIsolation(t *testing.T) {
	t.Setenv("ANTHROPIC_API_KEY", "leak")
	record := filepath.Join(t.TempDir(), "record")
	r := fakeClaude(t, `{ env; echo "cwd-entries=$(ls -A | wc -l | tr -d ' ')"; echo "args=$*"; echo "stdin=["; cat; echo "]"; } > `+record+`
echo '{"type":"result","is_error":false,"result":"ok"}'`)
	got := r.Run(context.Background(), api.JobRequest{Model: "m", System: "secret-system", Prompt: "/context"}, nil)
	if got.Verdict != llm.Succeeded {
		t.Fatalf("got %+v", got)
	}
	b, err := os.ReadFile(record)
	if err != nil {
		t.Fatal(err)
	}
	seen := string(b)
	tests := []struct {
		name string
		text string
		want bool
	}{
		{"재시도 횟수는 낮춰서 전달", "CLAUDE_CODE_MAX_RETRIES=2\n", true},
		{"허용 목록 밖의 환경 변수는 미전달", "ANTHROPIC_API_KEY", false},
		{"작업 디렉터리는 비어 있음", "cwd-entries=0\n", true},
		{"system 은 인자에 없음", "secret-system", false},
		{"파일 읽기 차단 옵션 전달", "--restricted", true},
		{"슬래시로 시작하는 프롬프트는 개행을 붙여 stdin 으로 전달", "stdin=[\n\n/context", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if strings.Contains(seen, tt.text) != tt.want {
				t.Errorf("contains %q = %v, want %v\n%s", tt.text, !tt.want, tt.want, seen)
			}
		})
	}
}

func TestRunFailures(t *testing.T) {
	const noStatus = `echo '{"type":"result","is_error":true,"api_error_status":null}'; exit 1`
	tests := []struct {
		name    string
		runner  Runner
		timeout time.Duration
		verdict llm.Verdict
	}{
		{"auth status 가 exit 1 이면 로그아웃", fakeClaude(t, `if [ "$1" = auth ]; then exit 1; fi; `+noStatus), time.Minute, llm.LoggedOut},
		{"auth status 가 exit 0 이면 일시 오류", fakeClaude(t, `if [ "$1" = auth ]; then exit 0; fi; `+noStatus), time.Minute, llm.Transient},
		{"실행 파일이 없으면 워커 사용 불가", Runner{Path: "/nonexistent/claude"}, time.Minute, llm.Unavailable},
		{"시간 상한을 넘으면 하위 프로세스까지 종료", fakeClaude(t, `sleep 60; echo done`), 200 * time.Millisecond, llm.Transient},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), tt.timeout)
			defer cancel()
			start := time.Now()
			got := tt.runner.Run(ctx, api.JobRequest{Model: "m", Prompt: "p"}, nil)
			if got.Verdict != tt.verdict {
				t.Errorf("verdict = %s (%s), want %s", got.Verdict, got.Reason, tt.verdict)
			}
			// 자식의 자식이 파이프를 쥐고 있으면 WaitDelay(5초)까지 지연.
			if elapsed := time.Since(start); tt.timeout < time.Second && elapsed > 4*time.Second {
				t.Errorf("took %s", elapsed)
			}
		})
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
			r := fakeClaude(t, `if [ "$1" = auth ]; then exit 0; fi`+"\n"+tt.script)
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
			record := filepath.Join(t.TempDir(), "args")
			r := fakeClaude(t, `echo "$*" > `+record+"\n"+`echo '{"type":"result","is_error":false,"result":"ok"}'`)
			r.Run(context.Background(), api.JobRequest{Model: "m", Prompt: "p", Stream: tt.stream}, nil)
			b, err := os.ReadFile(record)
			if err != nil {
				t.Fatal(err)
			}
			args := string(b)
			if !strings.Contains(args, "--output-format stream-json --verbose") || strings.Contains(args, "--include-partial-messages") != tt.partial {
				t.Errorf("args = %s", args)
			}
		})
	}
}

func TestDescribe(t *testing.T) {
	const version = `if [ "$1" = --version ]; then echo "9.9.9 (Claude Code)"; exit 0; fi; `
	expiry := time.Date(2027, 1, 16, 14, 58, 13, 573e6, time.UTC)
	tests := []struct {
		name   string
		status string
		expiry time.Time
	}{
		{"로그인 만료 시각을 읽음", `echo '{"loggedIn":true,"email":"a@example.com","orgId":"o","loginExpiresAt":"2027-01-16T14:58:13.573Z"}'`, expiry},
		{"필드가 없으면 알 수 없음", `echo '{"loggedIn":true,"email":"a@example.com"}'`, time.Time{}},
		{"해석할 수 없는 값은 알 수 없음", `echo '{"loginExpiresAt":"soon"}'`, time.Time{}},
		{"JSON 이 아니면 알 수 없음", `echo 'Logged in as a@example.com'`, time.Time{}},
		{"로그아웃이면 알 수 없음", `echo '{"loggedIn":false}'; exit 1`, time.Time{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := fakeClaude(t, version+tt.status).Describe(context.Background())
			if got.Version != "9.9.9 (Claude Code)" || !got.LoginExpiresAt.Equal(tt.expiry) {
				t.Errorf("got %+v", got)
			}
		})
	}
}
