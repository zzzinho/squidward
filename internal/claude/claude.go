// Package claude 는 컨테이너의 `claude -p` 를 쓰는 llm.Runner.
package claude

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/llm"
)

const (
	defaultSystemPrompt = "You are a helpful assistant."
	maxRetries          = "2"
	maxOutput           = 8 << 20
	// --tools "" 만으로는 프롬프트의 @경로가 파일 내용으로 펼쳐짐. 차단용 규칙.
	denyReads = `{"permissions":{"deny":["Read(//**)","Read(~/**)","Read(**)"]}}`
	noRelay   = "Claude API 중계 없음"
)

// Runner 는 작업마다 새 컨테이너에서 claude 를 실행. 호스트에서 직접 실행하는 경로 없음.
type Runner struct {
	// Docker 는 docker 실행 파일 경로.
	Docker string
	// EnvFile 은 Claude 토큰이 든 claude.env. 경로만 docker 에 전달.
	EnvFile string
	// Install 은 이 워커 설치의 식별값.
	Install string
	// Sweep 은 첫 Prepare 에서 같은 Install 의 남은 컨테이너를 지움.
	Sweep bool
	// Progress 는 이미지 빌드와 docker 실패의 출력. nil 이면 버림.
	Progress io.Writer

	// mu 는 두 통로의 Prepare 를 직렬화.
	mu    sync.Mutex
	swept bool
	// generation 은 중계를 만든 횟수. 실행 중에 바뀌면 그 실행의 연결은 끊긴 것.
	generation atomic.Int64
	// grace 가 0 이면 stopGrace.
	grace time.Duration
}

func (r *Runner) Run(ctx context.Context, req api.JobRequest, chunk func(string)) llm.Result {
	if _, err := os.Stat(r.EnvFile); err != nil {
		return llm.Result{Verdict: llm.LoggedOut, Reason: "Claude 토큰 필요: 토큰 파일을 읽을 수 없음"}
	}
	system := req.System
	if system == "" {
		system = defaultSystemPrompt
	}
	command := []string{
		"sh", "-c", splitSystem, "sh", strconv.Itoa(len(system)), systemFile,
		"claude", "-p", "--safe-mode", "--restricted", "--tools", "", "--strict-mcp-config",
		"--no-session-persistence", "--output-format", "stream-json", "--verbose",
		"--settings=" + denyReads,
		"--model=" + req.Model,
		"--system-prompt-file=" + systemFile,
	}
	if req.Stream {
		command = append(command, "--include-partial-messages")
	}
	if len(req.JSONSchema) > 0 {
		command = append(command, "--json-schema="+string(req.JSONSchema))
	}
	prompt := req.Prompt
	// "/" 로 시작하는 입력은 모델에 닿지 않고 CLI 명령으로 처리됨.
	if strings.HasPrefix(prompt, "/") {
		prompt = "\n" + prompt
	}

	out := &events{chunk: chunk}
	generation := r.generation.Load()
	runCtx, relayLost := r.watchRelay(ctx, generation)
	stderr, err := r.container(runCtx, io.MultiReader(strings.NewReader(system), strings.NewReader(prompt)), out, command...)
	lost := relayLost()
	if err != nil && ctx.Err() != nil {
		return llm.Result{Verdict: llm.Transient, Reason: "실행 시간 상한 초과 또는 중단"}
	}
	if err != nil && lost {
		return llm.Result{Verdict: llm.NotReady, Reason: noRelay}
	}
	var notStarted *startError
	if errors.As(err, &notStarted) {
		r.logf("docker 실행 실패: %v", err)
		return llm.Result{Verdict: llm.Unavailable, Reason: "docker 실행 실패"}
	}

	m := out.finish()
	if m == nil && err != nil {
		if result, ok := r.diagnose(ctx, err, stderr, generation); ok {
			return result
		}
	}
	result, needsAuthCheck := classify(m, stderr, len(req.JSONSchema) > 0)
	// 중계가 끊긴 실패는 작업 문제가 아니라 시도를 차감하지 않음.
	if result.Verdict == llm.Transient && ctx.Err() == nil && !r.relayKept(ctx, generation) {
		return llm.Result{Verdict: llm.NotReady, Reason: noRelay}
	}
	if needsAuthCheck {
		// 확인 자체의 실패는 로그아웃으로 보지 않음.
		if in, err := r.loggedIn(ctx); err == nil && !in {
			// docker 의 접속 실패도 exit 1 이라 한 번 더 확인.
			if _, err := r.Daemon(ctx); err != nil {
				return llm.Result{Verdict: llm.NotReady, Reason: ErrNoDaemon.Error()}
			}
			result.Verdict = llm.LoggedOut
			result.Reason = "Claude 토큰 필요: claude auth status 가 로그아웃 상태"
		}
	}
	return result
}

// diagnose 는 claude 의 결과 없이 끝난 실패가 실행 환경의 것인지 판정.
func (r *Runner) diagnose(ctx context.Context, runErr error, stderr []byte, generation int64) (llm.Result, bool) {
	has, err := r.HasImage(ctx)
	switch {
	case ctx.Err() != nil:
		return llm.Result{}, false
	case err != nil:
		return llm.Result{Verdict: llm.NotReady, Reason: ErrNoDaemon.Error()}, true
	case !has:
		return llm.Result{Verdict: llm.NotReady, Reason: "Claude 실행 이미지 없음"}, true
	// 네트워크가 없어도 docker run 은 exit 125. 다음 Prepare 가 다시 만드므로 워커를 멈추지 않음.
	case !r.relayKept(ctx, generation):
		return llm.Result{Verdict: llm.NotReady, Reason: noRelay}, true
	}
	// 125 는 docker run 자체의 실패, 126 과 127 은 컨테이너에서 명령을 실행하지 못함.
	var exit *exec.ExitError
	if errors.As(runErr, &exit) && exit.ExitCode() >= 125 && exit.ExitCode() <= 127 {
		r.logf("docker run 실패 (exit %d): %s", exit.ExitCode(), redact(r.EnvFile, strings.TrimSpace(string(stderr))))
		return llm.Result{Verdict: llm.Unavailable, Reason: fmt.Sprintf("docker run 실패 (exit %d). 워커 로그 확인", exit.ExitCode())}, true
	}
	return llm.Result{}, false
}

// loggedIn 은 컨테이너의 `claude auth status` exit 0 을 로그인, 1 을 로그아웃으로 판정. 그 밖은 오류.
func (r *Runner) loggedIn(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	_, err := r.container(ctx, nil, io.Discard, "claude", "auth", "status")
	var exit *exec.ExitError
	if errors.As(err, &exit) && exit.ExitCode() == 1 {
		return false, nil
	}
	return err == nil, err
}

// Describe 는 컨테이너를 띄우지 않음. 만료 시각은 토큰 저장 시각에서 계산한 예상.
func (r *Runner) Describe(context.Context) llm.Info {
	token, _ := ReadToken(r.EnvFile)
	return llm.Info{Version: Version, LoginExpiresAt: token.Expires}
}

type startError struct{ error }

// capped 는 상한을 넘는 출력을 버림.
type capped struct {
	buf bytes.Buffer
	max int
}

func (c *capped) Write(p []byte) (int, error) {
	c.buf.Write(p[:min(len(p), c.max-c.buf.Len())])
	return len(p), nil
}

type message struct {
	Type             string          `json:"type"`
	IsError          bool            `json:"is_error"`
	APIErrorStatus   *int            `json:"api_error_status"`
	Result           string          `json:"result"`
	StructuredOutput json.RawMessage `json:"structured_output"`
	Usage            struct {
		InputTokens         int `json:"input_tokens"`
		CacheCreationTokens int `json:"cache_creation_input_tokens"`
		CacheReadTokens     int `json:"cache_read_input_tokens"`
		OutputTokens        int `json:"output_tokens"`
	} `json:"usage"`
}

// events 는 stream-json 출력을 줄 단위로 해석. 조각은 chunk 로 넘기고 마지막 result 만 보관.
// 출력 전체는 긴 답변에서 상한을 넘으므로 모으지 않음.
type events struct {
	chunk  func(string)
	line   []byte
	tooBig bool
	result *message
}

func (e *events) Write(p []byte) (int, error) {
	n := len(p)
	for {
		part, rest, ended := bytes.Cut(p, []byte("\n"))
		// 상한을 넘는 줄은 잘라서 해석할 수 없어 통째로 버림.
		if e.tooBig = e.tooBig || len(e.line)+len(part) > maxOutput; e.tooBig {
			e.line = nil
		} else {
			e.line = append(e.line, part...)
		}
		if !ended {
			return n, nil
		}
		e.read()
		p = rest
	}
}

// finish 는 개행 없이 끝난 마지막 줄까지 읽고 result 를 반환. 없으면 nil.
func (e *events) finish() *message {
	e.read()
	return e.result
}

func (e *events) read() {
	line := e.line
	e.line, e.tooBig = e.line[:0], false
	var head struct {
		Type  string `json:"type"`
		Event struct {
			Type  string `json:"type"`
			Delta struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"delta"`
		} `json:"event"`
	}
	if json.Unmarshal(line, &head) != nil {
		return
	}
	switch head.Type {
	case "result":
		var m message
		if json.Unmarshal(line, &m) == nil {
			e.result = &m
		}
	case "stream_event":
		d := head.Event.Delta
		if e.chunk != nil && head.Event.Type == "content_block_delta" && d.Type == "text_delta" && d.Text != "" {
			e.chunk(d.Text)
		}
	}
}

// classify 의 needsAuthCheck 는 상태 코드 없는 오류라 로그인 확인이 필요하다는 표시.
// subtype 은 오류에서도 "success" 라 판정에 쓰지 않음.
func classify(m *message, stderr []byte, wantSchema bool) (result llm.Result, needsAuthCheck bool) {
	if m == nil {
		if bytes.Contains(stderr, []byte("--json-schema is not a valid JSON Schema")) {
			return llm.Result{Verdict: llm.TaskFailed, Reason: "json_schema 가 올바른 JSON Schema 가 아님"}, false
		}
		return llm.Result{Verdict: llm.Transient, Reason: "claude 출력 해석 불가"}, true
	}
	result = llm.Result{
		InputTokens:  m.Usage.InputTokens + m.Usage.CacheCreationTokens + m.Usage.CacheReadTokens,
		OutputTokens: m.Usage.OutputTokens,
	}
	if !m.IsError {
		if wantSchema && (len(m.StructuredOutput) == 0 || string(m.StructuredOutput) == "null") {
			result.Verdict, result.Reason = llm.Transient, "structured_output 없음"
			return result, false
		}
		result.Verdict, result.Output, result.StructuredOutput = llm.Succeeded, m.Result, m.StructuredOutput
		return result, false
	}
	result.Reason = m.Result
	if m.APIErrorStatus == nil {
		result.Verdict = llm.Transient
		return result, true
	}
	switch *m.APIErrorStatus {
	case 400, 404, 413:
		result.Verdict = llm.TaskFailed
	case 401:
		result.Verdict, result.Reason = llm.LoggedOut, "Claude 토큰 확인 필요: API 가 401 응답"
	case 429:
		result.Verdict = llm.RateLimited
	default:
		result.Verdict = llm.Transient
	}
	return result, false
}
