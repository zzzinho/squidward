// Package claude 는 `claude -p` 를 쓰는 llm.Runner.
package claude

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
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
)

var envAllowlist = []string{"HOME", "PATH", "USER"}

type Runner struct {
	// Path 는 claude 실행 파일의 절대 경로.
	Path string
}

func (r Runner) Run(ctx context.Context, req api.JobRequest, chunk func(string)) llm.Result {
	dir, err := os.MkdirTemp("", "squidward-*")
	if err != nil {
		return llm.Result{Verdict: llm.Unavailable, Reason: "임시 디렉터리 생성 실패: " + err.Error()}
	}
	defer os.RemoveAll(dir)

	// system 은 인자 대신 파일로 전달. 작업 디렉터리는 비워 둠.
	cwd, systemFile := filepath.Join(dir, "cwd"), filepath.Join(dir, "system.txt")
	system := req.System
	if system == "" {
		system = defaultSystemPrompt
	}
	if err := errors.Join(os.Mkdir(cwd, 0o700), os.WriteFile(systemFile, []byte(system), 0o600)); err != nil {
		return llm.Result{Verdict: llm.Unavailable, Reason: "작업 디렉터리 준비 실패: " + err.Error()}
	}

	args := []string{
		"-p", "--safe-mode", "--restricted", "--tools", "", "--strict-mcp-config",
		"--no-session-persistence", "--output-format", "stream-json", "--verbose",
		"--settings=" + denyReads,
		"--model=" + req.Model,
		"--system-prompt-file=" + systemFile,
	}
	if req.Stream {
		args = append(args, "--include-partial-messages")
	}
	if len(req.JSONSchema) > 0 {
		args = append(args, "--json-schema="+string(req.JSONSchema))
	}
	prompt := req.Prompt
	// "/" 로 시작하는 입력은 모델에 닿지 않고 CLI 명령으로 처리됨.
	if strings.HasPrefix(prompt, "/") {
		prompt = "\n" + prompt
	}

	out := &events{chunk: chunk}
	stderr, err := r.exec(ctx, cwd, strings.NewReader(prompt), out, args...)
	if err != nil && ctx.Err() != nil {
		return llm.Result{Verdict: llm.Transient, Reason: "실행 시간 상한 초과 또는 중단"}
	}
	var notStarted *startError
	if errors.As(err, &notStarted) {
		return llm.Result{Verdict: llm.Unavailable, Reason: "claude 실행 실패: " + err.Error()}
	}

	result, needsAuthCheck := classify(out.finish(), stderr, len(req.JSONSchema) > 0)
	if needsAuthCheck {
		// 확인 자체의 실패는 로그아웃으로 보지 않음.
		if in, err := r.loggedIn(ctx, cwd); err == nil && !in {
			result.Verdict = llm.LoggedOut
			result.Reason = "로그인 필요: claude auth status 가 로그아웃 상태"
		}
	}
	return result
}

func (r Runner) Prepare(context.Context) error { return nil }

// LoggedIn 은 `claude auth status` 의 exit code 0 을 로그인, 1 을 로그아웃으로 판정. 그 밖은 오류.
func (r Runner) LoggedIn(ctx context.Context) (bool, error) {
	return r.loggedIn(ctx, os.TempDir())
}

func (r Runner) loggedIn(ctx context.Context, cwd string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	_, err := r.exec(ctx, cwd, nil, io.Discard, "auth", "status")
	var exit *exec.ExitError
	if errors.As(err, &exit) && exit.ExitCode() == 1 {
		return false, nil
	}
	return err == nil, err
}

// Describe 는 claude 의 버전과 로그인 만료 시각.
// auth status 출력의 계정 정보는 만료 시각 외에 읽지도 남기지도 않음.
func (r Runner) Describe(ctx context.Context) llm.Info {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var info llm.Info
	cwd := os.TempDir()
	if out, err := r.output(ctx, cwd, "--version"); err == nil {
		info.Version, _, _ = strings.Cut(strings.TrimSpace(string(out)), "\n")
	}
	if out, err := r.output(ctx, cwd, "auth", "status"); err == nil {
		var status struct {
			LoginExpiresAt string `json:"loginExpiresAt"`
		}
		if json.Unmarshal(out, &status) == nil {
			if t, err := time.Parse(time.RFC3339, status.LoginExpiresAt); err == nil {
				info.LoginExpiresAt = t
			}
		}
	}
	return info
}

type startError struct{ error }

func (r Runner) output(ctx context.Context, cwd string, args ...string) ([]byte, error) {
	out := &capped{max: maxOutput}
	_, err := r.exec(ctx, cwd, nil, out, args...)
	return out.buf.Bytes(), err
}

func (r Runner) exec(ctx context.Context, cwd string, stdin io.Reader, stdout io.Writer, args ...string) (stderr []byte, err error) {
	cmd := exec.CommandContext(ctx, r.Path, args...)
	cmd.Dir = cwd
	cmd.Stdin = stdin
	cmd.Env = []string{"CLAUDE_CODE_MAX_RETRIES=" + maxRetries}
	for _, name := range envAllowlist {
		if v, ok := os.LookupEnv(name); ok {
			cmd.Env = append(cmd.Env, name+"="+v)
		}
	}
	errOut := &capped{max: 64 << 10}
	cmd.Stdout, cmd.Stderr = stdout, errOut
	// claude 가 띄운 프로세스까지 함께 끝내기 위한 프로세스 그룹.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 5 * time.Second
	if err := cmd.Start(); err != nil {
		return nil, &startError{err}
	}
	err = cmd.Wait()
	return errOut.buf.Bytes(), err
}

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
		result.Verdict, result.Reason = llm.LoggedOut, "로그인 필요: API 가 401 응답"
	case 429:
		result.Verdict = llm.RateLimited
	default:
		result.Verdict = llm.Transient
	}
	return result, false
}
