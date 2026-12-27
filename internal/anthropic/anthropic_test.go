package anthropic

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	fake "github.com/zzzinho/squidward/internal/anthropic/anthropictest"
	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/llm"
)

const key = "sk-ant-test-key"

func run(t *testing.T, req api.JobRequest, handler http.HandlerFunc) (llm.Result, []string) {
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	var chunks []string
	result := New(key, srv.URL).Run(context.Background(), req, func(s string) { chunks = append(chunks, s) })
	return result, chunks
}

func TestRunVerdicts(t *testing.T) {
	fail := func(status int, typ, message, code string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			fake.Fail(w, fake.Failure{Status: status, Type: typ, Message: message, Code: code})
		}
	}
	stop := func(reason string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			fake.Start(w)
			fake.Delta(w, "ab")
			fake.Stop(w, reason)
		}
	}
	midway := func(end func(http.ResponseWriter)) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			fake.Start(w)
			fake.Delta(w, "ab")
			end(w)
		}
	}
	const low = "Your credit balance is too low to access the Anthropic API."
	tests := []struct {
		name    string
		reply   http.HandlerFunc
		verdict llm.Verdict
		calls   int32
	}{
		{"끝까지 받은 답은 성공", stop("end_turn"), llm.Succeeded, 1},
		{"stop_sequence 로 끝난 답은 성공", stop("stop_sequence"), llm.Succeeded, 1},
		{"max_tokens 에서 잘린 답은 작업 실패", stop("max_tokens"), llm.TaskFailed, 1},
		{"refusal 은 작업 실패", stop("refusal"), llm.TaskFailed, 1},
		{"컨텍스트 한도에서 잘린 답은 작업 실패", stop("model_context_window_exceeded"), llm.TaskFailed, 1},
		{"schema 를 지키지 못한 답은 일시 오류", stop("schema_enforcement_failed"), llm.Transient, 1},

		{"400 의 크레딧 소진 문구는 소진", fail(400, "invalid_request_error", low, ""), llm.RateLimited, 1},
		{"크레딧 소진 문구는 상태 코드와 대소문자 무관", fail(403, "permission_error", "CREDIT BALANCE IS TOO LOW", ""), llm.RateLimited, 1},
		{"402 billing_error 는 소진", fail(402, "billing_error", "payment required", ""), llm.RateLimited, 1},
		{"지출 상한의 429 는 소진", fail(429, "rate_limit_error", "spend limit", "enforced_spend_limit_reached"), llm.RateLimited, maxRetries + 1},
		{"설정한 지출 상한의 400 은 소진", fail(400, "invalid_request_error", "You have reached your specified API usage limits. Access resumes later.", ""), llm.RateLimited, 1},
		{"workspace 지출 상한의 400 은 소진", fail(400, "invalid_request_error", "You have reached your specified workspace API usage limits.", ""), llm.RateLimited, 1},
		{"스트림 중간의 billing_error 는 소진", midway(func(w http.ResponseWriter) {
			fake.StreamFail(w, fake.Failure{Type: "billing_error", Message: "x"})
		}), llm.RateLimited, 1},

		{"그 밖의 429 는 재시도 뒤 일시 오류", fail(429, "rate_limit_error", "slow down", ""), llm.Transient, maxRetries + 1},
		{"408 은 재시도 뒤 일시 오류", fail(408, "timeout_error", "x", ""), llm.Transient, maxRetries + 1},
		{"409 는 재시도 뒤 일시 오류", fail(409, "conflict_error", "x", ""), llm.Transient, maxRetries + 1},
		{"500 은 재시도 뒤 일시 오류", fail(500, "api_error", "x", ""), llm.Transient, maxRetries + 1},
		{"529 는 재시도 뒤 일시 오류", fail(529, "overloaded_error", "x", ""), llm.Transient, maxRetries + 1},
		{"응답 전의 연결 끊김은 재시도 뒤 일시 오류", func(http.ResponseWriter, *http.Request) { fake.Cut() }, llm.Transient, maxRetries + 1},
		{"스트림 중간의 연결 끊김은 일시 오류", midway(func(http.ResponseWriter) { fake.Cut() }), llm.Transient, 1},
		{"message_stop 없이 끝난 스트림은 일시 오류", midway(func(http.ResponseWriter) {}), llm.Transient, 1},
		{"스트림 중간의 overloaded 는 일시 오류", midway(func(w http.ResponseWriter) {
			fake.StreamFail(w, fake.Failure{Type: "overloaded_error", Message: "busy"})
		}), llm.Transient, 1},

		{"401 은 인증 실패", fail(401, "authentication_error", "invalid x-api-key", ""), llm.LoggedOut, 1},
		{"403 은 인증 실패", fail(403, "permission_error", "no", ""), llm.LoggedOut, 1},
		{"그 밖의 400 은 작업 실패", fail(400, "invalid_request_error", "schema is bad", ""), llm.TaskFailed, 1},
		{"404 는 작업 실패", fail(404, "not_found_error", "model: nope", ""), llm.TaskFailed, 1},
		{"413 은 작업 실패", fail(413, "request_too_large", "x", ""), llm.TaskFailed, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var calls atomic.Int32
			got, _ := run(t, api.JobRequest{Model: "haiku", Prompt: "p"}, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				// 본문을 읽지 않고 끊으면 클라이언트가 쓰기 오류를 볼 수 있음.
				io.Copy(io.Discard, r.Body)
				tt.reply(w, r)
			})
			if got.Verdict != tt.verdict || calls.Load() != tt.calls {
				t.Errorf("verdict = %s (%s), calls = %d; want %s, %d", got.Verdict, got.Reason, calls.Load(), tt.verdict, tt.calls)
			}
		})
	}
}

func TestRunEchoedRequestIsNotExhaustion(t *testing.T) {
	const phrase = "Credit balance is too low"
	tests := []struct {
		name   string
		req    api.JobRequest
		status int
		reply  string
		want   llm.Verdict
	}{
		{"되돌아온 모델 이름은 소진이 아님", api.JobRequest{Model: phrase, Prompt: "p"}, 404, "model: " + phrase, llm.TaskFailed},
		{"되돌아온 schema 는 소진이 아님", api.JobRequest{Model: "haiku", Prompt: "p", JSONSchema: json.RawMessage(`{"` + phrase + `":1}`)},
			400, "schema: unknown keyword " + phrase, llm.TaskFailed},
		{"프롬프트에 같은 문구가 있어도 소진은 소진", api.JobRequest{Model: "haiku", Prompt: phrase}, 400, "Your " + phrase, llm.RateLimited},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, _ := run(t, tt.req, func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body)
				fake.Fail(w, fake.Failure{Status: tt.status, Type: "invalid_request_error", Message: tt.reply})
			})
			if got.Verdict != tt.want {
				t.Errorf("verdict = %s (%s), want %s", got.Verdict, got.Reason, tt.want)
			}
		})
	}
}

func TestRunRequest(t *testing.T) {
	// SDK 가 읽는 이름의 환경 변수는 무시.
	t.Setenv("ANTHROPIC_API_KEY", "env-key")
	t.Setenv("ANTHROPIC_AUTH_TOKEN", "env-token")
	t.Setenv("ANTHROPIC_BASE_URL", "http://127.0.0.1:1")
	t.Setenv("ANTHROPIC_CUSTOM_HEADERS", "X-From-Env: 1")
	tests := []struct {
		name string
		req  api.JobRequest
		want string
	}{
		{"haiku 별칭", api.JobRequest{Model: "haiku", Prompt: "p"},
			`{"max_tokens":128000,"messages":[{"content":[{"text":"p","type":"text"}],"role":"user"}],"model":"claude-haiku-5-5","stream":true}`},
		{"sonnet 별칭과 system", api.JobRequest{Model: "sonnet", System: "s", Prompt: "p"},
			`{"max_tokens":128000,"messages":[{"content":[{"text":"p","type":"text"}],"role":"user"}],"model":"claude-sonnet-5-6","stream":true,"system":[{"text":"s","type":"text"}]}`},
		{"opus 별칭", api.JobRequest{Model: "opus", Prompt: "/p"},
			`{"max_tokens":128000,"messages":[{"content":[{"text":"/p","type":"text"}],"role":"user"}],"model":"claude-opus-5-6","stream":true}`},
		{"fable 별칭", api.JobRequest{Model: "fable", Prompt: "p"},
			`{"max_tokens":128000,"messages":[{"content":[{"text":"p","type":"text"}],"role":"user"}],"model":"claude-fable-5-2","stream":true}`},
		{"그 밖의 이름은 그대로이고 max_tokens 는 64K", api.JobRequest{Model: "claude-haiku-4-5", Prompt: "p"},
			`{"max_tokens":64000,"messages":[{"content":[{"text":"p","type":"text"}],"role":"user"}],"model":"claude-haiku-4-5","stream":true}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var body []byte
			var header http.Header
			got, _ := run(t, tt.req, func(w http.ResponseWriter, r *http.Request) {
				body, _ = io.ReadAll(r.Body)
				header = r.Header
				fake.Reply(w, "ok")
			})
			if got.Verdict != llm.Succeeded {
				t.Fatalf("%s: %s", got.Verdict, got.Reason)
			}
			var v map[string]any
			json.Unmarshal(body, &v)
			sorted, _ := json.Marshal(v)
			if string(sorted) != tt.want {
				t.Errorf("body = %s", sorted)
			}
			credential := header.Get("Authorization") + header.Get("X-Api-Key")
			if !strings.Contains(credential, key) || strings.Contains(credential, "env-") || header.Get("X-From-Env") != "" {
				t.Errorf("header = %v", header)
			}
		})
	}
}

func TestRunOutput(t *testing.T) {
	const schema = `{"type":"object","properties":{"z":{"type":"string"},"a":{"type":"string"}},"required":["z"]}`
	tests := []struct {
		name       string
		schema     string
		chunks     []string
		output     string
		structured string
		forwarded  []string
		verdict    llm.Verdict
	}{
		{"조각을 전달하고 이은 글이 결과", "", []string{"안녕", " 세상"}, "안녕 세상", "", []string{"안녕", " 세상"}, llm.Succeeded},
		{"json_schema 는 조각 없이 result 와 structured_output 이 같은 JSON", schema, []string{`{"z":`, `"1"}`}, `{"z":"1"}`, `{"z":"1"}`, nil, llm.Succeeded},
		{"json_schema 의 답이 JSON 이 아니면 일시 오류", schema, []string{"no"}, "", "", nil, llm.Transient},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var body []byte
			got, chunks := run(t, api.JobRequest{Model: "m", Prompt: "p", JSONSchema: json.RawMessage(tt.schema)},
				func(w http.ResponseWriter, r *http.Request) {
					body, _ = io.ReadAll(r.Body)
					fake.Reply(w, tt.chunks...)
				})
			if got.Verdict != tt.verdict || got.Output != tt.output || string(got.StructuredOutput) != tt.structured || !slices.Equal(chunks, tt.forwarded) {
				t.Errorf("got %+v, chunks %q", got, chunks)
			}
			if got.InputTokens != 3 || got.OutputTokens != 5 {
				t.Errorf("tokens = %d, %d", got.InputTokens, got.OutputTokens)
			}
			// 속성 순서는 요청 그대로.
			const sent = `"format":{"schema":{"type":"object","properties":{"z":{"type":"string"},"a":{"type":"string"}},"required":["z"],"additionalProperties":false},"type":"json_schema"}`
			if tt.schema != "" && !strings.Contains(string(body), sent) {
				t.Errorf("body = %s", body)
			}
		})
	}
}

func TestRunHidesKey(t *testing.T) {
	got, _ := run(t, api.JobRequest{Model: "m", Prompt: "p"}, func(w http.ResponseWriter, _ *http.Request) {
		fake.Fail(w, fake.Failure{Status: 400, Type: "invalid_request_error", Message: "bad " + key})
	})
	if strings.Contains(got.Reason, key) || !strings.Contains(got.Reason, "[API 키]") {
		t.Errorf("reason = %q", got.Reason)
	}
}

func TestCloseObjects(t *testing.T) {
	tests := []struct{ name, in, want string }{
		{"객체에 추가", `{"type":"object"}`, `{"type":"object","additionalProperties":false}`},
		{"null 을 겸하는 객체에 추가", `{"type":["object","null"]}`, `{"type":["object","null"],"additionalProperties":false}`},
		{"적힌 값은 유지", `{"type":"object","additionalProperties":true}`, `{"type":"object","additionalProperties":true}`},
		{"객체가 아니면 유지", `{"type":"string","enum":["a"]}`, `{"type":"string","enum":["a"]}`},
		{"속성, 배열, 조합, 정의 안의 객체에 추가",
			`{"properties":{"l":{"type":"array","items":{"type":"object"}},"u":{"anyOf":[{"type":"object"}]}},"$defs":{"d":{"type":"object"}}}`,
			`{"properties":{"l":{"type":"array","items":{"type":"object","additionalProperties":false}},"u":{"anyOf":[{"type":"object","additionalProperties":false}]}},"$defs":{"d":{"type":"object","additionalProperties":false}},"additionalProperties":false}`},
		{"schema 가 아닌 값은 유지", `{"const":{"type":"object"},"default":{"properties":{}}}`, `{"const":{"type":"object"},"default":{"properties":{}}}`},
		{"items 가 목록이어도 유지", `{"items":[{"type":"string"}]}`, `{"items":[{"type":"string"}]}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := closeObjects(json.RawMessage(tt.in)); string(got) != tt.want {
				t.Errorf("got %s", got)
			}
		})
	}
}
