package server

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/store"
	"github.com/zzzinho/squidward/internal/store/storetest"
)

// fixture 의 keys 는 표의 자리표시자에 대응하는 발급된 키. caller 와 second 는 같은 프로그램.
type fixture struct {
	h    http.Handler
	st   *store.Store
	keys map[string]string
}

func newServer(t *testing.T) fixture {
	return newServerWith(t, store.Options{Lease: time.Minute, TTL: time.Hour, MaxAttempts: 3})
}

func newServerWith(t *testing.T, opts store.Options) fixture {
	st, err := store.Open(storetest.Source(t), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	h, err := New(st, Config{WorkerToken: "worker"}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	f := fixture{h: h, st: st, keys: map[string]string{"worker": "worker", "unknown": "sqw_unknown"}}
	for name, caller := range map[string]api.Caller{"caller": "blog", "second": "blog", "other": "report", "revoked": "blog"} {
		k, err := st.IssueKey(context.Background(), caller)
		if err != nil {
			t.Fatal(err)
		}
		f.keys[name] = k.Secret
		if name == "revoked" {
			if _, err := st.RevokeKey(context.Background(), k.ID); err != nil {
				t.Fatal(err)
			}
		}
	}
	return f
}

// do 의 who 는 keys 의 이름. 빈 값은 Authorization 없음.
func (f fixture) do(method, path, who, idempotency, body string) (int, string) {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if who != "" {
		r.Header.Set("Authorization", "Bearer "+f.keys[who])
	}
	r.Header.Set("Idempotency-Key", idempotency)
	w := httptest.NewRecorder()
	f.h.ServeHTTP(w, r)
	return w.Code, w.Body.String()
}

func TestRequests(t *testing.T) {
	const job = `{"model":"m","prompt":"p"}`
	tests := []struct {
		name   string
		method string
		path   string
		token  string
		key    string
		body   string
		want   int
	}{
		{"호출자의 작업 등록", "POST", "/v1/jobs", "caller", "", job, 202},
		{"워커의 claim 은 작업이 없으면 204", "POST", "/v1/worker/claim", "worker", "", "", 204},
		{"워커 토큰의 ping 은 204", "GET", "/v1/worker/ping", "worker", "", "", 204},
		{"호출자 토큰의 ping 은 거절", "GET", "/v1/worker/ping", "caller", "", "", 401},
		{"토큰이 없으면 거절", "POST", "/v1/jobs", "", "", job, 401},
		{"없는 키는 거절", "POST", "/v1/jobs", "unknown", "", job, 401},
		{"폐기한 키의 등록은 거절", "POST", "/v1/jobs", "revoked", "", job, 401},
		{"폐기한 키의 조회는 거절", "GET", "/v1/jobs/none", "revoked", "", "", 401},
		{"키는 워커 토큰이 아님", "GET", "/v1/worker/ping", "other", "", "", 401},
		{"워커 토큰의 작업 등록은 거절", "POST", "/v1/jobs", "worker", "", job, 401},
		{"호출자 토큰의 claim 은 거절", "POST", "/v1/worker/claim", "caller", "", "", 401},
		{"호출자 토큰의 finish 는 거절", "POST", "/v1/worker/jobs/x/finish", "caller", "", "", 401},
		{"지원하지 않는 옵션은 거절", "POST", "/v1/jobs", "caller", "", `{"model":"m","prompt":"p","temperature":1}`, 400},
		{"빈 프롬프트는 거절", "POST", "/v1/jobs", "caller", "", `{"model":"m","prompt":" "}`, 400},
		{"상한을 넘는 요청은 거절", "POST", "/v1/jobs", "caller", "", `{"model":"m","prompt":"` + strings.Repeat("a", maxRequestBody) + `"}`, 413},
		{"같은 키에 다른 내용은 거절", "POST", "/v1/jobs", "caller", "used", `{"model":"m","prompt":"other"}`, 409},
		{"현재 것이 아닌 임대 토큰의 finish 는 거절", "POST", "/v1/worker/jobs/x/finish", "worker", "", `{"lease_token":"old","outcome":{"kind":"success"}}`, 409},
		{"없는 작업 조회는 404", "GET", "/v1/jobs/none", "caller", "", "", 404},
		{"없는 작업의 스트림은 404", "GET", "/v1/jobs/none/stream", "caller", "", "", 404},
		{"키 없는 stream 등록은 거절", "POST", "/v1/jobs", "", "", `{"model":"m","prompt":"p","stream":true}`, 401},
		{"같은 키에 stream 만 다른 요청은 거절", "POST", "/v1/jobs", "caller", "used", `{"model":"m","prompt":"p","stream":true}`, 409},
		{"호출자 토큰의 chunk 는 거절", "POST", "/v1/worker/jobs/x/chunk", "caller", "", "", 401},
		{"음수 offset 의 chunk 는 거절", "POST", "/v1/worker/jobs/x/chunk", "worker", "", `{"lease_token":"t","offset":-1,"text":"a"}`, 400},
		{"없는 작업의 chunk 는 409", "POST", "/v1/worker/jobs/x/chunk", "worker", "", `{"lease_token":"t","offset":0,"text":"a"}`, 409},
		{"두 번째 호출자의 토큰으로 등록", "POST", "/v1/jobs", "other", "", job, 202},
		{"다른 호출자가 쓴 멱등 키와 다른 내용은 새 작업", "POST", "/v1/jobs", "other", "used", `{"model":"m","prompt":"other"}`, 202},
		{"NUL 이 든 prompt 는 거절", "POST", "/v1/jobs", "caller", "", `{"model":"m","prompt":"a\u0000b"}`, 400},
		{"NUL 이 든 system 은 거절", "POST", "/v1/jobs", "caller", "", `{"model":"m","system":"\u0000","prompt":"p"}`, 400},
		{"NUL 이 든 멱등 키는 거절", "POST", "/v1/jobs", "caller", "a\x00b", job, 400},
		{"UTF-8 이 아닌 prompt 는 거절", "POST", "/v1/jobs", "caller", "", "{\"model\":\"m\",\"prompt\":\"a\xff\"}", 400},
		{"UTF-8 이 아닌 json_schema 는 거절", "POST", "/v1/jobs", "caller", "", "{\"model\":\"m\",\"prompt\":\"p\",\"json_schema\":{\"title\":\"\xff\"}}", 400},
		{"UTF-8 이 아닌 멱등 키는 거절", "POST", "/v1/jobs", "caller", "a\xff", job, 400},
		{"NUL 이 든 작업 ID 의 조회는 404", "GET", "/v1/jobs/%00", "caller", "", "", 404},
		{"UTF-8 이 아닌 작업 ID 의 스트림은 404", "GET", "/v1/jobs/%ff/stream", "caller", "", "", 404},
		{"NUL 이 든 작업 ID 와 임대 토큰의 finish 는 409", "POST", "/v1/worker/jobs/%00/finish", "worker", "", `{"lease_token":"\u0000","outcome":{"kind":"success"}}`, 409},
		{"NUL 이 든 임대 토큰의 heartbeat 는 409", "POST", "/v1/worker/jobs/x/heartbeat", "worker", "", `{"lease_token":"\u0000"}`, 409},
		{"NUL 이 든 워커 보고는 저장", "POST", "/v1/worker/status", "worker", "", `{"id":"w\u0000","name":"\u0000","version":"v","state":"idle","reason":"\u0000"}`, 204},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newServer(t)
			if tt.key != "" {
				// used 키는 blog 가 먼저 사용.
				f.do("POST", "/v1/jobs", "caller", tt.key, job)
			}
			if got, _ := f.do(tt.method, tt.path, tt.token, tt.key, tt.body); got != tt.want {
				t.Errorf("status = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestNewRequiresWorkerToken(t *testing.T) {
	tests := []struct {
		name    string
		cfg     Config
		wantErr bool
	}{
		{"키가 없어도 워커 토큰만으로 시작", Config{WorkerToken: "w"}, false},
		{"워커 토큰 없음", Config{}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := New(nil, tt.cfg, slog.New(slog.DiscardHandler))
			if (err != nil) != tt.wantErr {
				t.Errorf("err = %v", err)
			}
		})
	}
}

// 실패한 키 확인은 틀린 키가 아닌 서버 오류.
func TestDatabaseFailureIsNotUnauthorized(t *testing.T) {
	tests := []struct {
		name   string
		closed bool
		want   int
	}{
		{"DB 가 정상이면 없는 키는 401", false, 401},
		{"DB 오류는 500", true, 500},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newServer(t)
			if tt.closed {
				f.st.Close()
			}
			if code, body := f.do("GET", "/v1/jobs/none", "unknown", "", ""); code != tt.want {
				t.Errorf("got %d %s, want %d", code, body, tt.want)
			}
		})
	}
}

// 같은 이름의 키는 작업과 멱등 키를 공유. 키를 폐기해도 남은 키로 이어서 사용.
func TestKeysOfOneCallerShareJobs(t *testing.T) {
	const job = `{"model":"m","prompt":"p"}`
	f := newServer(t)
	_, created := f.do("POST", "/v1/jobs", "caller", "shared", job)
	var first api.Created
	if err := json.Unmarshal([]byte(created), &first); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		who  string
		key  string
		body string
		path string
		want string
	}{
		{"두 번째 키의 조회", "second", "", "", "/v1/jobs/" + first.ID, `"status":"queued"`},
		{"두 번째 키의 같은 멱등 키는 같은 작업", "second", "shared", job, "/v1/jobs", first.ID},
		{"두 번째 키의 같은 멱등 키와 다른 내용은 충돌", "second", "shared", `{"model":"m","prompt":"x"}`, "/v1/jobs", "different content"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			method := "GET"
			if tt.body != "" {
				method = "POST"
			}
			if code, body := f.do(method, tt.path, tt.who, tt.key, tt.body); !strings.Contains(body, tt.want) {
				t.Errorf("got %d %s, want %q", code, body, tt.want)
			}
		})
	}
}

// 다른 호출자의 작업은 long poll 중에도 없는 작업과 상태 코드와 본문까지 같음.
func TestOtherCallersJobLooksMissing(t *testing.T) {
	f := newServer(t)
	do := func(method, path, who, body string) (int, string) { return f.do(method, path, who, "", body) }
	_, created := do("POST", "/v1/jobs", "caller", `{"model":"m","prompt":"p"}`)
	var job api.Created
	if err := json.Unmarshal([]byte(created), &job); err != nil {
		t.Fatal(err)
	}
	missingCode, missing := do("GET", "/v1/jobs/none", "other", "")
	tests := []struct {
		name  string
		token string
		path  string
		code  int
	}{
		{"등록한 호출자는 조회 가능", "caller", "/v1/jobs/" + job.ID, 200},
		{"다른 호출자는 404", "other", "/v1/jobs/" + job.ID, 404},
		{"다른 호출자의 스트림도 404", "other", "/v1/jobs/" + job.ID + "/stream", 404},
		{"다른 호출자의 long poll 은 기다리지 않고 404", "other", "/v1/jobs/" + job.ID + "?wait=30", 404},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			start := time.Now()
			code, body := do("GET", tt.path, tt.token, "")
			if code != tt.code || time.Since(start) > 5*time.Second {
				t.Fatalf("got %d %s after %s", code, body, time.Since(start))
			}
			if tt.code == 404 && (code != missingCode || body != missing) {
				t.Errorf("distinguishable from a missing job: %d %q, want %d %q", code, body, missingCode, missing)
			}
		})
	}
}
