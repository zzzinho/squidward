package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/store"
)

const (
	streamJob = `{"model":"m","prompt":"p","stream":true}`
	asyncJob  = `{"model":"m","prompt":"p"}`
)

// live 는 실제 연결로 스트림을 받는 서버. streams 의 키는 표의 호출자 연결 이름.
type live struct {
	t       *testing.T
	f       fixture
	srv     *httptest.Server
	id      string
	leases  []string
	streams map[string]*sse
}

type sse struct {
	events chan string
	cancel context.CancelFunc
}

func newLive(t *testing.T, opts store.Options, configure func(*http.Server)) *live {
	l := &live{t: t, f: newServerWith(t, opts), streams: map[string]*sse{}}
	l.serve(configure)
	t.Cleanup(func() {
		for _, s := range l.streams {
			s.cancel()
		}
		l.srv.Close()
	})
	return l
}

func (l *live) serve(configure func(*http.Server)) {
	l.srv = httptest.NewUnstartedServer(l.f.h)
	if configure != nil {
		configure(l.srv.Config)
	}
	l.srv.Start()
}

var defaults = store.Options{Lease: time.Minute, TTL: time.Hour, MaxAttempts: 3}

// open 은 SSE 연결. events 의 값은 "이름 data" 이고 연결이 끝나면 닫힘.
func (l *live) open(name, method, path, who, idempotency, body string) {
	l.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, method, l.srv.URL+path, strings.NewReader(body))
	if err != nil {
		l.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+l.f.keys[who])
	req.Header.Set("Idempotency-Key", idempotency)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		l.t.Fatal(err)
	}
	h := resp.Header
	if resp.StatusCode != 200 || h.Get("Content-Type") != "text/event-stream" ||
		h.Get("Cache-Control") != "no-cache" || h.Get("X-Accel-Buffering") != "no" {
		l.t.Fatalf("stream response: %s %v", resp.Status, h)
	}
	s := &sse{events: make(chan string, 100), cancel: cancel}
	l.streams[name] = s
	go func() {
		defer close(s.events)
		defer resp.Body.Close()
		lines := bufio.NewScanner(resp.Body)
		var event string
		for lines.Scan() {
			if e, ok := strings.CutPrefix(lines.Text(), "event: "); ok {
				event = e
			}
			if data, ok := strings.CutPrefix(lines.Text(), "data: "); ok {
				s.events <- event + " " + data
			}
		}
	}()
}

func (l *live) next(name string) (string, bool) {
	l.t.Helper()
	select {
	case e, ok := <-l.streams[name].events:
		return e, ok
	case <-time.After(3 * time.Second):
		l.t.Fatalf("%s: no event", name)
		return "", false
	}
}

// joined 는 첫 이벤트인 job 의 ID 확인. 첫 연결의 작업이 이후 단계의 대상.
func (l *live) joined(name string) {
	l.t.Helper()
	e, _ := l.next(name)
	data, ok := strings.CutPrefix(e, "job ")
	var created api.Created
	if !ok || json.Unmarshal([]byte(data), &created) != nil {
		l.t.Fatalf("%s: first event = %q", name, e)
	}
	if l.id == "" {
		l.id = created.ID
	}
	if created.ID != l.id {
		l.t.Fatalf("%s: job %s, want %s", name, created.ID, l.id)
	}
}

type act func(*live)

func post(name, key string) act {
	return func(l *live) {
		l.t.Helper()
		l.open(name, "POST", "/v1/jobs", "caller", key, streamJob)
		l.joined(name)
	}
}

// register 는 스트림 연결 없는 등록.
func register(req api.JobRequest) act {
	return func(l *live) {
		id, err := l.f.st.Create(context.Background(), "blog", req, "")
		if err != nil {
			l.t.Fatal(err)
		}
		l.id = id
	}
}

func follow(name string) act {
	return func(l *live) {
		l.t.Helper()
		l.open(name, "GET", "/v1/jobs/"+l.id+"/stream", "second", "", "")
		l.joined(name)
	}
}

func claimKind(query string) act {
	return func(l *live) {
		l.t.Helper()
		code, body := l.f.do("POST", "/v1/worker/claim"+query, "worker", "", "")
		var c api.Claim
		if code != 200 || json.Unmarshal([]byte(body), &c) != nil {
			l.t.Fatalf("claim: %d %s", code, body)
		}
		l.leases = append(l.leases, c.LeaseToken)
	}
}

var claimStream = claimKind("?stream=true")

// send 의 lease 는 몇 번째 claim 의 토큰인지를 지정. have 는 200 응답의 값.
func send(lease, offset int, text string, code, have int) act {
	return func(l *live) {
		l.t.Helper()
		body, err := json.Marshal(api.Chunk{LeaseToken: l.leases[lease], Offset: offset, Text: text})
		if err != nil {
			l.t.Fatal(err)
		}
		got, resp := l.f.do("POST", "/v1/worker/jobs/"+l.id+"/chunk", "worker", "", string(body))
		var ack api.ChunkAck
		json.Unmarshal([]byte(resp), &ack)
		if got != code || ack.Have != have {
			l.t.Fatalf("chunk %q at %d: %d %s, want %d have %d", text, offset, got, resp, code, have)
		}
	}
}

func report(lease int, o api.Outcome, code int) act {
	return func(l *live) {
		l.t.Helper()
		body, err := json.Marshal(api.Finish{LeaseToken: l.leases[lease], Outcome: o})
		if err != nil {
			l.t.Fatal(err)
		}
		if got, resp := l.f.do("POST", "/v1/worker/jobs/"+l.id+"/finish", "worker", "", string(body)); got != code {
			l.t.Fatalf("finish: %d %s, want %d", got, resp, code)
		}
	}
}

func succeed(lease int, result string) act {
	return report(lease, api.Outcome{Kind: api.Success, Result: result}, 204)
}

func see(name string, events ...string) act {
	return func(l *live) {
		l.t.Helper()
		for _, want := range events {
			if got, _ := l.next(name); got != want {
				l.t.Fatalf("%s: event = %q, want %q", name, got, want)
			}
		}
	}
}

func ended(name string) act {
	return func(l *live) {
		l.t.Helper()
		if e, ok := l.next(name); ok {
			l.t.Fatalf("%s: unexpected %q", name, e)
		}
	}
}

// restart 는 같은 DB 로 다시 시작해 메모리의 조각을 잃은 서버.
func restart(l *live) {
	h, err := New(l.f.st, Config{WorkerToken: "worker"}, slog.New(slog.DiscardHandler))
	if err != nil {
		l.t.Fatal(err)
	}
	for _, s := range l.streams {
		s.cancel()
	}
	l.srv.Close()
	l.f.h = h
	l.serve(nil)
}

func delta(text string) string { return fmt.Sprintf(`delta {"text":%q}`, text) }

func done(result string) string {
	return fmt.Sprintf(`done {"status":"succeeded","result":%q,"source":"local"}`, result)
}

const reset = "reset {}"

func TestStream(t *testing.T) {
	retry := report(0, api.Outcome{Kind: api.TransientError, Reason: "why"}, 204)
	tests := []struct {
		name string
		acts []act
	}{
		{"조각은 완료 전에 순서대로 도착하고 이으면 result", []act{
			post("a", ""), claimStream, send(0, 0, "안녕\n", 200, 7), see("a", delta("안녕\n")),
			send(0, 7, "세상", 200, 13), see("a", delta("세상")),
			succeed(0, "안녕\n세상"), see("a", done("안녕\n세상")), ended("a"),
		}},
		{"보내지 못한 끝부분은 done 앞의 delta", []act{
			post("a", ""), claimStream, send(0, 0, "ab", 200, 2), see("a", delta("ab")),
			succeed(0, "abcd"), see("a", delta("cd"), done("abcd")),
		}},
		{"result 가 보낸 글과 다르면 reset 뒤 전체", []act{
			post("a", ""), claimStream, send(0, 0, "ab", 200, 2), see("a", delta("ab")),
			succeed(0, "xy"), see("a", reset, delta("xy"), done("xy")),
		}},
		{"중간에 접속하면 처음부터 받고 모든 연결에 같은 조각", []act{
			post("a", ""), claimStream, send(0, 0, "ab", 200, 2), see("a", delta("ab")),
			send(0, 2, "cd", 200, 4), see("a", delta("cd")),
			follow("b"), see("b", delta("abcd")),
			send(0, 4, "ef", 200, 6), see("a", delta("ef")), see("b", delta("ef")),
			succeed(0, "abcdef"), see("a", done("abcdef")), see("b", done("abcdef")),
		}},
		{"다시 실행하면 reset 뒤 새 시도의 조각", []act{
			post("a", ""), claimStream, send(0, 0, "old", 200, 3), see("a", delta("old")),
			retry, claimStream, send(1, 0, "new", 200, 3), see("a", reset, delta("new")),
			succeed(1, "new"), see("a", done("new")),
		}},
		{"새 시도가 조각 없이 끝나도 앞 조각은 reset", []act{
			post("a", ""), claimStream, send(0, 0, "old", 200, 3), see("a", delta("old")),
			retry, claimStream, succeed(1, "new"), see("a", reset, delta("new"), done("new")),
		}},
		{"재시도를 기다리는 동안 접속하면 끝난 시도의 조각은 없음", []act{
			register(api.JobRequest{Model: "m", Prompt: "p", Stream: true}), claimStream, send(0, 0, "old", 200, 3), retry,
			follow("a"), claimStream, send(1, 0, "new", 200, 3), see("a", delta("new")),
		}},
		{"겹치는 부분은 빼고 건너뛴 조각은 버림", []act{
			post("a", ""), claimStream, send(0, 0, "abc", 200, 3), see("a", delta("abc")),
			send(0, 2, "cde", 200, 5), see("a", delta("de")),
			send(0, 9, "x", 200, 5), send(0, 0, "ab", 200, 5),
			succeed(0, "abcde"), see("a", done("abcde")),
		}},
		{"옛 임대 토큰은 409 이고 새 시도의 조각은 유지", []act{
			register(api.JobRequest{Model: "m", Prompt: "p", Stream: true}), claimStream, retry, claimStream,
			send(1, 0, "new", 200, 3), send(0, 0, "old", 409, 0),
			report(0, api.Outcome{Kind: api.Success, Result: "old"}, 409),
			follow("a"), see("a", delta("new")),
		}},
		{"구독자 없는 동안의 조각도 접속하면 받음", []act{
			register(api.JobRequest{Model: "m", Prompt: "p", Stream: true}), claimStream, send(0, 0, "ab", 200, 2),
			follow("a"), see("a", delta("ab")),
		}},
		{"서버를 다시 시작하면 Have 0 부터 다시 채움", []act{
			register(api.JobRequest{Model: "m", Prompt: "p", Stream: true}), claimStream, send(0, 0, "abc", 200, 3),
			restart, send(0, 3, "def", 200, 0), send(0, 0, "abcdef", 200, 6),
			follow("a"), see("a", delta("abcdef")),
		}},
		{"실패한 작업은 done 에 이유", []act{
			post("a", ""), claimStream, report(0, api.Outcome{Kind: api.TaskError, Reason: "why"}, 204),
			see("a", `done {"status":"failed","reason":"why","source":"local"}`), ended("a"),
		}},
		{"stream 없이 등록한 작업의 스트림", []act{
			register(api.JobRequest{Model: "m", Prompt: "p"}), follow("a"), claimKind(""),
			succeed(0, "r"), see("a", delta("r"), done("r")),
		}},
		{"끝난 작업의 스트림은 result 전체와 done", []act{
			register(api.JobRequest{Model: "m", Prompt: "p"}), claimKind(""), succeed(0, "r"),
			follow("a"), see("a", delta("r"), done("r")), ended("a"),
		}},
		{"structured_output 은 done 에 한 줄로", []act{
			post("a", ""), claimStream,
			report(0, api.Outcome{Kind: api.Success, StructuredOutput: json.RawMessage("{\n \"a\": 1\n}")}, 204),
			see("a", `done {"status":"succeeded","result":"","structured_output":{"a":1},"source":"local"}`),
		}},
		{"같은 멱등 키의 재전송은 같은 작업의 스트림", []act{
			post("a", "k"), claimStream, send(0, 0, "ab", 200, 2), post("b", "k"),
			see("a", delta("ab")), see("b", delta("ab")),
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := newLive(t, defaults, nil)
			for _, a := range tt.acts {
				a(l)
			}
		})
	}
}

func TestStreamConnection(t *testing.T) {
	base, shutdown := context.WithCancel(context.Background())
	defer shutdown()
	tests := []struct {
		name      string
		opts      store.Options
		configure func(*http.Server)
		acts      []act
	}{
		{"ReadTimeout 이 지나도 스트림 유지", defaults,
			func(s *http.Server) { s.ReadTimeout = 100 * time.Millisecond },
			[]act{
				post("a", ""), func(*live) { time.Sleep(400 * time.Millisecond) },
				claimStream, send(0, 0, "ab", 200, 2), see("a", delta("ab")), succeed(0, "ab"), see("a", done("ab")),
			}},
		{"호출자가 끊어도 작업은 계속되고 결과 조회 가능", defaults, nil, []act{
			post("a", ""), claimStream,
			func(l *live) { l.streams["a"].cancel() },
			succeed(0, "r"),
			func(l *live) {
				if _, body := l.f.do("GET", "/v1/jobs/"+l.id, "caller", "", ""); !strings.Contains(body, `"result":"r"`) {
					l.t.Fatal(body)
				}
			},
		}},
		{"DB 에서만 바뀌는 만료도 done", store.Options{Lease: time.Minute, TTL: 300 * time.Millisecond, MaxAttempts: 3}, nil, []act{
			post("a", ""), see("a", `done {"status":"failed","reason":"expired"}`), ended("a"),
		}},
		{"서버 종료는 스트림도 종료", defaults,
			func(s *http.Server) { s.BaseContext = func(net.Listener) context.Context { return base } },
			[]act{post("a", ""), func(*live) { shutdown() }, ended("a")}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := newLive(t, tt.opts, tt.configure)
			for _, a := range tt.acts {
				a(l)
			}
		})
	}
}

// 비동기 작업과 stream 작업은 서로의 claim 에 배정하지 않음.
func TestClaimByStream(t *testing.T) {
	tests := []struct {
		name  string
		job   string
		query string
		code  int
	}{
		{"stream=true 는 stream 작업", streamJob, "?stream=true", 200},
		{"stream=true 는 비동기 작업을 건너뜀", asyncJob, "?stream=true", 204},
		{"인자가 없으면 비동기 작업", asyncJob, "", 200},
		{"인자가 없으면 stream 작업을 건너뜀", streamJob, "", 204},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newServer(t)
			var req api.JobRequest
			if err := json.Unmarshal([]byte(tt.job), &req); err != nil {
				t.Fatal(err)
			}
			if _, err := f.st.Create(context.Background(), "blog", req, ""); err != nil {
				t.Fatal(err)
			}
			code, body := f.do("POST", "/v1/worker/claim"+tt.query, "worker", "", "")
			if code != tt.code || (code == 200) != strings.Contains(body, `"id"`) || strings.Contains(body, `"stream":true`) != (code == 200 && req.Stream) {
				t.Errorf("got %d %s, want %d", code, body, tt.code)
			}
		})
	}
}

// 버퍼의 삭제는 밖에서 관찰할 수 없는 메모리라 relay 를 직접 확인.
func TestRelayReleasesBuffers(t *testing.T) {
	ctx := context.Background()
	// 임대 만료를 기다리는 행에만 짧은 임대. 나머지는 느린 머신에서도 만료되지 않아야 함.
	const short, long = 500 * time.Millisecond, time.Minute
	type env struct {
		st    *store.Store
		r     *relay
		claim *api.Claim
	}
	finish := func(kind api.OutcomeKind) func(*testing.T, env) {
		return func(t *testing.T, e env) {
			if _, err := e.st.Finish(ctx, e.claim.ID, e.claim.LeaseToken, api.Outcome{Kind: kind}); err != nil {
				t.Fatal(err)
			}
			e.r.finish(e.claim.ID, e.claim.LeaseToken)
		}
	}
	tests := []struct {
		name  string
		lease time.Duration
		then  func(*testing.T, env)
		want  int
	}{
		{"실행 중인 시도의 버퍼는 유지", long, func(*testing.T, env) {}, 1},
		{"성공하면 삭제", long, finish(api.Success), 0},
		{"재시도로 끝난 시도도 삭제", long, finish(api.TransientError), 0},
		{"다른 시도의 완료는 지우지 않음", long, func(_ *testing.T, e env) { e.r.finish(e.claim.ID, "old") }, 1},
		{"완료 보고 없이 임대가 끝나면 삭제", short, func(*testing.T, env) { time.Sleep(2 * short) }, 0},
		{"하트비트로 연장된 임대의 버퍼는 유지", short, func(t *testing.T, e env) {
			for range 6 {
				time.Sleep(short / 5)
				if err := e.st.Heartbeat(ctx, e.claim.ID, e.claim.LeaseToken); err != nil {
					t.Fatal(err)
				}
			}
		}, 1},
		{"시도 하나의 상한을 넘는 조각은 거절", long, func(t *testing.T, e env) {
			big := strings.Repeat("a", maxFinishBody)
			if _, err := e.r.add(ctx, e.claim.ID, api.Chunk{LeaseToken: e.claim.LeaseToken, Offset: 1, Text: big}); !errors.Is(err, errResultTooLarge) {
				t.Fatalf("err = %v", err)
			}
		}, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newServerWith(t, store.Options{Lease: tt.lease, TTL: time.Hour, MaxAttempts: 3})
			if _, err := f.st.Create(ctx, "blog", api.JobRequest{Model: "m", Prompt: "p", Stream: true}, ""); err != nil {
				t.Fatal(err)
			}
			claim, _, err := f.st.Claim(ctx, true, "")
			if err != nil || claim == nil {
				t.Fatal(claim, err)
			}
			r := newRelay(f.st)
			if _, err := r.add(ctx, claim.ID, api.Chunk{LeaseToken: claim.LeaseToken, Text: "a"}); err != nil {
				t.Fatal(err)
			}
			tt.then(t, env{f.st, r, claim})
			r.mu.Lock()
			defer r.mu.Unlock()
			if len(r.buffers) != tt.want {
				t.Errorf("buffers = %d, want %d", len(r.buffers), tt.want)
			}
		})
	}
}
