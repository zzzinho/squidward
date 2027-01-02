package worker

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/llm"
)

// fakeServer 는 stream 을 구분해 배정하고 조각을 이어 붙이는 가짜 서버.
type fakeServer struct {
	url string
	// stream, async 는 배정할 작업. claim 은 작업이 없으면 잠시 뒤 204.
	stream, async chan api.Claim
	// chunk 가 0 이 아닌 상태 코드를 반환하면 그 조각은 받지 않음.
	chunk func(r *http.Request, c api.Chunk) int
	// longPoll 이 참이면 stream claim 은 작업이 생길 때까지 대기.
	longPoll bool
	// finishing 은 finish 에 응답하기 전에 호출.
	finishing func(id string)

	mu       sync.Mutex
	held     string
	claims   int
	finished map[string]api.Outcome
	// heldAtFinish 는 finish 를 받은 시점까지 이어 가진 조각.
	heldAtFinish string
	status       api.WorkerStatus
}

func newFakeServer(t *testing.T) *fakeServer {
	f := &fakeServer{stream: make(chan api.Claim, 4), async: make(chan api.Claim, 4), finished: map[string]api.Outcome{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/worker/claim", func(rw http.ResponseWriter, r *http.Request) {
		queue := f.async
		wait := time.After(20 * time.Millisecond)
		if r.URL.Query().Get("stream") == "true" {
			queue = f.stream
			if f.longPoll {
				wait = nil
			}
		}
		f.mu.Lock()
		f.claims++
		f.mu.Unlock()
		select {
		case claim := <-queue:
			json.NewEncoder(rw).Encode(claim)
		case <-wait:
			rw.WriteHeader(http.StatusNoContent)
		case <-r.Context().Done():
		}
	})
	mux.HandleFunc("POST /v1/worker/jobs/{id}/chunk", func(rw http.ResponseWriter, r *http.Request) {
		var c api.Chunk
		json.NewDecoder(r.Body).Decode(&c)
		if f.chunk != nil {
			if code := f.chunk(r, c); code != 0 {
				rw.WriteHeader(code)
				return
			}
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if c.Offset <= len(f.held) {
			f.held = f.held[:c.Offset] + c.Text
		}
		json.NewEncoder(rw).Encode(api.ChunkAck{Have: len(f.held)})
	})
	mux.HandleFunc("POST /v1/worker/jobs/{id}/finish", func(rw http.ResponseWriter, r *http.Request) {
		var body api.Finish
		json.NewDecoder(r.Body).Decode(&body)
		if f.finishing != nil {
			f.finishing(r.PathValue("id"))
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		f.finished[r.PathValue("id")] = body.Outcome
		f.heldAtFinish = f.held
		rw.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v1/worker/status", func(rw http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.status = api.WorkerStatus{}
		json.NewDecoder(r.Body).Decode(&f.status)
		rw.WriteHeader(http.StatusNoContent)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	f.url = srv.URL
	return f
}

func (f *fakeServer) text() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.held
}

func (f *fakeServer) outcome(id string) (api.Outcome, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	o, ok := f.finished[id]
	return o, ok
}

func streamJob(id string) api.Claim {
	return api.Claim{ID: id, LeaseToken: "l", Request: api.JobRequest{Model: "m", Prompt: "p", Stream: true}}
}

func asyncJob(id string) api.Claim {
	return api.Claim{ID: id, LeaseToken: "l", Request: api.JobRequest{Model: "m", Prompt: "p"}}
}

type jobRunner func(ctx context.Context, req api.JobRequest, chunk func(string)) llm.Result

func (f jobRunner) Run(ctx context.Context, req api.JobRequest, chunk func(string)) llm.Result {
	return f(ctx, req, chunk)
}

func (jobRunner) Prepare(context.Context) error { return nil }

func (f jobRunner) Describe(context.Context) llm.Info { return llm.Info{} }

// start 는 워커를 실행하고 종료를 기다리는 함수를 반환.
func start(t *testing.T, cfg Config, runner llm.Runner) (stop context.CancelFunc, wait func() error) {
	t.Helper()
	cfg.Token, cfg.Heartbeat, cfg.Timeout = "w", time.Hour, time.Minute
	if cfg.RateLimitRest == 0 {
		cfg.RateLimitRest = time.Hour
	}
	w, err := New(cfg, runner, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	wait = sync.OnceValue(func() error { return <-done })
	t.Cleanup(func() { stop(); wait() })
	return stop, wait
}

func eventually(t *testing.T, what string, ok func() bool) bool {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Error("시간 안에 일어나지 않음: " + what)
			return false
		}
	}
	return true
}

// 두 작업이 서로의 시작을 기다려 동시에 돌지 않으면 끝나지 않음.
func TestLanesRunTogether(t *testing.T) {
	f := newFakeServer(t)
	f.async <- asyncJob("a")
	f.stream <- streamJob("s")
	var mu sync.Mutex
	var both Snapshot
	var started sync.WaitGroup
	started.Add(2)
	release := make(chan struct{})
	start(t, Config{Server: f.url, Observe: func(s Snapshot) {
		mu.Lock()
		defer mu.Unlock()
		if s.JobID != "" && s.StreamJobID != "" {
			both = s
		}
	}}, jobRunner(func(ctx context.Context, req api.JobRequest, _ func(string)) llm.Result {
		started.Done()
		if req.Stream {
			select {
			case <-release:
			case <-ctx.Done():
			}
		} else {
			started.Wait()
		}
		return llm.Result{Verdict: llm.Succeeded}
	}))
	eventually(t, "비동기 작업 finish", func() bool { _, ok := f.outcome("a"); return ok })
	// 한쪽이 끝나도 남은 작업이 있으면 running.
	eventually(t, "running 보고", func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.status.State == api.Busy
	})
	close(release)
	eventually(t, "idle 보고", func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.status.State == api.Idle
	})
	mu.Lock()
	defer mu.Unlock()
	if both.JobID != "a" || both.StreamJobID != "s" || both.State != api.Busy {
		t.Errorf("snapshot = %+v", both)
	}
}

func TestRateLimitRestsBothLanes(t *testing.T) {
	tests := []struct {
		name string
		// inFlight 면 휴식 전에 보낸 stream claim 이 휴식 중에 작업을 받음.
		inFlight bool
		rest     time.Duration
		// outcome 은 휴식 시작 뒤에 등록한 stream 작업의 보고. 빈 값은 보고 없음.
		outcome api.OutcomeKind
	}{
		{name: "휴식 중에는 새 작업을 가져오지 않음", rest: time.Hour},
		{name: "휴식 전에 보낸 claim 의 작업은 실행 없이 반납", inFlight: true, rest: time.Hour, outcome: api.WorkerError},
		{name: "휴식이 끝나면 다시 가져옴", rest: 300 * time.Millisecond, outcome: api.Success},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFakeServer(t)
			f.longPoll = tt.inFlight
			f.async <- asyncJob("a")
			var ran sync.Map
			start(t, Config{Server: f.url, RateLimitRest: tt.rest}, jobRunner(func(_ context.Context, req api.JobRequest, _ func(string)) llm.Result {
				if req.Stream {
					ran.Store("s", true)
					return llm.Result{Verdict: llm.Succeeded}
				}
				return llm.Result{Verdict: llm.RateLimited, Reason: "429"}
			}))
			eventually(t, "휴식 보고", func() bool {
				f.mu.Lock()
				defer f.mu.Unlock()
				return f.status.State == api.Resting && f.status.Reason == "429" && f.status.Until != nil
			})
			// 휴식 전에 보낸 claim 이 끝날 시간.
			time.Sleep(50 * time.Millisecond)
			f.stream <- streamJob("s")
			if tt.outcome != "" {
				eventually(t, "stream 작업의 finish", func() bool { _, ok := f.outcome("s"); return ok })
			} else {
				f.mu.Lock()
				before := f.claims
				f.mu.Unlock()
				time.Sleep(200 * time.Millisecond)
				f.mu.Lock()
				after := f.claims
				f.mu.Unlock()
				if after != before {
					t.Errorf("휴식 중 claim %d 회", after-before)
				}
			}
			o, _ := f.outcome("s")
			_, executed := ran.Load("s")
			if o.Kind != tt.outcome || executed != (tt.outcome == api.Success) {
				t.Errorf("outcome = %+v, executed = %v", o, executed)
			}
		})
	}
}

func TestStopReturnsOtherLane(t *testing.T) {
	tests := []struct {
		name   string
		result llm.Result
		cause  Cause
		// reason 은 정지 이유, first 는 정지를 일으킨 작업의 보고.
		reason string
		first  api.Outcome
	}{
		{"로그아웃이면 둘 다 정지", llm.Result{Verdict: llm.LoggedOut, Reason: "logged out"}, CauseLogin,
			"logged out", api.Outcome{Kind: api.WorkerError, Reason: "logged out"}},
		{"실행부 문제면 둘 다 정지", llm.Result{Verdict: llm.Unavailable, Reason: "no claude"}, CauseRunner,
			"no claude", api.Outcome{Kind: api.WorkerError, Reason: "no claude"}},
		{"과금 가능한 성공은 결과를 성공으로 보고한 뒤 둘 다 정지", llm.Result{Verdict: llm.Succeeded, Output: "hi", Billing: "credits on"}, CauseBilling,
			"credits on", api.Outcome{Kind: api.Success, Result: "hi"}},
		{"과금 가능한 일시 오류는 오류를 보고한 뒤 둘 다 정지", llm.Result{Verdict: llm.Transient, Reason: "529", Billing: "credits on"}, CauseBilling,
			"credits on", api.Outcome{Kind: api.TransientError, Reason: "529"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFakeServer(t)
			f.stream <- streamJob("s")
			running := make(chan struct{})
			var last Snapshot
			_, wait := start(t, Config{Server: f.url, Observe: func(s Snapshot) { last = s }},
				jobRunner(func(ctx context.Context, req api.JobRequest, _ func(string)) llm.Result {
					if !req.Stream {
						return tt.result
					}
					close(running)
					<-ctx.Done()
					return llm.Result{Verdict: llm.Transient, Reason: "killed"}
				}))
			<-running
			f.async <- asyncJob("a")
			if err := wait(); err == nil || err.Error() != tt.reason {
				t.Fatalf("Run() = %v", err)
			}
			a, _ := f.outcome("a")
			s, _ := f.outcome("s")
			if a.Kind != tt.first.Kind || a.Reason != tt.first.Reason || a.Result != tt.first.Result || s.Kind != api.WorkerError || s.Reason != "워커 종료" {
				t.Errorf("outcomes = %+v, %+v", a, s)
			}
			if last.State != api.Stopped || last.Cause != tt.cause || last.JobID != "" || last.StreamJobID != "" {
				t.Errorf("snapshot = %+v", last)
			}
		})
	}
}

func TestBillingReturnsClaimDuringReport(t *testing.T) {
	f := newFakeServer(t)
	f.longPoll = true
	// 첫 작업의 보고가 끝나기 전, 이미 보낸 stream claim 이 작업을 받는 상황.
	var recorded atomic.Value
	f.finishing = func(id string) {
		if id != "a" {
			return
		}
		if recorded.Load() != "credits on" {
			t.Errorf("보고할 때 OnBilling = %v", recorded.Load())
		}
		f.stream <- streamJob("s")
		eventually(t, "stream 작업의 finish", func() bool { _, ok := f.outcome("s"); return ok })
	}
	f.async <- asyncJob("a")
	var streamRan atomic.Bool
	_, wait := start(t, Config{Server: f.url, OnBilling: func(reason string) { recorded.Store(reason) }}, jobRunner(func(_ context.Context, req api.JobRequest, _ func(string)) llm.Result {
		if req.Stream {
			streamRan.Store(true)
		}
		return llm.Result{Verdict: llm.Succeeded, Billing: "credits on"}
	}))
	if err := wait(); err == nil || err.Error() != "credits on" {
		t.Fatalf("Run() = %v", err)
	}
	a, _ := f.outcome("a")
	s, _ := f.outcome("s")
	if a.Kind != api.Success || s.Kind != api.WorkerError || s.Reason != "credits on" || streamRan.Load() {
		t.Errorf("outcomes = %+v, %+v, stream ran = %v", a, s, streamRan.Load())
	}
}

func TestSummarize(t *testing.T) {
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	later := now.Add(time.Minute)
	running := [lanes]currentJob{streamLane: {"s", now}}
	limit := rest{later, "429"}
	login := &stopError{CauseLogin, "logged out"}
	tests := []struct {
		name    string
		jobs    [lanes]currentJob
		limit   rest
		blocked string
		stopped *stopError
		state   api.WorkerState
		until   time.Time
		cause   Cause
	}{
		{name: "아무것도 없으면 idle", state: api.Idle},
		{name: "한 통로라도 실행 중이면 running", jobs: running, state: api.Busy},
		{name: "휴식 기한 안이면 resting", limit: limit, state: api.Resting, until: later, cause: CauseRateLimit},
		{name: "휴식 중에 남은 실행은 running 이며 휴식 이유 유지", jobs: running, limit: limit, state: api.Busy, until: later, cause: CauseRateLimit},
		{name: "실행 환경이 없으면 휴식보다 앞서 blocked", limit: limit, blocked: "down", state: api.Blocked, cause: CauseNotReady},
		{name: "실행 환경이 없어도 남은 실행은 running", jobs: running, blocked: "down", state: api.Busy, cause: CauseNotReady},
		{name: "지난 휴식은 무시", limit: rest{now, "429"}, state: api.Idle},
		{name: "정지가 실행과 휴식보다 우선", jobs: running, limit: limit, stopped: login, state: api.Stopped, cause: CauseLogin},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state, until, cause, _ := summarize(now, tt.jobs, tt.limit, tt.blocked, tt.stopped)
			if state != tt.state || !until.Equal(tt.until) || cause != tt.cause {
				t.Errorf("got (%s, %s, %q), want (%s, %s, %q)", state, until, cause, tt.state, tt.until, tt.cause)
			}
		})
	}
}
