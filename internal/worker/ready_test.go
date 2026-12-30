package worker

import (
	"context"
	"errors"
	"log/slog"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/llm"
	"github.com/zzzinho/squidward/internal/server"
	"github.com/zzzinho/squidward/internal/store"
	"github.com/zzzinho/squidward/internal/store/storetest"
)

// envRunner 는 실행 환경이 사라졌다 돌아오는 실행부. downs 는 남은 Prepare 실패 횟수.
type envRunner struct {
	mu    sync.Mutex
	downs int
	runs  int
	run   func(n int) llm.Result
}

func (r *envRunner) Prepare(context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.downs > 0 {
		r.downs--
		return errors.New("env down")
	}
	return nil
}

func (r *envRunner) Run(context.Context, api.JobRequest, func(string)) llm.Result {
	r.mu.Lock()
	r.runs++
	n := r.runs
	r.mu.Unlock()
	return r.run(n)
}

func (r *envRunner) Describe(context.Context) llm.Info { return llm.Info{} }

// 실행 환경이 없는 동안은 시도 차감 없이 대기하고, 돌아오면 이어서 처리.
func TestRunWaitsForEnvironment(t *testing.T) {
	tests := []struct {
		name string
		// downs 는 시작 때의 Prepare 실패 횟수. lost 는 첫 실행에서 환경이 사라짐.
		downs    int
		lost     bool
		attempts int
	}{
		{name: "시작 때 환경이 없으면 작업을 가져오지 않고 기다림", downs: 2, attempts: 1},
		{name: "실행 중에 알게 되면 반납하고 돌아온 뒤 처리", lost: true, attempts: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st, err := store.Open(storetest.Source(t), store.Options{Lease: time.Minute, TTL: time.Hour, MaxAttempts: 1})
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			handler, err := server.New(st, server.Config{WorkerToken: "w"}, slog.New(slog.DiscardHandler))
			if err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewServer(withoutStreamJobs(handler))
			defer srv.Close()
			id, err := st.Create(context.Background(), "blog", api.JobRequest{Model: "m", Prompt: "p"}, "")
			if err != nil {
				t.Fatal(err)
			}
			ctx, stop := context.WithTimeout(context.Background(), 15*time.Second)
			defer stop()
			runner := &envRunner{downs: tt.downs * int(lanes)}
			runner.run = func(n int) llm.Result {
				if tt.lost && n == 1 {
					runner.mu.Lock()
					runner.downs = int(lanes)
					runner.mu.Unlock()
					return llm.Result{Verdict: llm.NotReady, Reason: "env down"}
				}
				stop()
				return llm.Result{Verdict: llm.Succeeded}
			}
			var blocked []Snapshot
			w, err := New(Config{Server: srv.URL, Token: "w", Heartbeat: time.Hour, Timeout: time.Minute, RateLimitRest: time.Hour,
				Observe: func(s Snapshot) {
					if s.State == api.Blocked {
						blocked = append(blocked, s)
					}
				}}, runner, slog.New(slog.DiscardHandler))
			if err != nil {
				t.Fatal(err)
			}
			if err := w.Run(ctx); err != nil {
				t.Fatalf("Run() = %v", err)
			}
			d, err := st.Detail(context.Background(), id)
			if err != nil {
				t.Fatal(err)
			}
			if d.Status != api.Succeeded || d.Attempts != 0 || len(d.History) != tt.attempts {
				t.Errorf("job = %s, attempts %d, history %d", d.Status, d.Attempts, len(d.History))
			}
			if len(blocked) == 0 || blocked[0].Cause != CauseNotReady || blocked[0].Reason != "env down" {
				t.Errorf("blocked = %+v", blocked)
			}
		})
	}
}
