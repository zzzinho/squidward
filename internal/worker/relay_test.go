package worker

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/llm"
)

func TestRelay(t *testing.T) {
	// first 는 첫 조각 하나, then 은 그 조각이 서버에 닿은 뒤의 조각.
	tests := []struct {
		name  string
		chunk func() func(*http.Request, api.Chunk) int
		// reset 은 첫 조각 뒤에 서버가 다시 시작해 조각을 잃음.
		reset bool
		// waitFirst 가 거짓이면 조각이 닿지 않는 서버.
		waitFirst bool
		held      string
	}{
		{name: "첫 조각은 실행 중에 닿고 남은 조각은 finish 전에 닿음", waitFirst: true, held: "하나 둘"},
		{name: "서버가 조각을 잃어 Have 가 0 이면 처음부터 다시 전송", reset: true, waitFirst: true, held: "하나 둘"},
		{name: "실패한 전송은 다시 보냄", waitFirst: true, held: "하나 둘", chunk: func() func(*http.Request, api.Chunk) int {
			var n int
			return func(*http.Request, api.Chunk) int {
				if n++; n <= 2 {
					return http.StatusInternalServerError
				}
				return 0
			}
		}},
		{name: "전송이 계속 실패해도 성공으로 보고", chunk: func() func(*http.Request, api.Chunk) int {
			return func(*http.Request, api.Chunk) int { return http.StatusInternalServerError }
		}},
		{name: "전송이 멈춰도 상한 뒤에 성공으로 보고", chunk: func() func(*http.Request, api.Chunk) int {
			return func(r *http.Request, _ api.Chunk) int { <-r.Context().Done(); return http.StatusInternalServerError }
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFakeServer(t)
			if tt.chunk != nil {
				f.chunk = tt.chunk()
			}
			f.stream <- streamJob("j")
			began := time.Now()
			start(t, Config{Server: f.url}, jobRunner(func(_ context.Context, _ api.JobRequest, chunk func(string)) llm.Result {
				chunk("하나 ")
				if tt.waitFirst {
					eventually(t, "첫 조각", func() bool { return f.text() == "하나 " })
				}
				if tt.reset {
					f.mu.Lock()
					f.held = ""
					f.mu.Unlock()
				}
				chunk("둘")
				// finish 전 전송은 한 번이라 처음부터 다시 채우는 것은 실행 중에 확인.
				if tt.reset {
					eventually(t, "재전송", func() bool { return f.text() == "하나 둘" })
				}
				return llm.Result{Verdict: llm.Succeeded, Output: "하나 둘"}
			}))
			eventually(t, "finish", func() bool { _, ok := f.outcome("j"); return ok })
			o, _ := f.outcome("j")
			f.mu.Lock()
			defer f.mu.Unlock()
			if o.Kind != api.Success || o.Result != "하나 둘" || f.heldAtFinish != tt.held {
				t.Errorf("outcome = %+v, held = %q, want %q", o, f.heldAtFinish, tt.held)
			}
			if elapsed := time.Since(began); elapsed > flushTimeout+2*time.Second {
				t.Errorf("finish 까지 %s", elapsed)
			}
		})
	}
}

func TestRelayLeaseLost(t *testing.T) {
	f := newFakeServer(t)
	f.chunk = func(*http.Request, api.Chunk) int { return http.StatusConflict }
	f.stream <- streamJob("j")
	ended := make(chan error, 1)
	start(t, Config{Server: f.url}, jobRunner(func(ctx context.Context, _ api.JobRequest, chunk func(string)) llm.Result {
		chunk("a")
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
		ended <- context.Cause(ctx)
		return llm.Result{Verdict: llm.Transient}
	}))
	if err := <-ended; err == nil || !strings.Contains(err.Error(), "lease lost") {
		t.Errorf("cause = %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	if o, ok := f.outcome("j"); ok {
		t.Errorf("임대를 잃은 작업의 finish = %+v", o)
	}
}
