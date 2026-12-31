package store

import (
	"context"
	"testing"
	"time"

	"github.com/zzzinho/squidward/internal/api"
)

func claimAPI(h *harness) {
	c, _, err := h.s.ClaimAPI(context.Background(), false)
	if err != nil || c == nil {
		h.t.Fatalf("claim: %v, %v", c, err)
	}
	h.leases = append(h.leases, c.LeaseToken)
}

func cancelJob(h *harness) {
	if _, err := h.s.Cancel(context.Background(), h.id); err != nil {
		h.t.Fatal(err)
	}
}

func TestJobSource(t *testing.T) {
	const lease = 2 * time.Minute
	tests := []struct {
		name  string
		steps []step
		want  api.Source
	}{
		{"API 가 끝낸 작업", []step{claimAPI, advance(time.Second), finish(0, api.Success, nil)}, api.SourceAPI},
		{"워커가 끝낸 작업", []step{claim, finish(0, api.Success, nil)}, api.SourceLocal},
		{"API 가 반납하고 워커가 끝낸 작업", []step{claimAPI, finish(0, api.WorkerError, nil), advance(time.Second), claim, finish(1, api.TaskError, nil)}, api.SourceLocal},
		{"실행 중인 작업은 빈 값", []step{claimAPI}, ""},
		{"반납해 대기 중인 작업은 빈 값", []step{claimAPI, finish(0, api.WorkerError, nil)}, ""},
		{"임대 만료로 소진한 작업은 마지막 시도", []step{claim, advance(lease), claim, advance(lease), claimAPI, advance(lease)}, api.SourceAPI},
		{"취소한 작업은 빈 값", []step{claimAPI, finish(0, api.TransientError, nil), advance(time.Second), cancelJob}, ""},
		{"반납 뒤 만료된 작업은 빈 값", []step{claimAPI, finish(0, api.WorkerError, nil), advance(24 * time.Hour)}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			for _, s := range tt.steps {
				s(h)
			}
			job, err := h.s.Get(context.Background(), blog, h.id)
			if err != nil || job.Source != tt.want {
				t.Errorf("source = %q (%+v, %v), want %q", job.Source, job, err, tt.want)
			}
		})
	}
}
