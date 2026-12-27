package worker

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/workerapi"
)

const (
	chunkInterval = 100 * time.Millisecond
	chunkTimeout  = 10 * time.Second
	// chunkRetry 는 실패한 전송의 재시도 간격.
	chunkRetry = time.Second
	// flushTimeout 은 finish 를 늦출 수 있는 상한. 못 보낸 조각은 서버가 finish 의 결과로 채움.
	flushTimeout = 2 * time.Second
)

// relay 는 stream 작업의 조각을 모아 서버에 전달.
type relay struct {
	mu sync.Mutex
	// text 는 이번 시도의 전체 글. 서버가 잃으면 처음부터 다시 보내므로 버리지 않음.
	text  strings.Builder
	grown chan struct{}
}

// add 는 전송을 기다리지 않음. claude 출력 읽기를 막지 않기 위함.
func (r *relay) add(text string) {
	r.mu.Lock()
	r.text.WriteString(text)
	r.mu.Unlock()
	select {
	case r.grown <- struct{}{}:
	default:
	}
}

func (r *relay) all() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.text.String()
}

// startRelay 의 stop 은 남은 조각을 한 번 보내고 전송 고루틴이 끝날 때까지 대기.
func (w *Worker) startRelay(ctx context.Context, claim *api.Claim, cancelRun context.CancelCauseFunc, log *slog.Logger) (add func(string), stop func()) {
	r := &relay{grown: make(chan struct{}, 1)}
	ctx, cancel := context.WithCancel(ctx)
	finished, exited := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(exited)
		w.send(ctx, finished, r, claim, cancelRun, log)
	}()
	return r.add, func() {
		close(finished)
		timer := time.AfterFunc(flushTimeout, cancel)
		defer timer.Stop()
		<-exited
		cancel()
	}
}

func (w *Worker) send(ctx context.Context, finished <-chan struct{}, r *relay, claim *api.Claim, cancelRun context.CancelCauseFunc, log *slog.Logger) {
	have, failed := 0, false
	interval := chunkInterval
	// post 는 임대를 잃었으면 false, pending 은 서버에 없는 글이 남았다는 표시.
	post := func() (pending, ok bool) {
		text := r.all()
		if have >= len(text) {
			return false, true
		}
		reqCtx, cancel := context.WithTimeout(ctx, chunkTimeout)
		defer cancel()
		var ack api.ChunkAck
		_, err := w.post(reqCtx, "/v1/worker/jobs/"+claim.ID+"/chunk",
			api.Chunk{LeaseToken: claim.LeaseToken, Offset: have, Text: text[have:]}, &ack)
		switch {
		case errors.Is(err, workerapi.ErrLeaseLost):
			cancelRun(workerapi.ErrLeaseLost)
			return false, false
		case err != nil:
			// 재시도마다 남기지 않고 작업마다 한 번.
			if !failed && ctx.Err() == nil {
				failed = true
				log.Warn("chunk send failed", "error", err)
			}
			interval = chunkRetry
			return true, true
		}
		interval = chunkInterval
		have = max(0, min(ack.Have, len(text)))
		return have < len(text), true
	}

	pending := false
	grown := r.grown
	// pause 동안에는 grown 을 받지 않아 전송 간격을 지킴.
	var pause <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-finished:
			post()
			return
		case <-pause:
			pause, grown = nil, r.grown
			if !pending {
				continue
			}
		case <-grown:
		}
		var ok bool
		if pending, ok = post(); !ok {
			return
		}
		pause, grown = time.After(interval), nil
	}
}
