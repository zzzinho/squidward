package server

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/llm"
	"github.com/zzzinho/squidward/internal/store"
)

// apiTimeout 은 작업 하나의 실행 상한. 워커의 --timeout 기본값과 같음.
const apiTimeout = 10 * time.Minute

// Run 은 API 처리의 상태를 기록하고 큐의 작업을 API 로 처리. ctx 가 끝나면 하던 작업을 시도 차감 없이 반납하고 반환.
// API 가 없으면 미설정을 기록하고 바로 반환.
func (s *Server) Run(ctx context.Context) {
	s.publish(ctx)
	if s.upstream == nil {
		return
	}
	var wg sync.WaitGroup
	// 상한을 stream 별로 두어 비동기 작업이 밀려도 스트리밍이 바로 시작.
	for _, stream := range []bool{true, false} {
		wg.Go(func() { s.consume(ctx, stream) })
	}
	wg.Wait()
}

func (s *Server) consume(ctx context.Context, stream bool) {
	var wg sync.WaitGroup
	defer wg.Wait()
	// 배정이 끝났음을 알림. 종료 중의 반납은 이 뒤라야 진행 중인 claim 이 다시 가져가지 않음.
	stopped := make(chan struct{})
	defer close(stopped)
	slots := make(chan struct{}, s.concurrency)
	for {
		select {
		case slots <- struct{}{}:
		default:
			s.upstream.setFull(stream, true)
			select {
			case <-ctx.Done():
				return
			case slots <- struct{}{}:
			}
			s.upstream.setFull(stream, false)
		}
		// 빈 자리와 종료가 동시에 준비되면 select 가 자리를 고를 수 있음.
		if ctx.Err() != nil {
			return
		}
		s.upstream.gate.RLock()
		probe, ok := s.upstream.admit()
		if ok {
			// 종료 중에 취소된 claim 이 임대만 남기지 않도록 취소되지 않는 ctx.
			claim, state, err := s.store.ClaimAPI(context.WithoutCancel(ctx), stream)
			if claim != nil {
				s.upstream.claimed(probe)
				s.upstream.gate.RUnlock()
				s.log.Info("job claimed", "job", claim.ID, "caller", state.Caller, "model", state.Model, "stream", stream,
					"attempts", state.Attempts, "source", api.SourceAPI)
				wg.Go(func() {
					defer func() { <-slots }()
					s.execute(ctx, claim, probe, stopped)
				})
				continue
			}
			s.upstream.abandon(probe)
			if err != nil {
				s.log.Error("claim failed", "error", err)
			}
		}
		s.upstream.gate.RUnlock()
		<-slots
		select {
		case <-ctx.Done():
			return
		case <-s.wake[stream]:
		case <-time.After(pollInterval):
		}
	}
}

// execute 는 임대한 작업 하나를 실행하고 워커의 보고와 같은 규칙으로 끝냄.
func (s *Server) execute(ctx context.Context, claim *api.Claim, probe bool, stopped <-chan struct{}) {
	// 종료 중에도 반납을 마칠 때까지 DB 접근 유지.
	keep := context.WithoutCancel(ctx)
	runCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	beating, stopBeating := context.WithCancel(keep)
	beaten := make(chan struct{})
	go func() {
		defer close(beaten)
		s.beat(beating, claim, cancel)
	}()

	var chunk func(string)
	if claim.Request.Stream {
		offset := 0
		chunk = func(text string) {
			_, err := s.relay.add(keep, claim.ID, api.Chunk{LeaseToken: claim.LeaseToken, Offset: offset, Text: text})
			if errors.Is(err, store.ErrLeaseLost) {
				cancel(err)
			}
			offset += len(text)
		}
	}
	timed, stop := context.WithTimeout(runCtx, apiTimeout)
	result := s.api.Run(timed, claim.Request, chunk)
	stop()
	stopBeating()
	<-beaten

	outcome := api.Outcome{Kind: api.TransientError, Reason: result.Reason}
	switch result.Verdict {
	case llm.Succeeded:
		outcome = api.Outcome{Kind: api.Success, Result: result.Output, StructuredOutput: result.StructuredOutput}
	case llm.TaskFailed, llm.LoggedOut:
		outcome.Kind = api.TaskError
	case llm.RateLimited:
		outcome = api.Outcome{Kind: api.WorkerError, Reason: "API 크레딧 또는 지출 상한 소진"}
	}
	verdict := result.Verdict
	if ctx.Err() != nil && verdict != llm.Succeeded {
		// 중단한 실행의 결과는 API 의 상태를 알려 주지 않음.
		verdict, outcome = llm.Transient, api.Outcome{Kind: api.WorkerError, Reason: "서버 종료"}
	}
	outcome.InputTokens, outcome.OutputTokens = result.InputTokens, result.OutputTokens

	if s.upstream.done(probe, verdict) {
		if verdict == llm.RateLimited {
			s.log.Warn("api credit exhausted, switching to local workers", "recheck", s.upstream.recheck)
		} else {
			s.log.Info("api available again")
		}
	}
	if verdict == llm.LoggedOut {
		s.log.Warn("api authentication failed: check the API key", "job", claim.ID)
	}
	// 반납한 작업이 보이기 전에 기록.
	s.publish(keep)
	if errors.Is(context.Cause(runCtx), store.ErrLeaseLost) {
		s.log.Warn("lease lost, result discarded", "job", claim.ID)
		return
	}
	if ctx.Err() != nil {
		<-stopped
	}
	state, err := s.store.Finish(keep, claim.ID, claim.LeaseToken, outcome)
	if err != nil {
		s.log.Error("report failed", "job", claim.ID, "error", err)
		return
	}
	s.relay.finish(claim.ID, claim.LeaseToken)
	s.log.Info("job finished", "job", claim.ID, "caller", state.Caller, "model", state.Model, "outcome", outcome.Kind,
		"status", state.Status, "attempts", state.Attempts, "source", api.SourceAPI,
		"input_tokens", outcome.InputTokens, "output_tokens", outcome.OutputTokens)
}

// beat 는 ctx 가 끝날 때까지 임대 연장. 임대를 잃으면 실행 중단.
func (s *Server) beat(ctx context.Context, claim *api.Claim, cancelRun context.CancelCauseFunc) {
	ticker := time.NewTicker(s.store.LeaseDuration() / 4)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		err := s.store.Heartbeat(ctx, claim.ID, claim.LeaseToken)
		if errors.Is(err, store.ErrLeaseLost) {
			cancelRun(err)
			return
		}
		if err != nil && ctx.Err() == nil {
			s.log.Warn("heartbeat failed", "job", claim.ID, "error", err)
		}
	}
}

// publish 는 바뀐 API 처리 상태를 관리자 화면이 읽는 DB 에 기록. 실패해도 작업 처리는 계속하고 다음 결과에서 다시 기록.
func (s *Server) publish(ctx context.Context) {
	s.publishing.Lock()
	defer s.publishing.Unlock()
	var state store.APIState
	if s.upstream != nil {
		state = s.upstream.state()
	}
	if s.published != nil && *s.published == state {
		return
	}
	if err := s.store.SaveAPIState(context.WithoutCancel(ctx), state); err != nil {
		s.log.Warn("save api state failed", "error", err)
		return
	}
	s.published = &state
}
