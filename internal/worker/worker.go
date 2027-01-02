// Package worker 는 서버에서 작업을 가져와 llm.Runner 로 실행하는 루프. 포트를 열지 않음.
package worker

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/llm"
	"github.com/zzzinho/squidward/internal/workerapi"
)

const (
	claimWait  = 30 * time.Second
	minBackoff = time.Second
	maxBackoff = 30 * time.Second

	// statusInterval 은 long poll 과 같은 간격. store.WorkerTimeout 보다 짧아야 함.
	statusInterval = 30 * time.Second
	// describeInterval 은 토큰의 예상 만료 시각을 다시 읽는 간격.
	describeInterval = 10 * time.Minute
	statusTimeout    = 10 * time.Second
)

// Cause 는 일하지 않는 까닭의 분류.
type Cause string

const (
	CauseShutdown  Cause = "shutdown"
	CauseToken     Cause = "token"
	CauseLogin     Cause = "login"
	CauseRunner    Cause = "runner"
	CauseRateLimit Cause = "rate_limit"
	// CauseBilling 은 추가 요금이 생겼거나 생길 수 있는 상태.
	CauseBilling Cause = "billing"
	// CauseNotReady 는 멈추지 않고 실행 환경을 기다리는 상태.
	CauseNotReady Cause = "not_ready"
)

// lane 은 작업을 한 번에 하나씩 처리하는 통로. 오래 걸리는 작업 중에도 stream 작업이 바로 시작되도록 둘로 분리.
type lane int

const (
	asyncLane lane = iota
	streamLane
	lanes
)

type currentJob struct {
	id      string
	started time.Time
}

// rest 는 한도 초과의 휴식. 두 통로에 함께 적용.
type rest struct {
	until  time.Time
	reason string
}

// summarize 는 두 통로의 상태 하나. 정지, 실행 중, 실행 환경 대기, 휴식, 대기 순으로 우선.
// 휴식 중에 실행이 남아 있으면 running 이면서 휴식의 until 과 reason 을 유지.
func summarize(now time.Time, jobs [lanes]currentJob, limit rest, blocked string, stopped *stopError) (state api.WorkerState, until time.Time, cause Cause, reason string) {
	if stopped != nil {
		return api.Stopped, time.Time{}, stopped.cause, stopped.reason
	}
	state = api.Idle
	if now.Before(limit.until) {
		state, until, cause, reason = api.Resting, limit.until, CauseRateLimit, limit.reason
	}
	if blocked != "" {
		state, until, cause, reason = api.Blocked, time.Time{}, CauseNotReady, blocked
	}
	if jobs != ([lanes]currentJob{}) {
		state = api.Busy
	}
	return state, until, cause, reason
}

// Snapshot 은 이 머신에 남기는 워커 상태. 토큰, 프롬프트, 결과, 계정 정보 없음.
type Snapshot struct {
	State  api.WorkerState `json:"state"`
	Cause  Cause           `json:"cause,omitempty"`
	Reason string          `json:"reason,omitempty"`
	Until  time.Time       `json:"until,omitzero"`
	// JobID 는 비동기 작업, StreamJobID 는 stream 작업.
	JobID            string    `json:"job_id,omitempty"`
	JobStarted       time.Time `json:"job_started_at,omitzero"`
	StreamJobID      string    `json:"stream_job_id,omitempty"`
	StreamJobStarted time.Time `json:"stream_job_started_at,omitzero"`
	// Connected 는 서버에 보낸 마지막 요청의 성공 여부.
	Connected      bool      `json:"connected"`
	Version        string    `json:"version"`
	RunnerVersion  string    `json:"runner_version,omitempty"`
	LoginExpiresAt time.Time `json:"login_expires_at,omitzero"`
}

// Version 은 빌드 정보의 모듈 버전.
func Version() string {
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" {
		return info.Main.Version
	}
	return "unknown"
}

type Config struct {
	// Observe 는 상태가 바뀔 때마다 호출. 호출은 겹치지 않음.
	Observe func(Snapshot)
	// OnBilling 은 추가 요금 신호로 정지가 정해지면 작업의 보고보다 먼저 호출. 그 뒤 프로세스가 죽어도
	// 정지 기록을 남기기 위함. 두 통로에서 동시에 호출 가능.
	OnBilling func(reason string)

	// Name 은 관리자 화면에 보이는 워커 이름.
	Name          string
	Server        string
	Token         string
	Heartbeat     time.Duration
	Timeout       time.Duration
	RateLimitRest time.Duration
}

type stopError struct {
	cause  Cause
	reason string
}

func (e *stopError) Error() string { return e.reason }

type Worker struct {
	cfg    Config
	runner llm.Runner
	log    *slog.Logger

	mu    sync.Mutex
	jobs  [lanes]currentJob
	limit rest
	// blocked 는 실행 환경이 없는 이유. 비어 있으면 작업을 가져올 수 있음.
	blocked string
	// billing 은 과금 때문에 곧 정지한다는 표시. 비어 있지 않으면 새 작업을 실행하지 않음.
	billing string
	stopped *stopError
	// status, snapshot 의 상태 필드는 jobs, limit, blocked, stopped 에서 계산.
	status   api.WorkerStatus
	snapshot Snapshot
	observed Snapshot
	// unsent 는 마지막 보고가 실패했다는 표시.
	unsent bool
	// sending 은 보고를 직렬화해 옛 상태가 새 상태를 덮지 않게 함.
	sending sync.Mutex
}

func New(cfg Config, runner llm.Runner, log *slog.Logger) (*Worker, error) {
	if cfg.Server == "" || cfg.Token == "" {
		return nil, errors.New("server URL and worker token are required")
	}
	if cfg.Heartbeat <= 0 || cfg.Timeout <= 0 || cfg.RateLimitRest <= 0 {
		return nil, errors.New("heartbeat, timeout and rate limit rest must be positive")
	}
	cfg.Server = strings.TrimRight(cfg.Server, "/")
	status := api.WorkerStatus{ID: rand.Text(), Name: cfg.Name, Version: Version(), State: api.Idle}
	w := &Worker{cfg: cfg, runner: runner, log: log, status: status}
	w.snapshot = Snapshot{State: api.Idle, Version: status.Version}
	return w, nil
}

// update 는 상태를 바꾸고, 바뀐 것이 있으면 Observe 에 전달.
func (w *Worker) update(change func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	change()
	state, until, cause, reason := summarize(time.Now(), w.jobs, w.limit, w.blocked, w.stopped)
	w.status.State, w.status.Until, w.status.Reason = state, optional(until), reason
	// 한도 초과의 문구는 claude 출력이라 이 머신의 상태에는 남기지 않음.
	if cause == CauseRateLimit {
		reason = "한도 초과"
	}
	w.snapshot.State, w.snapshot.Until, w.snapshot.Cause, w.snapshot.Reason = state, until, cause, reason
	w.snapshot.JobID, w.snapshot.JobStarted = w.jobs[asyncLane].id, w.jobs[asyncLane].started
	w.snapshot.StreamJobID, w.snapshot.StreamJobStarted = w.jobs[streamLane].id, w.jobs[streamLane].started
	if w.cfg.Observe != nil && w.snapshot != w.observed {
		w.observed = w.snapshot
		w.cfg.Observe(w.snapshot)
	}
}

func (w *Worker) connected(err error) {
	w.update(func() { w.snapshot.Connected = err == nil })
}

// Run 은 ctx 가 끝나면 nil, 워커가 더는 일할 수 없으면 이유를 담은 오류를 반환.
func (w *Worker) Run(ctx context.Context) error {
	w.update(func() {})
	w.describe(ctx)
	w.announce(ctx)

	tickCtx, stopTick := context.WithCancel(ctx)
	ticked := make(chan struct{})
	go func() {
		defer close(ticked)
		w.tick(tickCtx)
	}()

	err := w.serve(ctx)

	stopTick()
	<-ticked
	final := &stopError{CauseShutdown, "워커 종료"}
	var stopped *stopError
	switch {
	case errors.Is(err, workerapi.ErrUnauthorized):
		final = &stopError{CauseToken, err.Error()}
	case errors.As(err, &stopped):
		final = stopped
	}
	w.update(func() { w.stopped = final })
	if final.cause != CauseToken {
		w.announce(context.WithoutCancel(ctx))
	}
	return err
}

// serve 는 두 통로를 실행. 한 통로가 더는 일할 수 없으면 다른 통로도 중단하고 첫 이유를 반환.
func (w *Worker) serve(ctx context.Context) error {
	ctx, halt := context.WithCancel(ctx)
	defer halt()
	var wg sync.WaitGroup
	var once sync.Once
	var failure error
	for l := range lanes {
		wg.Go(func() {
			if err := w.loop(ctx, l); err != nil {
				once.Do(func() {
					failure = err
					halt()
				})
			}
		})
	}
	wg.Wait()
	return failure
}

func (w *Worker) loop(ctx context.Context, l lane) error {
	backoff, retry := minBackoff, minBackoff
	for ctx.Err() == nil {
		if wait := w.restLeft(); wait > 0 {
			sleep(ctx, wait)
			w.update(func() {})
			w.announce(ctx)
			continue
		}
		if err := w.runner.Prepare(ctx); err != nil {
			if ctx.Err() == nil {
				if w.block(err.Error()) {
					w.announce(ctx)
				}
				sleep(ctx, retry)
				retry = min(retry*2, maxBackoff)
			}
			continue
		}
		retry = minBackoff
		if w.block("") || w.pending() {
			w.announce(ctx)
		}
		claim, err := w.claim(ctx, l)
		if ctx.Err() == nil {
			w.connected(err)
		}
		if errors.Is(err, workerapi.ErrUnauthorized) {
			return err
		}
		if err != nil {
			if ctx.Err() == nil {
				w.log.Warn("claim failed", "error", err, "retry_in", backoff)
				sleep(ctx, backoff)
				backoff = min(backoff*2, maxBackoff)
			}
			continue
		}
		backoff = minBackoff
		if claim == nil {
			continue
		}
		// 다른 통로의 휴식이나 대기 전에 보낸 claim 은 그 뒤에도 작업을 받을 수 있음.
		var hold string
		var halting bool
		w.update(func() {
			switch {
			case w.billing != "":
				hold, halting = w.billing, true
			case w.blocked != "":
				hold = w.blocked
			case time.Now().Before(w.limit.until):
				hold = w.limit.reason
			default:
				w.jobs[l] = currentJob{claim.ID, time.Now()}
			}
		})
		if hold != "" {
			w.giveBack(ctx, claim, hold)
			if halting {
				// 정지 이유는 과금을 확인한 통로가 반환.
				return nil
			}
			continue
		}
		w.announce(ctx)
		result := w.handle(ctx, claim)
		w.update(func() { w.jobs[l] = currentJob{} })
		if result.Billing != "" {
			return &stopError{CauseBilling, result.Billing}
		}
		switch result.Verdict {
		case llm.LoggedOut:
			return &stopError{CauseLogin, result.Reason}
		case llm.Unavailable:
			return &stopError{CauseRunner, result.Reason}
		}
		w.announce(ctx)
		if result.Verdict == llm.NotReady {
			// Prepare 는 성공하는데 실행만 실패하는 경우의 빠른 반복 방지.
			sleep(ctx, minBackoff)
		}
	}
	return nil
}

// block 은 실행 환경 대기의 시작과 끝. 바뀌었으면 참.
func (w *Worker) block(reason string) (changed bool) {
	w.update(func() {
		changed = w.blocked != reason
		w.blocked = reason
	})
	switch {
	case !changed:
	case reason != "":
		w.log.Warn("not ready, waiting", "reason", reason)
	default:
		w.log.Info("ready again")
	}
	return changed
}

func (w *Worker) restLeft() time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	return time.Until(w.limit.until)
}

// giveBack 은 실행하지 않은 작업을 시도 차감 없이 반납.
func (w *Worker) giveBack(ctx context.Context, claim *api.Claim, reason string) {
	if err := w.report(context.WithoutCancel(ctx), claim, api.Outcome{Kind: api.WorkerError, Reason: reason}); err != nil {
		w.log.Error("report failed", "job", claim.ID, "error", err)
	}
}

// tick 은 실행 중이거나 쉬는 동안에도 접속 시각과 상태를 갱신.
func (w *Worker) tick(ctx context.Context) {
	status := time.NewTicker(statusInterval)
	defer status.Stop()
	describe := time.NewTicker(describeInterval)
	defer describe.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-describe.C:
			w.describe(ctx)
		case <-status.C:
		}
		w.announce(ctx)
	}
}

func (w *Worker) describe(ctx context.Context) {
	info := w.runner.Describe(ctx)
	w.update(func() {
		w.status.RunnerVersion = info.Version
		w.status.LoginExpiresAt = optional(info.LoginExpiresAt)
		w.snapshot.RunnerVersion, w.snapshot.LoginExpiresAt = info.Version, info.LoginExpiresAt
	})
}

func (w *Worker) pending() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.unsent
}

// announce 는 현재 상태를 서버에 보고. 실패는 작업 처리를 막지 않음.
func (w *Worker) announce(ctx context.Context) {
	w.sending.Lock()
	defer w.sending.Unlock()
	w.mu.Lock()
	status := w.status
	w.mu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, statusTimeout)
	defer cancel()
	_, err := w.post(ctx, "/v1/worker/status", status, nil)
	w.mu.Lock()
	w.unsent = err != nil
	w.mu.Unlock()
	if !errors.Is(ctx.Err(), context.Canceled) {
		w.connected(err)
	}
	if err != nil && !errors.Is(ctx.Err(), context.Canceled) {
		w.log.Warn("status report failed", "error", err)
	}
}

func optional(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

// handle 은 작업 하나를 실행하고 보고.
func (w *Worker) handle(ctx context.Context, claim *api.Claim) llm.Result {
	start := time.Now()
	w.log.Info("job started", "job", claim.ID, "caller", claim.Caller, "model", claim.Request.Model)

	runCtx, cancelRun := context.WithCancelCause(ctx)
	defer cancelRun(nil)
	// 종료 중에도 보고를 마칠 때까지 임대 유지.
	reportCtx, stopReport := context.WithCancel(context.WithoutCancel(ctx))
	defer stopReport()
	go w.heartbeat(reportCtx, claim, cancelRun)

	var chunk func(string)
	var firstChunk time.Duration
	stopRelay := func() {}
	if claim.Request.Stream {
		add, stop := w.startRelay(reportCtx, claim, cancelRun, w.log.With("job", claim.ID))
		stopRelay = stop
		chunk = func(text string) {
			if firstChunk == 0 {
				firstChunk = time.Since(start)
			}
			add(text)
		}
	}
	timeoutCtx, cancelTimeout := context.WithTimeout(runCtx, w.cfg.Timeout)
	result := w.runner.Run(timeoutCtx, claim.Request, chunk)
	cancelTimeout()
	// 다른 통로가 새 작업을 실행하지 않도록 보고 전에 표시.
	if result.Billing != "" {
		w.log.Warn("extra usage possible, stopping", "job", claim.ID)
		if w.cfg.OnBilling != nil {
			w.cfg.OnBilling(result.Billing)
		}
		w.update(func() { w.billing = result.Billing })
	}
	// 다른 통로가 새 작업을 가져가지 않도록 보고 전에 휴식 시작.
	if result.Verdict == llm.RateLimited {
		w.log.Warn("rate limited, resting", "for", w.cfg.RateLimitRest)
		w.update(func() { w.limit = rest{time.Now().Add(w.cfg.RateLimitRest), result.Reason} })
	}
	if result.Verdict == llm.NotReady {
		w.block(result.Reason)
	}
	stopRelay()

	log := w.log.With("job", claim.ID, "caller", claim.Caller, "model", claim.Request.Model, "verdict", result.Verdict,
		"duration", time.Since(start).Round(time.Millisecond),
		"input_tokens", result.InputTokens, "output_tokens", result.OutputTokens)
	if firstChunk > 0 {
		log = log.With("first_chunk", firstChunk.Round(time.Millisecond))
	}
	if errors.Is(context.Cause(runCtx), workerapi.ErrLeaseLost) {
		log.Warn("lease lost, result discarded")
		return result
	}
	outcome := outcomeOf(result)
	if ctx.Err() != nil && result.Verdict != llm.Succeeded {
		outcome = api.Outcome{Kind: api.WorkerError, Reason: "워커 종료"}
	}
	outcome.InputTokens, outcome.OutputTokens = result.InputTokens, result.OutputTokens
	if err := w.report(reportCtx, claim, outcome); err != nil {
		log.Error("report failed", "error", err)
		return result
	}
	log.Info("job reported", "outcome", outcome.Kind)
	return result
}

func outcomeOf(r llm.Result) api.Outcome {
	switch r.Verdict {
	case llm.Succeeded:
		return api.Outcome{Kind: api.Success, Result: r.Output, StructuredOutput: r.StructuredOutput}
	case llm.TaskFailed:
		return api.Outcome{Kind: api.TaskError, Reason: r.Reason}
	case llm.LoggedOut, llm.Unavailable, llm.RateLimited, llm.NotReady:
		return api.Outcome{Kind: api.WorkerError, Reason: r.Reason}
	default:
		return api.Outcome{Kind: api.TransientError, Reason: r.Reason}
	}
}

func (w *Worker) heartbeat(ctx context.Context, claim *api.Claim, cancelRun context.CancelCauseFunc) {
	ticker := time.NewTicker(w.cfg.Heartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		// 멈춘 요청 하나가 다음 하트비트를 막아 임대를 잃지 않도록 간격만큼만 대기.
		reqCtx, cancel := context.WithTimeout(ctx, w.cfg.Heartbeat)
		_, err := w.post(reqCtx, "/v1/worker/jobs/"+claim.ID+"/heartbeat", api.Heartbeat{LeaseToken: claim.LeaseToken}, nil)
		cancel()
		if errors.Is(err, workerapi.ErrLeaseLost) {
			cancelRun(workerapi.ErrLeaseLost)
			return
		}
		if err != nil && ctx.Err() == nil {
			w.log.Warn("heartbeat failed", "job", claim.ID, "error", err)
		}
	}
}

// report 는 쓴 사용량을 버리지 않도록 일시적인 전송 실패를 재시도.
func (w *Worker) report(ctx context.Context, claim *api.Claim, outcome api.Outcome) error {
	body := api.Finish{LeaseToken: claim.LeaseToken, Outcome: outcome}
	backoff := minBackoff
	for attempt := 1; ; attempt++ {
		_, err := w.post(ctx, "/v1/worker/jobs/"+claim.ID+"/finish", body, nil)
		if err == nil || errors.Is(err, workerapi.ErrLeaseLost) || errors.Is(err, workerapi.ErrUnauthorized) || attempt == 4 {
			return err
		}
		sleep(ctx, backoff)
		backoff *= 2
	}
}

func (w *Worker) claim(ctx context.Context, l lane) (*api.Claim, error) {
	var claim api.Claim
	path := fmt.Sprintf("/v1/worker/claim?wait=%d", int(claimWait.Seconds()))
	if l == streamLane {
		path += "&stream=true"
	}
	code, err := w.post(ctx, path, nil, &claim)
	if err != nil || code == http.StatusNoContent {
		return nil, err
	}
	return &claim, nil
}

func (w *Worker) post(ctx context.Context, path string, in, out any) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, claimWait+15*time.Second)
	defer cancel()
	// ID 는 New 이후 불변.
	return workerapi.Client{Server: w.cfg.Server, Token: w.cfg.Token, WorkerID: w.status.ID}.Post(ctx, path, in, out)
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
