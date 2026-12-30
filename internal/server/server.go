// Package server 는 호출자 API 와 워커 API.
package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/llm"
	"github.com/zzzinho/squidward/internal/store"
)

const (
	maxWait = 30 * time.Second
	// 요청 상한은 claude -p 의 stdin 상한(10MB)보다 작게.
	maxRequestBody = 4 << 20
	maxFinishBody  = 16 << 20
	maxStatusBody  = 16 << 10
	// json_schema 는 명령 인자로 전달되므로 별도 상한.
	maxSchema    = 64 << 10
	pollInterval = 200 * time.Millisecond
)

// Config 는 WorkerToken 과 API 중 하나 이상 필요.
type Config struct {
	// WorkerToken 이 비어 있으면 워커 API 는 모두 401.
	WorkerToken string
	// API 가 nil 이 아니면 작업을 먼저 API 로 처리하고, 소진되면 워커에 배정. 처리는 Run.
	// Verdict 중 RateLimited 는 크레딧 소진, LoggedOut 은 인증 실패.
	API llm.Runner
	// Concurrency 는 API 로 동시에 처리하는 상한. 스트리밍과 비동기 각각.
	Concurrency int
	// Recheck 는 소진 뒤 API 를 다시 시험하는 간격.
	Recheck time.Duration
}

// Server 는 작업 API 의 handler 이자 API 처리의 주체.
type Server struct {
	http.Handler
	store *store.Store
	log   *slog.Logger
	relay *relay

	api         llm.Runner
	concurrency int
	// upstream 은 API 가 없으면 nil.
	upstream *upstream
	// publishing 은 늦게 끝난 기록이 새 상태를 덮지 않도록 상태를 읽고 쓰는 것을 한 번에 하나씩.
	publishing sync.Mutex
	// published 는 마지막으로 기록에 성공한 API 처리 상태. nil 이면 없음.
	published *store.APIState
	// wake 는 stream 별 새 작업의 신호. API 처리가 다음 확인을 기다리지 않고 시작.
	wake map[bool]chan struct{}
}

func New(st *store.Store, cfg Config, log *slog.Logger) (*Server, error) {
	if cfg.WorkerToken == "" && cfg.API == nil {
		return nil, errors.New("a worker token or an API runner is required")
	}
	s := &Server{store: st, log: log, relay: newRelay(st), api: cfg.API, concurrency: cfg.Concurrency}
	if cfg.API != nil {
		if cfg.Concurrency <= 0 || cfg.Recheck <= 0 {
			return nil, errors.New("api concurrency and recheck interval must be positive")
		}
		s.upstream = &upstream{recheck: cfg.Recheck, full: map[bool]bool{}}
		s.wake = map[bool]chan struct{}{true: make(chan struct{}, 1), false: make(chan struct{}, 1)}
	}
	mux := http.NewServeMux()
	s.Handler = mux
	caller, worker := s.requireCaller, requireToken(cfg.WorkerToken)
	mux.Handle("POST /v1/jobs", caller(s.create))
	mux.Handle("GET /v1/jobs/{id}", caller(s.get))
	mux.Handle("GET /v1/jobs/{id}/stream", caller(s.stream))
	// seen 을 거치지 않아 워커 목록에 흔적이 없는 접속·토큰 확인용.
	mux.Handle("GET /v1/worker/ping", worker(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	mux.Handle("POST /v1/worker/status", worker(s.status))
	mux.Handle("POST /v1/worker/claim", worker(s.seen(s.claim)))
	mux.Handle("POST /v1/worker/jobs/{id}/heartbeat", worker(s.seen(s.heartbeat)))
	// 조각마다 DB 쓰기가 생기지 않도록 seen 을 거치지 않음.
	mux.Handle("POST /v1/worker/jobs/{id}/chunk", worker(s.chunk))
	mux.Handle("POST /v1/worker/jobs/{id}/finish", worker(s.seen(s.finish)))
	return s, nil
}

func requireToken(token string) func(http.HandlerFunc) http.Handler {
	want := sha256.Sum256([]byte(token))
	return func(next http.HandlerFunc) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			token, ok := bearer(r)
			given := sha256.Sum256([]byte(token))
			if !ok || token == "" || subtle.ConstantTimeCompare(given[:], want[:]) != 1 {
				writeError(w, http.StatusUnauthorized, "unauthorized")
				return
			}
			next(w, r)
		})
	}
}

// requireCaller 는 키의 주인을 handler 에 전달. 요청마다 DB 조회라 발급과 폐기가 바로 반영.
func (s *Server) requireCaller(next callerHandler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var caller api.Caller
		err := store.ErrUnknownKey
		if key, ok := bearer(r); ok {
			caller, err = s.store.Authenticate(r.Context(), key)
		}
		switch {
		case errors.Is(err, store.ErrUnknownKey):
			writeError(w, http.StatusUnauthorized, "unauthorized")
		case err != nil:
			s.fail(w, err)
		default:
			next(w, r, caller)
		}
	})
}

type callerHandler func(w http.ResponseWriter, r *http.Request, caller api.Caller)

func bearer(r *http.Request) (string, bool) {
	return strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
}

// seen 은 워커 요청을 받을 때마다 마지막 접속 시각 갱신.
func (s *Server) seen(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if id := r.Header.Get(api.WorkerHeader); id != "" {
			if err := s.store.Touch(r.Context(), id); err != nil {
				s.log.Warn("touch worker failed", "error", err)
			}
		}
		next(w, r)
	}
}

func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	var req api.WorkerStatus
	if !decode(w, r, maxStatusBody, &req) {
		return
	}
	switch req.State {
	case api.Idle, api.Busy, api.Resting, api.Blocked, api.Stopped:
	default:
		writeError(w, http.StatusBadRequest, "unknown worker state")
		return
	}
	if req.ID == "" || len(req.ID) > 64 {
		writeError(w, http.StatusBadRequest, "worker id is required, at most 64 bytes")
		return
	}
	if err := s.store.ReportWorker(r.Context(), req); err != nil {
		s.fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) create(w http.ResponseWriter, r *http.Request, caller api.Caller) {
	// 해석기는 UTF-8 이 아닌 바이트를 말없이 바꾸므로 원문을 모아 확인.
	var raw bytes.Buffer
	r.Body = struct {
		io.Reader
		io.Closer
	}{io.TeeReader(r.Body, &raw), r.Body}
	var req api.JobRequest
	if !decode(w, r, maxRequestBody, &req) {
		return
	}
	if !utf8.Valid(raw.Bytes()) {
		writeError(w, http.StatusBadRequest, "request body must be valid UTF-8")
		return
	}
	if string(req.JSONSchema) == "null" {
		req.JSONSchema = nil
	}
	key := r.Header.Get("Idempotency-Key")
	if msg := invalid(req, key); msg != "" {
		writeError(w, http.StatusBadRequest, msg)
		return
	}
	id, err := s.store.Create(r.Context(), caller, req, key)
	if err != nil {
		s.fail(w, err)
		return
	}
	select {
	case s.wake[req.Stream] <- struct{}{}:
	default:
	}
	s.log.Info("job accepted", "job", id, "caller", caller, "model", req.Model, "stream", req.Stream)
	if req.Stream {
		s.follow(w, r, caller, id)
		return
	}
	writeJSON(w, http.StatusAccepted, api.Created{ID: id})
}

func invalid(req api.JobRequest, key string) string {
	switch {
	case req.Model == "" || len(req.Model) > 200 || strings.ContainsFunc(req.Model, unicode.IsControl):
		return "model is required, at most 200 bytes, without control characters"
	case strings.TrimSpace(req.Prompt) == "":
		return "prompt is required"
	case len(req.JSONSchema) > maxSchema:
		return "json_schema is too large"
	case len(req.JSONSchema) > 0 && !bytes.HasPrefix(bytes.TrimSpace(req.JSONSchema), []byte("{")):
		return "json_schema must be an object"
	case len(key) > 200:
		return "Idempotency-Key is too long"
	case !utf8.ValidString(key):
		return "Idempotency-Key must be valid UTF-8"
	case strings.ContainsRune(req.System+req.Prompt+key, 0):
		return "system, prompt and Idempotency-Key must not contain NUL"
	}
	return ""
}

func (s *Server) get(w http.ResponseWriter, r *http.Request, caller api.Caller) {
	var job api.Job
	err := poll(r, func() (bool, error) {
		var err error
		job, err = s.store.Get(r.Context(), caller, r.PathValue("id"))
		return job.Status == api.Succeeded || job.Status == api.Failed, err
	})
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) claim(w http.ResponseWriter, r *http.Request) {
	stream := r.URL.Query().Get("stream") == "true"
	var claim *api.Claim
	var state store.State
	err := poll(r, func() (bool, error) {
		// 끊긴 연결에는 작업을 배정하지 않음.
		if r.Context().Err() != nil {
			return true, nil
		}
		// API 가 처리하는 동안에는 작업이 없는 것과 같음.
		if s.upstream != nil && !s.upstream.workersAllowed(stream) {
			return false, nil
		}
		var err error
		claim, state, err = s.store.Claim(r.Context(), stream, r.Header.Get(api.WorkerHeader))
		return claim != nil, err
	})
	if err != nil {
		s.fail(w, err)
		return
	}
	if claim == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	s.log.Info("job claimed", "job", claim.ID, "caller", state.Caller, "model", state.Model, "stream", stream, "attempts", state.Attempts)
	writeJSON(w, http.StatusOK, claim)
}

func (s *Server) heartbeat(w http.ResponseWriter, r *http.Request) {
	var req api.Heartbeat
	if !decode(w, r, maxRequestBody, &req) {
		return
	}
	if err := s.store.Heartbeat(r.Context(), r.PathValue("id"), req.LeaseToken); err != nil {
		s.fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) finish(w http.ResponseWriter, r *http.Request) {
	var req api.Finish
	if !decode(w, r, maxFinishBody, &req) {
		return
	}
	switch req.Outcome.Kind {
	case api.Success, api.TaskError, api.TransientError, api.WorkerError:
	default:
		writeError(w, http.StatusBadRequest, "unknown outcome kind")
		return
	}
	id := r.PathValue("id")
	state, err := s.store.Finish(r.Context(), id, req.LeaseToken, req.Outcome)
	if err != nil {
		s.fail(w, err)
		return
	}
	s.relay.finish(id, req.LeaseToken)
	s.log.Info("job finished", "job", id, "caller", state.Caller, "model", state.Model, "outcome", req.Outcome.Kind,
		"status", state.Status, "attempts", state.Attempts)
	w.WriteHeader(http.StatusNoContent)
}

// poll 은 done 이 참이 되거나 wait 초가 지날 때까지 check 반복.
func poll(r *http.Request, check func() (done bool, err error)) error {
	seconds, _ := strconv.Atoi(r.URL.Query().Get("wait"))
	wait := min(time.Duration(max(seconds, 0))*time.Second, maxWait)
	ctx, cancel := context.WithTimeout(r.Context(), wait)
	defer cancel()
	for {
		done, err := check()
		if done || err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(pollInterval):
		}
	}
}

func (s *Server) fail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, store.ErrKeyConflict), errors.Is(err, store.ErrLeaseLost):
		writeError(w, http.StatusConflict, err.Error())
	case errors.Is(err, errResultTooLarge):
		writeError(w, http.StatusRequestEntityTooLarge, err.Error())
	case errors.Is(err, context.Canceled):
		writeError(w, http.StatusServiceUnavailable, "request canceled")
	default:
		s.log.Error("request failed", "error", err)
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

// decode 는 모르는 필드를 거절. 지원하지 않는 옵션을 받고 무시하지 않기 위함.
func decode(w http.ResponseWriter, r *http.Request, limit int64, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit))
	dec.DisallowUnknownFields()
	err := dec.Decode(v)
	if err == nil {
		if _, end := dec.Token(); end != io.EOF {
			err = errors.New("unexpected data after JSON body")
		}
	}
	if err == nil {
		return true
	}
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
	} else {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
	}
	return false
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
