package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/zzzinho/squidward/internal/api"
)

const (
	pingInterval = 15 * time.Second
	// writeTimeout 은 읽지 않는 호출자를 놓는 시간. 쓸 때마다 갱신.
	writeTimeout = 30 * time.Second
	// writeSize 는 큰 결과를 느린 호출자에게 보낼 때 기한을 갱신하는 단위.
	writeSize = 64 << 10
)

func (s *Server) chunk(w http.ResponseWriter, r *http.Request) {
	var req api.Chunk
	if !decode(w, r, maxFinishBody, &req) {
		return
	}
	if req.Offset < 0 {
		writeError(w, http.StatusBadRequest, "offset must not be negative")
		return
	}
	have, err := s.relay.add(r.Context(), r.PathValue("id"), req)
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, api.ChunkAck{Have: have})
}

func (s *Server) stream(w http.ResponseWriter, r *http.Request, caller api.Caller) {
	s.follow(w, r, caller, r.PathValue("id"))
}

// follow 는 caller 의 작업이 끝날 때까지 결과를 SSE 로 중계. 연결이 끊겨도 작업은 계속됨.
func (s *Server) follow(w http.ResponseWriter, r *http.Request, caller api.Caller, id string) {
	// 첫 조회와 구독 사이의 완료를 놓치지 않도록 구독이 먼저.
	sub, unsubscribe := s.relay.subscribe(id)
	defer unsubscribe()
	job, err := s.store.Get(r.Context(), caller, id)
	if err != nil {
		s.fail(w, err)
		return
	}
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("X-Accel-Buffering", "no")
	out := eventWriter{w: w, rc: http.NewResponseController(w)}
	out.event(api.EventJob, api.Created{ID: id})

	ping := time.NewTicker(pingInterval)
	defer ping.Stop()
	// 임대 만료와 TTL 만료는 신호 없이 DB 에서만 바뀜.
	check := time.NewTicker(pollInterval)
	defer check.Stop()
	var token string
	// sent 는 마지막 reset 뒤에 보낸 글.
	var sent []byte
	reset := func() {
		if len(sent) > 0 {
			out.event(api.EventReset, struct{}{})
		}
		sent = nil
	}
	delta := func(text string) {
		if text != "" {
			out.event(api.EventDelta, api.Delta{Text: text})
		}
	}
	for out.err == nil {
		if job.Status == api.Succeeded || job.Status == api.Failed {
			if job.Result != nil {
				if !strings.HasPrefix(*job.Result, string(sent)) {
					reset()
				}
				delta((*job.Result)[len(sent):])
			}
			out.event(api.EventDone, job)
			return
		}
		if current, text := s.relay.read(id); current != "" {
			if current != token {
				reset()
				token = current
			}
			if len(text) > len(sent) {
				delta(string(text[len(sent):]))
				sent = text
			}
		}
		select {
		case <-r.Context().Done():
			return
		case <-sub.chunked:
			continue
		case <-ping.C:
			out.write([]byte(": ping\n\n"))
			continue
		case <-sub.finished:
		case <-check.C:
		}
		if job, err = s.store.Get(r.Context(), caller, id); err != nil {
			if r.Context().Err() == nil {
				s.log.Error("stream failed", "job", id, "error", err)
			}
			return
		}
	}
}

// eventWriter 는 첫 쓰기 오류 뒤로는 아무것도 쓰지 않음.
type eventWriter struct {
	w   http.ResponseWriter
	rc  *http.ResponseController
	err error
}

func (e *eventWriter) event(name string, data any) {
	// json.Marshal 결과는 줄바꿈이 없어 data 한 줄.
	b, err := json.Marshal(data)
	if err != nil {
		e.err = err
		return
	}
	e.write(fmt.Appendf(nil, "event: %s\ndata: %s\n\n", name, b))
}

func (e *eventWriter) write(b []byte) {
	for e.err == nil && len(b) > 0 {
		n := min(len(b), writeSize)
		// 기한을 지원하지 않는 ResponseWriter 는 기한 없이 씀.
		e.rc.SetWriteDeadline(time.Now().Add(writeTimeout))
		_, e.err = e.w.Write(b[:n])
		b = b[n:]
	}
	if e.err == nil {
		e.err = e.rc.Flush()
	}
}
