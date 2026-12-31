// Package anthropictest 는 시험용 가짜 Claude API 의 응답. Messages 의 스트리밍 형식만 다룸.
package anthropictest

import (
	"encoding/json"
	"fmt"
	"net/http"
)

// Failure 는 오류 응답. Code 는 error.details.error_code.
type Failure struct {
	Status              int
	Type, Message, Code string
}

func (f Failure) body() map[string]any {
	e := map[string]any{"type": f.Type, "message": f.Message}
	if f.Code != "" {
		e["details"] = map[string]any{"error_code": f.Code}
	}
	return map[string]any{"type": "error", "error": e}
}

// Fail 은 SDK 의 재시도가 시험을 늦추지 않도록 retry-after-ms 를 붙인 오류 응답.
func Fail(w http.ResponseWriter, f Failure) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Retry-After-Ms", "1")
	w.WriteHeader(f.Status)
	json.NewEncoder(w).Encode(f.body())
}

func event(w http.ResponseWriter, name string, data map[string]any) {
	data["type"] = name
	b, err := json.Marshal(data)
	if err != nil {
		panic(err)
	}
	fmt.Fprintf(w, "event: %s\ndata: %s\n\n", name, b)
	http.NewResponseController(w).Flush()
}

// Start 는 응답의 시작. 뒤이어 Delta 를 부르고 Stop, StreamFail, Cut 중 하나로 끝냄.
func Start(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream")
	event(w, "message_start", map[string]any{"message": map[string]any{
		"id": "msg_test", "type": "message", "role": "assistant", "model": "test", "content": []any{},
		"stop_reason": nil, "stop_sequence": nil, "usage": map[string]any{"input_tokens": 3, "output_tokens": 1},
	}})
	event(w, "content_block_start", map[string]any{"index": 0, "content_block": map[string]any{"type": "text", "text": ""}})
}

func Delta(w http.ResponseWriter, text string) {
	event(w, "content_block_delta", map[string]any{"index": 0, "delta": map[string]any{"type": "text_delta", "text": text}})
}

func Stop(w http.ResponseWriter, reason string) {
	event(w, "content_block_stop", map[string]any{"index": 0})
	event(w, "message_delta", map[string]any{
		"delta": map[string]any{"stop_reason": reason, "stop_sequence": nil},
		"usage": map[string]any{"output_tokens": 5},
	})
	event(w, "message_stop", map[string]any{})
}

// StreamFail 은 스트림 중간의 error 이벤트.
func StreamFail(w http.ResponseWriter, f Failure) {
	event(w, "error", f.body())
}

// Cut 은 스트림 중간의 연결 끊김.
func Cut() {
	panic(http.ErrAbortHandler)
}

// Reply 는 조각들을 보내고 정상 종료.
func Reply(w http.ResponseWriter, chunks ...string) {
	Start(w)
	for _, c := range chunks {
		Delta(w, c)
	}
	Stop(w, "end_turn")
}
