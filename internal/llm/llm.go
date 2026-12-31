// Package llm 은 교체 가능한 LLM 실행부의 경계. 실행부 고유의 오류 형식은 Verdict 로 변환.
package llm

import (
	"context"
	"encoding/json"
	"time"

	"github.com/zzzinho/squidward/internal/api"
)

type Verdict string

const (
	Succeeded Verdict = "succeeded"
	// TaskFailed 는 같은 요청을 다시 보내도 실패.
	TaskFailed Verdict = "task_failed"
	Transient  Verdict = "transient"
	// LoggedOut 과 Unavailable 은 어떤 작업도 처리할 수 없는 상태.
	LoggedOut   Verdict = "logged_out"
	Unavailable Verdict = "unavailable"
	RateLimited Verdict = "rate_limited"
)

type Result struct {
	Verdict          Verdict
	Output           string
	StructuredOutput json.RawMessage
	Reason           string
	InputTokens      int
	OutputTokens     int
}

// Info 의 빈 값은 알 수 없음.
type Info struct {
	Version        string
	LoginExpiresAt time.Time
}

// Runner 의 Run 은 ctx 가 끝나면 실행을 중단하고 반환.
// chunk 가 nil 이 아니면 답변 글의 조각을 만드는 대로 전달. 호출은 겹치지 않고 반환 전에 끝남.
// chunk 가 막히면 실행부의 출력 읽기도 막힘.
type Runner interface {
	Run(ctx context.Context, req api.JobRequest, chunk func(text string)) Result
	Describe(ctx context.Context) Info
}
