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
	// NotReady 는 실행 환경이 잠시 없는 상태. 작업을 반납하고 Prepare 가 성공할 때까지 대기.
	NotReady Verdict = "not_ready"
)

type Result struct {
	Verdict          Verdict
	Output           string
	StructuredOutput json.RawMessage
	Reason           string
	InputTokens      int
	OutputTokens     int
	// Billing 은 추가 요금이 생겼거나 생길 수 있는 이유. Verdict 와 무관하며, 있으면 보고 뒤 워커 정지.
	Billing string
}

// Info 의 빈 값은 알 수 없음.
type Info struct {
	Version string
	// LoginExpiresAt 은 실행부가 아는 자격 증명의 만료 시각. 예상일 수 있음.
	LoginExpiresAt time.Time
}

// Runner 의 Run 은 ctx 가 끝나면 실행을 중단하고 반환.
// chunk 가 nil 이 아니면 답변 글의 조각을 만드는 대로 전달. 호출은 겹치지 않고 반환 전에 끝남.
// chunk 가 막히면 실행부의 출력 읽기도 막힘.
// Prepare 는 작업을 가져오기 전마다 불려 실행 환경을 갖춤. 여러 번, 동시에 불려도 안전.
// 오류의 문구는 서버에 보고되므로 이 머신의 경로나 비밀 값을 넣지 않음.
type Runner interface {
	Prepare(ctx context.Context) error
	Run(ctx context.Context, req api.JobRequest, chunk func(text string)) Result
	Describe(ctx context.Context) Info
}
