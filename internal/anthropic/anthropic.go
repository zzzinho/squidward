// Package anthropic 은 Claude API 를 직접 부르는 llm.Runner.
package anthropic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	sdk "github.com/anthropics/anthropic-sdk-go/v2"
	"github.com/anthropics/anthropic-sdk-go/v2/option"

	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/llm"
)

// maxRetries 는 SDK 재시도 횟수. SDK 는 retry-after 를 상한 없이 따르므로 호출자의 ctx 에 기한 필요.
const maxRetries = 4

// aliases 는 `claude -p` 가 받는 모델 별칭에 대응하는 API 모델 ID.
var aliases = map[string]string{
	"haiku":  "claude-haiku-5-5",
	"sonnet": "claude-sonnet-5-6",
	"opus":   "claude-opus-5-6",
	"fable":  "claude-fable-5-2",
}

// max_tokens 는 필수 값. 모델의 최대 출력을 넘으면 API 가 거절하므로,
// 별칭이 가리키는 모델만 128K 이고 그 밖의 이름은 지원 중인 모델의 최소값인 64K.
const (
	aliasMaxTokens = 128000
	otherMaxTokens = 64000
)

var maxTokens = func() map[string]int64 {
	m := map[string]int64{}
	for _, id := range aliases {
		m[id] = aliasMaxTokens
	}
	return m
}()

// exhausted 는 크레딧 소진과 지출 상한의 문구. 소문자.
var exhausted = []string{
	"credit balance is too low",
	"you have reached your specified api usage limits",
	"you have reached your specified workspace api usage limits",
}

// Runner 의 Run 은 llm.RateLimited 를 크레딧이나 지출 상한의 소진에만, llm.LoggedOut 을 401·403 에만 반환.
type Runner struct {
	client sdk.Client
	key    string
}

// New 의 baseURL 은 시험용. 빈 값은 api.anthropic.com.
// ANTHROPIC_* 환경 변수와 로그인 프로필은 읽지 않음. 의도하지 않은 자격 증명의 과금 방지.
func New(key, baseURL string) *Runner {
	opts := []option.RequestOption{
		option.WithoutEnvironmentDefaults(),
		option.WithAPIKey(key),
		option.WithMaxRetries(maxRetries),
	}
	if baseURL != "" {
		opts = append(opts, option.WithBaseURL(baseURL))
	}
	return &Runner{client: sdk.NewClient(opts...), key: key}
}

func (r *Runner) Prepare(context.Context) error { return nil }

func (r *Runner) Describe(context.Context) llm.Info { return llm.Info{} }

// Run 은 항상 스트리밍으로 호출. 긴 답의 시간 초과 방지.
// json_schema 요청은 `claude -p` 와 같이 조각을 전달하지 않음.
func (r *Runner) Run(ctx context.Context, req api.JobRequest, chunk func(string)) llm.Result {
	model := req.Model
	if id, ok := aliases[model]; ok {
		model = id
	}
	params := sdk.MessageNewParams{
		Model:     model,
		MaxTokens: otherMaxTokens,
		Messages:  []sdk.MessageParam{sdk.NewUserMessage(sdk.NewTextBlock(req.Prompt))},
	}
	if n, ok := maxTokens[model]; ok {
		params.MaxTokens = n
	}
	if req.System != "" {
		params.System = []sdk.TextBlockParam{{Text: req.System}}
	}
	var opts []option.RequestOption
	wantSchema := len(req.JSONSchema) > 0
	if wantSchema {
		chunk = nil
		// SDK 의 map 타입은 키 순서를 잃으므로 본문에 직접 설정. 출력의 속성 순서는 schema 를 따름.
		opts = append(opts, option.WithJSONSet("output_config.format",
			map[string]any{"type": "json_schema", "schema": closeObjects(req.JSONSchema)}))
	}

	stream := r.client.Messages.NewStreaming(ctx, params, opts...)
	defer stream.Close()
	var message sdk.Message
	var err error
	for err == nil && stream.Next() {
		event := stream.Current()
		err = message.Accumulate(event)
		if chunk != nil && event.Type == "content_block_delta" && event.Delta.Type == "text_delta" && event.Delta.Text != "" {
			chunk(event.Delta.Text)
		}
	}
	if err == nil {
		err = stream.Err()
	}

	var result llm.Result
	if err != nil {
		result = r.classify(err, req)
	} else {
		result = conclude(message, wantSchema)
	}
	u := message.Usage
	result.InputTokens = int(u.InputTokens + u.CacheCreationInputTokens + u.CacheReadInputTokens)
	result.OutputTokens = int(u.OutputTokens)
	return result
}

// conclude 는 끝까지 받은 응답의 판정. 잘리거나 거절된 답은 성공이 아님.
func conclude(m sdk.Message, wantSchema bool) llm.Result {
	switch m.StopReason {
	case sdk.StopReasonEndTurn, sdk.StopReasonStopSequence:
	case sdk.StopReasonMaxTokens:
		return llm.Result{Verdict: llm.TaskFailed, Reason: "답이 max_tokens 에서 잘림"}
	case sdk.StopReasonRefusal:
		return llm.Result{Verdict: llm.TaskFailed, Reason: "모델이 요청을 거절함 (refusal)"}
	case sdk.StopReasonModelContextWindowExceeded:
		return llm.Result{Verdict: llm.TaskFailed, Reason: "답이 컨텍스트 한도에서 잘림"}
	case sdk.StopReasonSchemaEnforcementFailed:
		return llm.Result{Verdict: llm.Transient, Reason: "답이 json_schema 와 맞지 않음"}
	case "":
		return llm.Result{Verdict: llm.Transient, Reason: "Claude API 응답이 도중에 끝남"}
	default:
		return llm.Result{Verdict: llm.TaskFailed, Reason: "지원하지 않는 stop_reason: " + string(m.StopReason)}
	}
	var text strings.Builder
	for _, block := range m.Content {
		if block.Type == "text" {
			text.WriteString(block.Text)
		}
	}
	result := llm.Result{Verdict: llm.Succeeded, Output: text.String()}
	if wantSchema {
		if !json.Valid([]byte(result.Output)) {
			return llm.Result{Verdict: llm.Transient, Reason: "structured_output 없음"}
		}
		result.StructuredOutput = json.RawMessage(result.Output)
	}
	return result
}

// classify 의 Reason 은 호출자에게 보이므로 API 키와 접속 주소를 넣지 않음.
func (r *Runner) classify(err error, req api.JobRequest) llm.Result {
	var apierr *sdk.Error
	if !errors.As(err, &apierr) {
		return llm.Result{Verdict: llm.Transient, Reason: "Claude API 연결 실패 또는 응답 끊김"}
	}
	message := strings.ReplaceAll(apierr.Message, r.key, "[API 키]")
	lower := strings.ToLower(message)
	status := apierr.StatusCode
	reason := fmt.Sprintf("Claude API %d: %s", status, message)
	// 스트림 중간의 error 이벤트는 상태 코드가 200.
	if status == http.StatusOK {
		reason = "Claude API 오류: " + message
	}
	// 오류 문구에는 모델 이름과 schema 가 되돌아올 수 있음. 요청에 적힌 문구는 소진의 근거가 아님.
	echoed := strings.ToLower(req.Model + "\n" + string(req.JSONSchema))
	for _, phrase := range exhausted {
		if strings.Contains(lower, phrase) && !strings.Contains(echoed, phrase) {
			return llm.Result{Verdict: llm.RateLimited, Reason: reason}
		}
	}
	switch {
	case status == http.StatusPaymentRequired, apierr.Type() == "billing_error",
		status == http.StatusTooManyRequests && apierr.ErrorCode() == sdk.ErrorCodeEnforcedSpendLimitReached:
		return llm.Result{Verdict: llm.RateLimited, Reason: reason}
	case status == http.StatusUnauthorized, status == http.StatusForbidden:
		return llm.Result{Verdict: llm.LoggedOut,
			Reason: fmt.Sprintf("Claude API 인증 실패 (%d): 서버의 API 키 확인 필요", status)}
	case status == http.StatusBadRequest, status == http.StatusNotFound, status == http.StatusRequestEntityTooLarge:
		return llm.Result{Verdict: llm.TaskFailed, Reason: reason}
	}
	return llm.Result{Verdict: llm.Transient, Reason: reason}
}
