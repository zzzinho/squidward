package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zzzinho/squidward/internal/api"
)

func cancel(want error) step {
	return func(h *harness) {
		if _, err := h.s.Cancel(context.Background(), h.id); !errors.Is(err, want) {
			h.t.Fatalf("cancel: got %v, want %v", err, want)
		}
	}
}

func retry(want error) step {
	return func(h *harness) {
		if _, err := h.s.Retry(context.Background(), h.id); !errors.Is(err, want) {
			h.t.Fatalf("retry: got %v, want %v", err, want)
		}
	}
}

func TestOperatorTransitions(t *testing.T) {
	const day = 24 * time.Hour
	tests := []struct {
		name     string
		steps    []step
		status   api.Status
		reason   string
		attempts int
		history  []api.OutcomeKind
	}{
		{"queued 작업의 취소는 failed(canceled)", []step{cancel(nil), noClaim}, api.Failed, "canceled", 0, nil},
		{"running 작업의 취소는 거절", []step{claim, cancel(ErrStateChanged)}, api.Running, "", 0, []api.OutcomeKind{""}},
		{"succeeded 작업의 취소는 거절", []step{claim, finish(0, api.Success, nil), cancel(ErrStateChanged)}, api.Succeeded, "", 0, []api.OutcomeKind{api.Success}},
		{"만료된 작업의 취소는 거절", []step{advance(day), cancel(ErrStateChanged)}, api.Failed, "expired", 0, nil},
		{"queued 작업의 다시 실행은 거절", []step{retry(ErrStateChanged)}, api.Queued, "", 0, nil},
		{"running 작업의 다시 실행은 거절", []step{claim, retry(ErrStateChanged)}, api.Running, "", 0, []api.OutcomeKind{""}},
		{"succeeded 작업의 다시 실행은 거절", []step{claim, finish(0, api.Success, nil), retry(ErrStateChanged)}, api.Succeeded, "", 0, []api.OutcomeKind{api.Success}},
		{"다시 실행은 차감을 비우고 이력을 유지한 채 다시 배정", []step{
			claim, finish(0, api.TransientError, nil),
			claim, finish(1, api.TaskError, nil),
			retry(nil), claim,
		}, api.Running, "", 0, []api.OutcomeKind{api.TransientError, api.TaskError, ""}},
		{"만료된 작업의 다시 실행은 만료 시각을 새로 설정", []step{advance(day), retry(nil), advance(day - time.Second), claim}, api.Running, "", 0, []api.OutcomeKind{""}},
		{"임대 만료는 시도 하나의 끝", []step{claim, advance(2 * time.Minute), claim}, api.Running, "임대 만료", 1, []api.OutcomeKind{LeaseExpired, ""}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			for _, s := range tt.steps {
				s(h)
			}
			d, err := h.s.Detail(context.Background(), h.id)
			if err != nil {
				t.Fatal(err)
			}
			var history []api.OutcomeKind
			for _, a := range d.History {
				history = append(history, a.Kind)
				if (a.Kind == "") != a.EndedAt.IsZero() {
					t.Errorf("attempt %q ended at %v", a.Kind, a.EndedAt)
				}
			}
			if d.Status != tt.status || d.Reason != tt.reason || d.Attempts != tt.attempts || !slices.Equal(history, tt.history) {
				t.Errorf("got (%s, %q, %d, %q), want (%s, %q, %d, %q)", d.Status, d.Reason, d.Attempts, history, tt.status, tt.reason, tt.attempts, tt.history)
			}
			if done := d.Status == api.Succeeded || d.Status == api.Failed; done == d.FinishedAt.IsZero() {
				t.Errorf("status %s, finished at %v", d.Status, d.FinishedAt)
			}
		})
	}
}

func TestOperatorActionsOnMissingJob(t *testing.T) {
	tests := []struct {
		name string
		act  func(*Store) error
	}{
		{"없는 작업의 취소", func(s *Store) error { _, err := s.Cancel(context.Background(), "none"); return err }},
		{"없는 작업의 다시 실행", func(s *Store) error { _, err := s.Retry(context.Background(), "none"); return err }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.act(newHarness(t).s); !errors.Is(err, ErrNotFound) {
				t.Errorf("err = %v", err)
			}
		})
	}
}

func TestList(t *testing.T) {
	h := newHarness(t)
	for range PageSize {
		if _, err := h.s.Create(context.Background(), blog, api.JobRequest{Model: "m", Prompt: "p"}, ""); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := h.s.Create(context.Background(), report, api.JobRequest{Model: "m", Prompt: "p"}, ""); err != nil {
		t.Fatal(err)
	}
	claim(h)
	tests := []struct {
		name   string
		filter Filter
		page   int
		count  int
		more   bool
	}{
		{"첫 쪽은 50개와 다음 쪽 있음", Filter{}, 1, PageSize, true},
		{"마지막 쪽은 나머지", Filter{}, 2, 2, false},
		{"상태 필터", Filter{Status: api.Running}, 1, 1, false},
		{"호출자 필터", Filter{Caller: report}, 1, 1, false},
		{"상태와 호출자를 함께 만족하는 작업만", Filter{Status: api.Running, Caller: report}, 1, 0, false},
		{"호출자 필터의 다음 쪽", Filter{Caller: blog}, 2, 1, false},
		{"범위 밖의 쪽은 빈 목록", Filter{}, 9, 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			jobs, more, err := h.s.List(context.Background(), tt.filter, tt.page)
			if err != nil || len(jobs) != tt.count || more != tt.more {
				t.Errorf("got (%d, %v, %v), want (%d, %v)", len(jobs), more, err, tt.count, tt.more)
			}
		})
	}
}

func TestReportWorkerReplacesLeftovers(t *testing.T) {
	report := func(id, name string, state api.WorkerState) step {
		return func(h *harness) {
			if err := h.s.ReportWorker(context.Background(), api.WorkerStatus{ID: id, Name: name, State: state}); err != nil {
				h.t.Fatal(err)
			}
		}
	}
	tests := []struct {
		name  string
		steps []step
		count int
	}{
		{"같은 ID 는 갱신", []step{report("1", "a", api.Idle), report("1", "a", api.Busy)}, 1},
		{"같은 이름의 멈춘 워커는 삭제", []step{report("1", "a", api.Stopped), report("2", "a", api.Idle)}, 1},
		{"같은 이름의 끊긴 워커는 삭제", []step{report("1", "a", api.Idle), advance(WorkerTimeout + time.Second), report("2", "a", api.Idle)}, 1},
		{"같은 이름이라도 접속 중인 워커는 유지", []step{report("1", "a", api.Idle), report("2", "a", api.Idle)}, 2},
		{"다른 이름의 멈춘 워커는 유지", []step{report("1", "a", api.Stopped), report("2", "b", api.Idle)}, 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			for _, s := range tt.steps {
				s(h)
			}
			o, err := h.s.Overview(context.Background())
			if err != nil || len(o.Workers) != tt.count {
				t.Errorf("workers = %+v, %v, want %d", o.Workers, err, tt.count)
			}
		})
	}
}

func TestOpenSchemaVersion(t *testing.T) {
	tests := []struct {
		name    string
		prepare string
		wantErr bool
	}{
		{"빈 파일은 생성", "", false},
		{"버전 없는 기존 테이블은 거절", "CREATE TABLE jobs (id TEXT)", true},
		{"다른 버전은 거절", "PRAGMA user_version = 99", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "jobs.db")
			db, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(tt.prepare); err != nil {
				t.Fatal(err)
			}
			db.Close()
			s, err := Open(path, Options{})
			if (err != nil) != tt.wantErr {
				t.Fatalf("Open() = %v", err)
			}
			if err != nil {
				return
			}
			s.Close()
			// 다시 열기도 성공.
			if s, err = Open(path, Options{}); err != nil {
				t.Fatal(err)
			}
			s.Close()
		})
	}
}

// finished 는 지정한 요청의 작업을 만들고 outcome 으로 끝냄.
func finished(t *testing.T, s *Store, caller api.Caller, req api.JobRequest, outcomes ...api.Outcome) string {
	t.Helper()
	id, err := s.Create(context.Background(), caller, req, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range outcomes {
		c, _, err := s.Claim(context.Background(), false, "")
		if err != nil || c == nil || c.ID != id {
			t.Fatalf("claim: %v, %v", c, err)
		}
		if _, err := s.Finish(context.Background(), id, c.LeaseToken, o); err != nil {
			t.Fatal(err)
		}
	}
	return id
}

func TestListSearch(t *testing.T) {
	h := newHarness(t)
	claim(h)
	create := func(caller api.Caller, system, prompt string, o api.Outcome) {
		o.Kind = api.Success
		finished(t, h.s, caller, api.JobRequest{Model: "m", System: system, Prompt: prompt}, o)
	}
	create(blog, "너는 번역기", "Hello World", api.Outcome{Result: "안녕 세상"})
	create(report, "", "할인율 100% 적용", api.Outcome{Result: "file_name C:\\temp"})
	// 워커의 보고를 거친 JSON 은 <, >, & 가 \u 표기.
	create(report, "", "표 요약", api.Outcome{StructuredOutput: []byte(`{"도시":"서울","tag":"\u003cb\u003e \u0026"}`)})
	tests := []struct {
		name   string
		filter Filter
		count  int
	}{
		{"시스템 지시에서 찾음", Filter{Query: "번역"}, 1},
		{"입력에서 영문 대소문자 없이 찾음", Filter{Query: "hello world"}, 1},
		{"출력에서 한글을 찾음", Filter{Query: "세상"}, 1},
		{"structured_output 의 한글을 찾음", Filter{Query: "서울"}, 1},
		{"structured_output 에 \\u 로 저장된 <, >, & 를 글자로 찾음", Filter{Query: "<b> &"}, 1},
		{"%는 글자 그대로", Filter{Query: "%"}, 1},
		{"_는 글자 그대로", Filter{Query: "_"}, 1},
		{"역슬래시는 글자 그대로", Filter{Query: `C:\temp`}, 1},
		{"와일드카드로 해석하지 않음", Filter{Query: "Hello%World"}, 0},
		{"호출자 필터와 함께", Filter{Query: "표", Caller: blog}, 0},
		{"상태 필터와 함께", Filter{Query: "Hello", Status: api.Failed}, 0},
		{"일치 없음", Filter{Query: "없는 낱말"}, 0},
		{"NUL 과 잘못된 UTF-8 이 든 검색어는 오류 없이 일치 없음", Filter{Query: "\x00\xff"}, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			jobs, _, err := h.s.List(context.Background(), tt.filter, 1)
			if err != nil || len(jobs) != tt.count {
				t.Errorf("got (%d, %v), want %d", len(jobs), err, tt.count)
			}
		})
	}
}

func TestListPreview(t *testing.T) {
	long := strings.Repeat("가", PreviewRunes*2)
	cut := strings.Repeat("가", PreviewRunes+1)
	success := func(result, structured string) api.Outcome {
		return api.Outcome{Kind: api.Success, Result: result, StructuredOutput: []byte(structured), InputTokens: 10, OutputTokens: 2}
	}
	retried := api.Outcome{Kind: api.TransientError, InputTokens: 5, OutputTokens: 1}
	tests := []struct {
		name                      string
		prompt                    string
		outcomes                  []api.Outcome
		input, output             string
		inputTokens, outputTokens int
	}{
		{"긴 본문은 글자 단위로 앞부분만", long, []api.Outcome{success(long, "")}, cut, cut, 10, 2},
		{"앞쪽 공백은 건너뜀", " \n\t\r질문", []api.Outcome{success("\n답", "")}, "질문", "답", 10, 2},
		{"result 가 있으면 structured_output 보다 우선", "p", []api.Outcome{success("r", `{"a":1}`)}, "p", "r", 10, 2},
		{"result 가 비면 structured_output", "p", []api.Outcome{success("", `{"a":"\u003c"}`)}, "p", `{"a":"<"}`, 10, 2},
		{"대기 작업은 출력과 토큰 없음", "p", nil, "p", "", 0, 0},
		{"토큰은 모든 시도의 합", "p", []api.Outcome{retried, success("r", "")}, "p", "r", 15, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			claim(h)
			finished(t, h.s, report, api.JobRequest{Model: "m", Prompt: tt.prompt}, tt.outcomes...)
			jobs, _, err := h.s.List(context.Background(), Filter{Caller: report}, 1)
			if err != nil || len(jobs) != 1 {
				t.Fatalf("list: %d, %v", len(jobs), err)
			}
			j := jobs[0]
			if j.Input != tt.input || j.Output != tt.output || j.InputTokens != tt.inputTokens || j.OutputTokens != tt.outputTokens {
				t.Errorf("got (%q, %q, %d, %d), want (%q, %q, %d, %d)", j.Input, j.Output, j.InputTokens, j.OutputTokens,
					tt.input, tt.output, tt.inputTokens, tt.outputTokens)
			}
		})
	}
}

func TestSessions(t *testing.T) {
	const ttl = time.Hour
	tests := []struct {
		name  string
		then  func(t *testing.T, h *harness)
		found bool
	}{
		{"저장한 세션은 만료 시각을 반환", func(*testing.T, *harness) {}, true},
		{"삭제한 세션은 없음", func(t *testing.T, h *harness) {
			if err := h.s.DeleteSession(context.Background(), "a"); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"만료된 세션은 다음 로그인에서 삭제", func(t *testing.T, h *harness) {
			h.now = h.now.Add(ttl)
			if err := h.s.CreateSession(context.Background(), "b", h.now.Add(ttl)); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"만료 전의 세션은 다른 로그인에도 유지", func(t *testing.T, h *harness) {
			h.now = h.now.Add(ttl - time.Second)
			if err := h.s.CreateSession(context.Background(), "b", h.now.Add(ttl)); err != nil {
				t.Fatal(err)
			}
		}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			expires := h.now.Add(ttl)
			if err := h.s.CreateSession(context.Background(), "a", expires); err != nil {
				t.Fatal(err)
			}
			tt.then(t, h)
			got, err := h.s.SessionExpiry(context.Background(), "a")
			if err != nil || got.Equal(expires) != tt.found || got.IsZero() == tt.found {
				t.Errorf("expiry = %v, %v", got, err)
			}
		})
	}
}
