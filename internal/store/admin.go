package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/zzzinho/squidward/internal/api"
)

// LeaseExpired 는 보고 없이 임대가 끝난 시도의 결과 종류. 나머지 종류는 api.OutcomeKind.
const LeaseExpired api.OutcomeKind = "lease_expired"

const (
	PageSize    = 50
	recentLimit = 10
	// PreviewRunes 는 목록에 싣는 입력과 출력의 앞부분 글자 수.
	PreviewRunes = 300
)

// JobSummary 는 목록에 쓰는 작업 정보. 진행 중인 작업의 FinishedAt 은 빈 값.
type JobSummary struct {
	ID       string
	Caller   api.Caller
	Model    string
	Status   api.Status
	Attempts int
	Reason   string
	// QueuedAt 은 등록 또는 마지막 다시 실행 시각.
	CreatedAt, QueuedAt, FinishedAt time.Time
	// Input 과 Output 은 본문의 앞부분. 잘렸는지 알 수 있도록 PreviewRunes 보다 한 글자 많게까지.
	Input, Output string
	// InputTokens 와 OutputTokens 는 모든 시도의 합.
	InputTokens, OutputTokens int
}

// Attempt 는 시도 하나. 실행 중인 시도의 Kind 와 EndedAt 은 빈 값.
type Attempt struct {
	WorkerName                string
	StartedAt, EndedAt        time.Time
	Kind                      api.OutcomeKind
	Reason                    string
	InputTokens, OutputTokens int
	Source                    api.Source
}

type JobDetail struct {
	JobSummary
	ExpiresAt        time.Time
	Request          api.JobRequest
	Result           *string
	StructuredOutput json.RawMessage
	History          []Attempt
}

// CallerBacklog 는 호출자 하나의 대기 작업 수.
type CallerBacklog struct {
	Caller api.Caller
	Count  int
}

// Backlog 의 Oldest 는 가장 오래 기다린 작업의 QueuedAt.
type Backlog struct {
	Count  int
	Oldest time.Time
}

type Overview struct {
	Counts map[api.Status]int
	Queued Backlog
	// QueuedByCaller 는 호출자별 대기 수. 이름순.
	QueuedByCaller []CallerBacklog
	Workers        []Worker
	RecentFailed   []JobSummary
	API            APIState
}

func (s *Store) Overview(ctx context.Context) (Overview, error) {
	o := Overview{Counts: map[api.Status]int{}}
	err := s.tx(ctx, func(ctx context.Context, tx *sql.Tx, _ time.Time) error {
		rows, err := tx.QueryContext(ctx, `SELECT status, count(*) FROM jobs GROUP BY status`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var status api.Status
			var n int
			if err := rows.Scan(&status, &n); err != nil {
				return err
			}
			o.Counts[status] = n
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if o.Queued, err = backlog(ctx, tx); err != nil {
			return err
		}
		if o.QueuedByCaller, err = callerBacklogs(ctx, tx); err != nil {
			return err
		}
		if o.Workers, err = s.workers(ctx, tx); err != nil {
			return err
		}
		if o.API, err = apiState(ctx, tx); err != nil {
			return err
		}
		o.RecentFailed, err = summaries(ctx, tx, `WHERE status = 'failed'`, `finished_at DESC, rowid DESC`, recentLimit, 0)
		return err
	})
	return o, err
}

func backlog(ctx context.Context, tx *sql.Tx) (Backlog, error) {
	var b Backlog
	var oldest sql.NullInt64
	err := tx.QueryRowContext(ctx, `SELECT count(*), min(queued_at) FROM jobs WHERE status = 'queued'`).Scan(&b.Count, &oldest)
	b.Oldest = fromNanos(oldest)
	return b, err
}

func callerBacklogs(ctx context.Context, tx *sql.Tx) ([]CallerBacklog, error) {
	rows, err := tx.QueryContext(ctx, `SELECT caller, count(*) FROM jobs WHERE status = 'queued' GROUP BY caller ORDER BY caller`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var waiting []CallerBacklog
	for rows.Next() {
		var b CallerBacklog
		if err := rows.Scan(&b.Caller, &b.Count); err != nil {
			return nil, err
		}
		waiting = append(waiting, b)
	}
	return waiting, rows.Err()
}

// Filter 의 빈 값은 전체.
type Filter struct {
	Status api.Status
	Caller api.Caller
	// Query 는 system, prompt, result, structured_output 에서 찾는 부분 문자열. 영문 대소문자 무시.
	Query string
}

// structuredText 는 structured_output 의 글자. 워커의 보고를 JSON 으로 옮길 때 <, >, & 가 \u 표기로 바뀌므로 되돌림.
const structuredText = `replace(replace(replace(CAST(structured_output AS TEXT), '\u003c', '<'), '\u003e', '>'), '\u0026', '&')`

// matches 의 {like} 는 dialect 의 연산자, {n} 은 패턴의 자리.
const matches = `(system {like} {n} ESCAPE '\' OR prompt {like} {n} ESCAPE '\' OR result {like} {n} ESCAPE '\' OR ` + structuredText + ` {like} {n} ESCAPE '\')`

var likeEscaper = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

// List 는 최신순 한 쪽. page 는 1부터. more 는 다음 쪽 존재 여부.
func (s *Store) List(ctx context.Context, f Filter, page int) (jobs []JobSummary, more bool, err error) {
	err = s.tx(ctx, func(ctx context.Context, tx *sql.Tx, _ time.Time) error {
		var conditions []string
		var args []any
		// bind 는 값을 args 에 더하고 그 자리표시자를 반환.
		bind := func(value any) string {
			args = append(args, value)
			return fmt.Sprintf("$%d", len(args))
		}
		if f.Status != "" {
			conditions = append(conditions, "status = "+bind(f.Status))
		}
		if f.Caller != "" {
			conditions = append(conditions, "caller = "+bind(api.Caller(clean(string(f.Caller)))))
		}
		if f.Query != "" {
			n := bind("%" + likeEscaper.Replace(clean(f.Query)) + "%")
			conditions = append(conditions, strings.NewReplacer("{like}", s.dialect.like, "{n}", n).Replace(matches))
		}
		where := ""
		if len(conditions) > 0 {
			where = "WHERE " + strings.Join(conditions, " AND ")
		}
		args = append(args, PageSize+1, (max(page, 1)-1)*PageSize)
		jobs, err = summaries(ctx, tx, where, `created_at DESC, rowid DESC`, args...)
		return err
	})
	if len(jobs) > PageSize {
		jobs, more = jobs[:PageSize], true
	}
	return jobs, more, err
}

// Callers 는 작업이 남아 있는 호출자. 키를 폐기한 호출자도 포함. 이름순.
func (s *Store) Callers(ctx context.Context) ([]api.Caller, error) {
	var callers []api.Caller
	err := s.tx(ctx, func(ctx context.Context, tx *sql.Tx, _ time.Time) error {
		rows, err := tx.QueryContext(ctx, `SELECT DISTINCT caller FROM jobs ORDER BY caller`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var c api.Caller
			if err := rows.Scan(&c); err != nil {
				return err
			}
			callers = append(callers, c)
		}
		return rows.Err()
	})
	return callers, err
}

// summaryColumns 는 본문을 SQL 에서 잘라 읽음. 본문 전체를 메모리로 옮기지 않기 위함.
var summaryColumns = fmt.Sprintf(`id, caller, model, status, attempts, reason, created_at, queued_at, finished_at,
	substr(ltrim(prompt, %[1]s), 1, %[2]d),
	COALESCE(substr(ltrim(COALESCE(NULLIF(result, ''), %[3]s), %[1]s), 1, %[2]d), ''),
	(SELECT CAST(COALESCE(sum(input_tokens), 0) AS BIGINT) FROM attempts WHERE job_id = jobs.id),
	(SELECT CAST(COALESCE(sum(output_tokens), 0) AS BIGINT) FROM attempts WHERE job_id = jobs.id)`,
	// 공백, 탭, 줄바꿈 문자를 그대로 넣은 SQL 문자열. 문자 코드 함수의 이름은 DB 마다 다름.
	"' \t\n\r'", PreviewRunes+1, structuredText)

// summaries 의 args 는 where 의 값 뒤에 개수와 건너뛸 수.
// 행을 먼저 고른 뒤 열을 읽음. 정렬 전에 모든 행의 본문을 읽는 일을 막기 위함.
func summaries(ctx context.Context, tx *sql.Tx, where, order string, args ...any) ([]JobSummary, error) {
	rows, err := tx.QueryContext(ctx, `SELECT `+summaryColumns+` FROM jobs
		WHERE rowid IN (SELECT rowid FROM jobs `+where+` ORDER BY `+order+
		fmt.Sprintf(` LIMIT $%d OFFSET $%d) ORDER BY `, len(args)-1, len(args))+order, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var jobs []JobSummary
	for rows.Next() {
		var j JobSummary
		var created, queued, finished sql.NullInt64
		if err := rows.Scan(&j.ID, &j.Caller, &j.Model, &j.Status, &j.Attempts, &j.Reason, &created, &queued, &finished,
			&j.Input, &j.Output, &j.InputTokens, &j.OutputTokens); err != nil {
			return nil, err
		}
		j.CreatedAt, j.QueuedAt, j.FinishedAt = fromNanos(created), fromNanos(queued), fromNanos(finished)
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

func (s *Store) Detail(ctx context.Context, id string) (JobDetail, error) {
	id = clean(id)
	var d JobDetail
	err := s.tx(ctx, func(ctx context.Context, tx *sql.Tx, _ time.Time) error {
		jobs, err := summaries(ctx, tx, `WHERE id = $1`, `rowid`, id, 1, 0)
		if err != nil {
			return err
		}
		if len(jobs) == 0 {
			return ErrNotFound
		}
		d.JobSummary = jobs[0]
		var expires sql.NullInt64
		var result sql.NullString
		var schema, structured []byte
		if err := tx.QueryRowContext(ctx,
			`SELECT system, prompt, json_schema, stream, expires_at, result, structured_output FROM jobs WHERE id = $1`, id).
			Scan(&d.Request.System, &d.Request.Prompt, &schema, &d.Request.Stream, &expires, &result, &structured); err != nil {
			return err
		}
		d.Request.Model, d.Request.JSONSchema = d.Model, schema
		d.ExpiresAt, d.StructuredOutput = fromNanos(expires), structured
		if result.Valid {
			d.Result = &result.String
		}
		rows, err := tx.QueryContext(ctx, `
			SELECT worker_name, started_at, ended_at, kind, reason, input_tokens, output_tokens, source
			FROM attempts WHERE job_id = $1 ORDER BY rowid`, id)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var a Attempt
			var started, ended sql.NullInt64
			if err := rows.Scan(&a.WorkerName, &started, &ended, &a.Kind, &a.Reason, &a.InputTokens, &a.OutputTokens, &a.Source); err != nil {
				return err
			}
			a.StartedAt, a.EndedAt = fromNanos(started), fromNanos(ended)
			d.History = append(d.History, a)
		}
		return rows.Err()
	})
	return d, err
}

// Cancel 은 queued 작업만 failed(canceled) 로 전이. 반환값은 작업의 호출자.
func (s *Store) Cancel(ctx context.Context, id string) (api.Caller, error) {
	return s.change(ctx, id, func(now time.Time) (string, []any) {
		return `UPDATE jobs SET status = 'failed', reason = 'canceled', finished_at = $1 WHERE id = $2 AND status = 'queued'`,
			[]any{now.UnixNano(), clean(id)}
	})
}

// Retry 는 failed 작업만 같은 ID 의 queued 로 전이. 시도 이력은 유지.
// 모델이 없는 작업은 옛 버전에서 이전한 것이라 워커로 보내지 않음.
func (s *Store) Retry(ctx context.Context, id string) (api.Caller, error) {
	return s.change(ctx, id, func(now time.Time) (string, []any) {
		return `UPDATE jobs SET status = 'queued', attempts = 0, reason = '', result = NULL, structured_output = NULL,
				finished_at = NULL, queued_at = $1, expires_at = $2
			WHERE id = $3 AND status = 'failed' AND model != ''`,
			[]any{now.UnixNano(), now.Add(s.opts.TTL).UnixNano(), clean(id)}
	})
}

// change 는 갱신된 행이 없는 이유를 ErrNotFound 와 ErrStateChanged 로 구분.
func (s *Store) change(ctx context.Context, id string, update func(now time.Time) (string, []any)) (api.Caller, error) {
	var caller api.Caller
	err := s.tx(ctx, func(ctx context.Context, tx *sql.Tx, now time.Time) error {
		query, args := update(now)
		err := tx.QueryRowContext(ctx, query+` RETURNING caller`, args...).Scan(&caller)
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		var one int
		err = tx.QueryRowContext(ctx, `SELECT 1 FROM jobs WHERE id = $1`, clean(id)).Scan(&one)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			return ErrNotFound
		case err != nil:
			return err
		}
		return ErrStateChanged
	})
	if err != nil {
		return "", err
	}
	return caller, nil
}
