package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zzzinho/squidward/internal/api"
)

// schemaV3 과 schemaV4 는 배포된 버전의 스키마. 바꾸지 않음.
const schemaV3 = `
CREATE TABLE jobs (
	id                TEXT PRIMARY KEY,
	caller            TEXT NOT NULL,
	idempotency_key   TEXT,
	request_hash      TEXT NOT NULL,
	target            TEXT NOT NULL CHECK (target IN ('worker','session')),
	model             TEXT NOT NULL,
	system            TEXT NOT NULL,
	prompt            TEXT NOT NULL,
	json_schema       BLOB,
	status            TEXT NOT NULL CHECK (status IN ('queued','running','succeeded','failed')),
	attempts          INTEGER NOT NULL DEFAULT 0,
	lease_token       TEXT,
	lease_until       INTEGER,
	created_at        INTEGER NOT NULL,
	queued_at         INTEGER NOT NULL,
	expires_at        INTEGER NOT NULL,
	finished_at       INTEGER,
	result            TEXT,
	structured_output BLOB,
	reason            TEXT NOT NULL DEFAULT '',
	UNIQUE (caller, idempotency_key)
);
CREATE INDEX jobs_status ON jobs (status, created_at);
CREATE INDEX jobs_created ON jobs (created_at);
CREATE INDEX jobs_caller ON jobs (caller, created_at);
-- 배정이 호출자별 첫 대기 작업만 읽도록.
CREATE INDEX jobs_queue ON jobs (target, caller, created_at) WHERE status = 'queued';
-- 거의 모든 요청에서 도는 만료 확인이 대기 작업 전체를 읽지 않도록.
CREATE INDEX jobs_expiry ON jobs (expires_at) WHERE status = 'queued';
CREATE TABLE turns (
	target TEXT NOT NULL,
	caller TEXT NOT NULL,
	seq    INTEGER NOT NULL,
	PRIMARY KEY (target, caller)
);
CREATE TABLE attempts (
	job_id        TEXT NOT NULL REFERENCES jobs (id),
	worker_name   TEXT NOT NULL,
	started_at    INTEGER NOT NULL,
	ended_at      INTEGER,
	kind          TEXT NOT NULL DEFAULT '',
	reason        TEXT NOT NULL DEFAULT '',
	input_tokens  INTEGER NOT NULL DEFAULT 0,
	output_tokens INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX attempts_job ON attempts (job_id);
CREATE TABLE workers (
	id               TEXT PRIMARY KEY,
	name             TEXT NOT NULL,
	version          TEXT NOT NULL,
	runner_version   TEXT NOT NULL,
	login_expires_at INTEGER,
	state            TEXT NOT NULL,
	state_until      INTEGER,
	reason           TEXT NOT NULL,
	last_seen        INTEGER NOT NULL
);
CREATE TABLE keys (
	id           TEXT PRIMARY KEY,
	caller       TEXT NOT NULL,
	hash         TEXT NOT NULL UNIQUE,
	hint         TEXT NOT NULL,
	created_at   INTEGER NOT NULL,
	last_used_at INTEGER,
	revoked_at   INTEGER
);`

const schemaV4 = `
CREATE TABLE jobs (
	id                TEXT PRIMARY KEY,
	caller            TEXT NOT NULL,
	idempotency_key   TEXT,
	request_hash      TEXT NOT NULL,
	target            TEXT NOT NULL CHECK (target IN ('worker','session')),
	model             TEXT NOT NULL,
	system            TEXT NOT NULL,
	prompt            TEXT NOT NULL,
	json_schema       BLOB,
	status            TEXT NOT NULL CHECK (status IN ('queued','running','succeeded','failed')),
	attempts          INTEGER NOT NULL DEFAULT 0,
	lease_token       TEXT,
	lease_until       INTEGER,
	created_at        INTEGER NOT NULL,
	queued_at         INTEGER NOT NULL,
	expires_at        INTEGER NOT NULL,
	finished_at       INTEGER,
	result            TEXT,
	structured_output BLOB,
	reason            TEXT NOT NULL DEFAULT '',
	stream            INTEGER NOT NULL DEFAULT 0,
	UNIQUE (caller, idempotency_key)
);
CREATE INDEX jobs_status ON jobs (status, created_at);
CREATE INDEX jobs_created ON jobs (created_at);
CREATE INDEX jobs_caller ON jobs (caller, created_at);
-- 배정이 호출자별 첫 대기 작업만 읽도록.
CREATE INDEX jobs_queue ON jobs (target, stream, caller, created_at) WHERE status = 'queued';
-- 거의 모든 요청에서 도는 만료 확인이 대기 작업 전체를 읽지 않도록.
CREATE INDEX jobs_expiry ON jobs (expires_at) WHERE status = 'queued';
CREATE TABLE turns (
	target TEXT NOT NULL,
	stream INTEGER NOT NULL,
	caller TEXT NOT NULL,
	seq    INTEGER NOT NULL,
	PRIMARY KEY (target, stream, caller)
);
CREATE TABLE attempts (
	job_id        TEXT NOT NULL REFERENCES jobs (id),
	worker_name   TEXT NOT NULL,
	started_at    INTEGER NOT NULL,
	ended_at      INTEGER,
	kind          TEXT NOT NULL DEFAULT '',
	reason        TEXT NOT NULL DEFAULT '',
	input_tokens  INTEGER NOT NULL DEFAULT 0,
	output_tokens INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX attempts_job ON attempts (job_id);
CREATE TABLE workers (
	id               TEXT PRIMARY KEY,
	name             TEXT NOT NULL,
	version          TEXT NOT NULL,
	runner_version   TEXT NOT NULL,
	login_expires_at INTEGER,
	state            TEXT NOT NULL,
	state_until      INTEGER,
	reason           TEXT NOT NULL,
	last_seen        INTEGER NOT NULL
);
CREATE TABLE keys (
	id           TEXT PRIMARY KEY,
	caller       TEXT NOT NULL,
	hash         TEXT NOT NULL UNIQUE,
	hint         TEXT NOT NULL,
	created_at   INTEGER NOT NULL,
	last_used_at INTEGER,
	revoked_at   INTEGER
);`

// seedOld 는 version 의 파일에 대상과 상태별 작업, 키, 시도, 차례를 기록. 작업 ID 는 "대상-상태".
func seedOld(t *testing.T, path string, version int) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const far = int64(1) << 62
	exec := func(query string, args ...any) {
		if _, err := db.Exec(query, args...); err != nil {
			t.Fatal(err)
		}
	}
	old := schemaV3
	// 버전 5 는 버전 4 의 파일을 이전해 만듦.
	seed := version
	if version == 5 || version == 6 {
		seed = 4
	}
	if version >= 4 {
		old = schemaV4
	}
	exec(old + fmt.Sprintf("\nPRAGMA user_version = %d;", seed))
	exec(`INSERT INTO keys (id, caller, hash, hint, created_at) VALUES ('k', 'blog', ?, 'cret', 1)`, hashKey("sqw_secret"))
	insert := `INSERT INTO jobs (id, caller, idempotency_key, request_hash, target, model, system, prompt, json_schema, status, lease_token, lease_until, created_at, queued_at, expires_at, finished_at, result)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	// request_hash 는 옛 버전이 stream 없는 요청에 저장한 값. JSON Schema 는 받은 바이트 그대로 저장.
	exec(insert, "worker-succeeded", "blog", "idem", hashKey(`{"target":"worker","model":"m","system":"s","prompt":"p","json_schema":{"type":"object"}}`),
		"worker", "m", "s", "p", []byte(`{ "type": "object" }`), "succeeded", nil, nil, 1, 1, far, 1, "r")
	exec(insert, "worker-running", "blog", nil, "", "worker", "m", "", "p", nil, "running", "lease", far, 2, 2, far, nil, nil)
	exec(insert, "worker-queued", "blog", nil, "", "worker", "m", "", "p", nil, "queued", nil, nil, 3, 3, far, nil, nil)
	exec(insert, "report-queued", "report", nil, "", "worker", "m", "", "p", nil, "queued", nil, nil, 4, 4, far, nil, nil)
	exec(insert, "session-succeeded", "blog", nil, "", "session", "", "", "p", nil, "succeeded", nil, nil, 5, 5, far, 5, "r")
	exec(insert, "session-running", "blog", nil, "", "session", "", "", "p", nil, "running", "session-lease", far, 6, 6, far, nil, nil)
	exec(insert, "session-queued", "blog", nil, "", "session", "", "", "p", nil, "queued", nil, nil, 7, 7, far, nil, nil)
	exec(`INSERT INTO attempts (job_id, worker_name, started_at, ended_at, kind) VALUES ('worker-succeeded', 'w', 1, 1, 'success'), ('session-succeeded', '', 5, 5, 'success')`)
	exec(`INSERT INTO attempts (job_id, worker_name, started_at) VALUES ('worker-running', 'w', 2), ('session-running', '', 6)`)
	if version >= 4 {
		exec(`INSERT INTO turns (target, stream, caller, seq) VALUES ('worker', 0, 'blog', 7), ('worker', 1, 'blog', 8), ('session', 0, 'report', 9)`)
	} else {
		exec(`INSERT INTO turns (target, caller, seq) VALUES ('worker', 'blog', 7), ('session', 'report', 9)`)
	}
	if version == 5 || version == 6 {
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		if err := migrateV4(tx, time.Unix(0, 8)); err != nil {
			t.Fatal(err)
		}
		if version == 6 {
			if err := migrateV5(tx, time.Time{}); err != nil {
				t.Fatal(err)
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		exec(fmt.Sprintf(`PRAGMA user_version = %d`, version))
	}
}

// describe 는 공백 차이를 뺀 스키마.
func describe(t *testing.T, db *sql.DB) []string {
	rows, err := db.Query(`SELECT type || ' ' || name || ' ' || COALESCE(sql, '') FROM sqlite_schema ORDER BY type, name`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		flat := strings.ReplaceAll(strings.Join(strings.Fields(s), " "), " ,", ",")
		out = append(out, strings.NewReplacer(", ", ",", " )", ")").Replace(flat))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestMigrate(t *testing.T) {
	ctx := context.Background()
	detail := func(t *testing.T, s *Store, id string) JobDetail {
		d, err := s.Detail(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	tests := []struct {
		name  string
		check func(t *testing.T, s *Store)
	}{
		{"새로 만든 파일과 같은 스키마", func(t *testing.T, s *Store) {
			fresh, err := Open(filepath.Join(t.TempDir(), "fresh.db"), Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer fresh.Close()
			if got, want := describe(t, s.db), describe(t, fresh.db); !slices.Equal(got, want) {
				t.Errorf("migrated:\n%s\nfresh:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
		}},
		{"발급한 키 유지", func(t *testing.T, s *Store) {
			if caller, err := s.Authenticate(ctx, "sqw_secret"); err != nil || caller != blog {
				t.Errorf("got %q %v", caller, err)
			}
		}},
		{"작업과 결과와 멱등 키 유지", func(t *testing.T, s *Store) {
			id, err := s.Create(ctx, blog, api.JobRequest{Model: "m", System: "s", Prompt: "p", JSONSchema: []byte(`{ "type": "object" }`)}, "idem")
			if err != nil || id != "worker-succeeded" {
				t.Fatalf("got %q %v", id, err)
			}
			job, err := s.Get(ctx, blog, id)
			if err != nil || job.Status != api.Succeeded || *job.Result != "r" {
				t.Errorf("got %+v %v", job, err)
			}
		}},
		{"실행 중인 임대와 시도 기록 유지", func(t *testing.T, s *Store) {
			if _, err := s.Finish(ctx, "worker-running", "lease", api.Outcome{Kind: api.Success}); err != nil {
				t.Fatal(err)
			}
			d := detail(t, s, "worker-running")
			if len(d.History) != 1 || d.History[0].WorkerName != "w" || d.Request.Stream {
				t.Errorf("got %+v", d)
			}
		}},
		{"대기 중인 세션 작업은 시도 없이 failed", func(t *testing.T, s *Store) {
			d := detail(t, s, "session-queued")
			if d.Status != api.Failed || d.Reason != "세션 처리 제거" || d.FinishedAt.IsZero() || len(d.History) != 0 {
				t.Errorf("got %+v", d)
			}
		}},
		{"실행 중인 세션 작업은 시도를 끝내고 failed", func(t *testing.T, s *Store) {
			d := detail(t, s, "session-running")
			if d.Status != api.Failed || d.Reason != "세션 처리 제거" || d.FinishedAt.IsZero() || d.Attempts != 0 ||
				len(d.History) != 1 || d.History[0].Kind != api.TaskError || d.History[0].EndedAt.IsZero() {
				t.Errorf("got %+v", d)
			}
			if _, err := s.Finish(ctx, "session-running", "session-lease", api.Outcome{Kind: api.Success}); !errors.Is(err, ErrLeaseLost) {
				t.Errorf("finish: %v", err)
			}
		}},
		{"끝난 세션 작업과 시도 이력 유지", func(t *testing.T, s *Store) {
			d := detail(t, s, "session-succeeded")
			if d.Status != api.Succeeded || *d.Result != "r" || d.FinishedAt.UnixNano() != 5 || len(d.History) != 1 || d.History[0].Kind != api.Success {
				t.Errorf("got %+v", d)
			}
		}},
		{"끝낸 세션 작업은 다시 실행 불가", func(t *testing.T, s *Store) {
			if _, err := s.Retry(ctx, "session-queued"); !errors.Is(err, ErrStateChanged) {
				t.Errorf("err = %v", err)
			}
		}},
		{"옛 시도와 끝난 작업의 출처는 local", func(t *testing.T, s *Store) {
			job, err := s.Get(ctx, blog, "worker-succeeded")
			if err != nil || job.Source != api.SourceLocal {
				t.Errorf("got %+v %v", job, err)
			}
			if d := detail(t, s, "worker-running"); d.History[0].Source != api.SourceLocal {
				t.Errorf("got %+v", d.History)
			}
		}},
		{"차례 유지, 세션 작업은 배정하지 않음", func(t *testing.T, s *Store) {
			for _, want := range []string{"report-queued", "worker-queued", ""} {
				c, _, err := s.Claim(ctx, false, "")
				if err != nil {
					t.Fatal(err)
				}
				got := ""
				if c != nil {
					got = c.ID
				}
				if got != want {
					t.Fatalf("got %q, want %q", got, want)
				}
			}
		}},
	}
	for _, version := range []int{3, 4, 5, 6} {
		for _, tt := range tests {
			t.Run(fmt.Sprintf("버전 %d/%s", version, tt.name), func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "jobs.db")
				seedOld(t, path, version)
				s, err := Open(path, Options{Lease: 1e12, TTL: 1e15, MaxAttempts: 3})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { s.Close() })
				tt.check(t, s)
			})
		}
	}
}

func TestOpenKeepsUnsupportedFile(t *testing.T) {
	tests := []struct {
		name    string
		version int
		// prepare 는 이전을 도중에 실패시키는 변경.
		prepare string
	}{
		{"버전 1 은 거절", 1, ""},
		{"버전 2 는 거절", 2, ""},
		{"새 버전이 만든 파일은 거절", 8, ""},
		{"버전 3 의 첫 단계가 실패하면 그대로", 3, `CREATE TABLE turns_old (x)`},
		// target 을 읽는 view 는 마지막 단계의 열 삭제를 실패시킴.
		{"버전 3 의 마지막 단계가 실패하면 앞 단계까지 취소", 3, `CREATE VIEW targets AS SELECT target FROM jobs`},
		{"버전 4 의 이전이 도중에 실패하면 그대로", 4, `CREATE VIEW targets AS SELECT target FROM jobs`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "jobs.db")
			seedOld(t, path, tt.version)
			db, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if _, err := db.Exec(tt.prepare); err != nil {
				t.Fatal(err)
			}
			jobs := func() (all string) {
				if err := db.QueryRow(`SELECT group_concat(id || ' ' || status || ' ' || request_hash) FROM jobs`).Scan(&all); err != nil {
					t.Fatal(err)
				}
				return all
			}
			before, rows := describe(t, db), jobs()
			s, err := Open(path, Options{})
			if err == nil {
				s.Close()
				t.Fatal("opened")
			}
			var version int
			if err := db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
				t.Fatal(err)
			}
			if version != tt.version || !slices.Equal(describe(t, db), before) || jobs() != rows {
				t.Errorf("file changed: version %d, %v", version, describe(t, db))
			}
		})
	}
}

func TestLease(t *testing.T) {
	const lease = 2 * 60 * 1e9
	tests := []struct {
		name  string
		steps []step
		token int
		want  error
	}{
		{"현재 임대", []step{claim}, 0, nil},
		{"만료 시각이 지난 임대는 반영 전에도 거절", []step{claim, advance(lease)}, 0, ErrLeaseLost},
		{"끝난 시도의 임대는 거절", []step{claim, finish(0, api.WorkerError, nil), claim}, 0, ErrLeaseLost},
		{"새 시도의 임대", []step{claim, finish(0, api.WorkerError, nil), claim}, 1, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			for _, s := range tt.steps {
				s(h)
			}
			if _, err := h.s.Lease(context.Background(), h.id, h.leases[tt.token]); !errors.Is(err, tt.want) {
				t.Errorf("err = %v, want %v", err, tt.want)
			}
		})
	}
}
