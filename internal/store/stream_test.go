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

	"github.com/zzzinho/squidward/internal/api"
)

// schemaV3 은 배포된 버전 3 의 스키마. 바꾸지 않음.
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

// seedV3 는 버전 3 파일에 상태별 작업, 키, 시도, 차례를 기록.
func seedV3(t *testing.T, path string, version int) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// request_hash 는 버전 3 이 stream 없는 요청에 저장한 값.
	hash := hashKey(`{"target":"worker","model":"m","prompt":"p"}`)
	const far = int64(1) << 62
	exec := func(query string, args ...any) {
		if _, err := db.Exec(query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(schemaV3 + fmt.Sprintf("\nPRAGMA user_version = %d;", version))
	exec(`INSERT INTO keys (id, caller, hash, hint, created_at) VALUES ('k', 'blog', ?, 'cret', 1)`, hashKey("sqw_secret"))
	insert := `INSERT INTO jobs (id, caller, idempotency_key, request_hash, target, model, system, prompt, status, lease_token, lease_until, created_at, queued_at, expires_at, result)
		VALUES (?, ?, ?, ?, 'worker', 'm', '', ?, ?, ?, ?, ?, ?, ?, ?)`
	exec(insert, "done", "blog", "idem", hash, "p", "succeeded", nil, nil, 1, 1, far, "r")
	exec(insert, "running", "blog", nil, "", "running", "running", "lease", far, 2, 2, far, nil)
	exec(insert, "blog-next", "blog", nil, "", "blog-next", "queued", nil, nil, 3, 3, far, nil)
	exec(insert, "report-next", "report", nil, "", "report-next", "queued", nil, nil, 4, 4, far, nil)
	exec(`INSERT INTO attempts (job_id, worker_name, started_at) VALUES ('running', 'w', 2)`)
	exec(`INSERT INTO turns (target, caller, seq) VALUES ('worker', 'blog', 7)`)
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
		out = append(out, strings.ReplaceAll(strings.Join(strings.Fields(s), " "), ", ", ","))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestMigrateFromVersion3(t *testing.T) {
	ctx := context.Background()
	open := func(t *testing.T) *Store {
		path := filepath.Join(t.TempDir(), "jobs.db")
		seedV3(t, path, 3)
		s, err := Open(path, Options{Lease: 1e12, TTL: 1e15, MaxAttempts: 3})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}
	tests := []struct {
		name  string
		check func(t *testing.T, s *Store)
	}{
		{"새로 만든 파일과 같은 스키마", func(t *testing.T, s *Store) {
			fresh := newHarness(t).s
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
			id, err := s.Create(ctx, blog, api.JobRequest{Model: "m", Prompt: "p"}, "idem")
			if err != nil || id != "done" {
				t.Fatalf("got %q %v", id, err)
			}
			job, err := s.Get(ctx, blog, id)
			if err != nil || job.Status != api.Succeeded || *job.Result != "r" {
				t.Errorf("got %+v %v", job, err)
			}
		}},
		{"실행 중인 임대와 시도 기록 유지", func(t *testing.T, s *Store) {
			if _, err := s.Finish(ctx, "running", "lease", api.Outcome{Kind: api.Success}); err != nil {
				t.Fatal(err)
			}
			d, err := s.Detail(ctx, "running")
			if err != nil || len(d.History) != 1 || d.History[0].WorkerName != "w" || d.Request.Stream {
				t.Errorf("got %+v %v", d, err)
			}
		}},
		{"차례 유지", func(t *testing.T, s *Store) {
			for _, want := range []string{"report-next", "blog-next"} {
				c, _, err := s.Claim(ctx, api.TargetWorker, false, "", "")
				if err != nil || c == nil || c.ID != want {
					t.Fatalf("got %+v %v, want %s", c, err, want)
				}
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.check(t, open(t)) })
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
		{"새 버전이 만든 파일은 거절", 5, ""},
		{"이전이 도중에 실패하면 버전 3 그대로", 3, `CREATE TABLE turns_old (x)`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "jobs.db")
			seedV3(t, path, tt.version)
			db, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if _, err := db.Exec(tt.prepare); err != nil {
				t.Fatal(err)
			}
			before := describe(t, db)
			s, err := Open(path, Options{})
			if err == nil {
				s.Close()
				t.Fatal("opened")
			}
			var version int
			if err := db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
				t.Fatal(err)
			}
			if version != tt.version || !slices.Equal(describe(t, db), before) {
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
