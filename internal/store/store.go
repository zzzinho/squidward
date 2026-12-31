// Package store 는 작업 테이블과 상태 전이, 호출자 키를 소유. SQL 은 이 패키지에만 위치.
package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/zzzinho/squidward/internal/api"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

var (
	ErrNotFound    = errors.New("job not found")
	ErrKeyConflict = errors.New("idempotency key reused with different content")
	ErrLeaseLost   = errors.New("lease token is not current")
	// ErrStateChanged 는 작업 상태가 조작의 전제와 다름.
	ErrStateChanged = errors.New("job status changed")
)

type Options struct {
	Lease       time.Duration
	TTL         time.Duration
	MaxAttempts int
	// Now 가 nil 이면 time.Now.
	Now func() time.Time
}

type Store struct {
	db      *sql.DB
	opts    Options
	dialect dialect
}

// dialect 는 두 DB 에서 다를 수밖에 없는 부분. SQL 문장의 나머지는 한 벌.
type dialect struct {
	// lock 은 트랜잭션의 첫 문장. 빈 값이면 연결 하나가 직렬화.
	lock      string
	txOptions *sql.TxOptions
	// expiry 는 만료 확인이 쓸 색인의 지정. SQLite 전용 문법.
	expiry string
	// like 는 영문 대소문자를 무시하는 부분 일치 연산자.
	like string
	// timeout 은 DB 접근 하나의 기한. 0 이면 없음.
	timeout time.Duration
}

var (
	sqliteDialect = dialect{expiry: "INDEXED BY jobs_expiry", like: "LIKE"}
	// 다른 격리 수준이면 잠금을 기다리기 전의 상태를 읽어 직렬화가 깨짐.
	postgresDialect = dialect{lock: postgresLock, txOptions: &sql.TxOptions{Isolation: sql.LevelReadCommitted}, like: "ILIKE",
		timeout: accessTimeout}
)

// State 는 로그에 남겨도 되는 작업 정보. Status 는 Finish 에서만 설정.
type State struct {
	Caller api.Caller
	Model  string
	Status api.Status
	// Attempts 는 차감된 시도 횟수.
	Attempts int
}

// schemaVersion 은 PRAGMA user_version 값. migrationFrom 부터 차례로 이전하고 그 밖의 버전의 파일은 거절.
const schemaVersion = migrationFrom + 4

const migrationFrom = 3

// migrations 는 migrationFrom 부터 버전을 하나씩 올리는 이전. 결과 스키마는 새로 만든 것과 같아야 함.
var migrations = [schemaVersion - migrationFrom]func(tx *sql.Tx, now time.Time) error{migrateV3, migrateV4, migrateV5, migrateV6}

func migrateV3(tx *sql.Tx, _ time.Time) error {
	_, err := tx.Exec(`
		ALTER TABLE jobs ADD COLUMN stream INTEGER NOT NULL DEFAULT 0;
		DROP INDEX jobs_queue;
		CREATE INDEX jobs_queue ON jobs (target, stream, caller, created_at) WHERE status = 'queued';
		ALTER TABLE turns RENAME TO turns_old;
		CREATE TABLE turns (
			target TEXT NOT NULL,
			stream INTEGER NOT NULL,
			caller TEXT NOT NULL,
			seq    INTEGER NOT NULL,
			PRIMARY KEY (target, stream, caller)
		);
		INSERT INTO turns (target, stream, caller, seq) SELECT target, 0, caller, seq FROM turns_old;
		DROP TABLE turns_old;`)
	return err
}

// migrateV4 는 세션 처리의 제거. 끝나지 않은 세션 작업은 failed, 끝난 작업과 시도 이력은 유지.
func migrateV4(tx *sql.Tx, now time.Time) error {
	const reason = "세션 처리 제거"
	if _, err := tx.Exec(`
		UPDATE attempts SET kind = ?, reason = ?, ended_at = ?
		WHERE ended_at IS NULL AND job_id IN (SELECT id FROM jobs WHERE target = 'session' AND status = 'running')`,
		api.TaskError, reason, now.UnixNano()); err != nil {
		return err
	}
	if _, err := tx.Exec(`
		UPDATE jobs SET status = 'failed', reason = ?, finished_at = ?, lease_token = NULL, lease_until = NULL
		WHERE target = 'session' AND status IN ('queued','running')`,
		reason, now.UnixNano()); err != nil {
		return err
	}
	if _, err := tx.Exec(`
		DROP INDEX jobs_queue;
		ALTER TABLE jobs DROP COLUMN target;
		CREATE INDEX jobs_queue ON jobs (stream, caller, created_at) WHERE status = 'queued';
		ALTER TABLE turns RENAME TO turns_old;
		CREATE TABLE turns (
			stream INTEGER NOT NULL,
			caller TEXT NOT NULL,
			seq    INTEGER NOT NULL,
			PRIMARY KEY (stream, caller)
		);
		INSERT INTO turns (stream, caller, seq) SELECT stream, caller, seq FROM turns_old WHERE target = 'worker';
		DROP TABLE turns_old;`); err != nil {
		return err
	}
	return rehash(tx)
}

// migrateV5 는 시도에 처리한 곳을 추가. 옛 시도는 모두 워커가 실행.
func migrateV5(tx *sql.Tx, _ time.Time) error {
	_, err := tx.Exec(`ALTER TABLE attempts ADD COLUMN source TEXT NOT NULL DEFAULT 'local'`)
	return err
}

// migrateV6 은 관리자 세션과 API 처리 상태의 표를 추가.
func migrateV6(tx *sql.Tx, _ time.Time) error {
	_, err := tx.Exec(sharedSchema)
	return err
}

// rehash 는 저장한 요청에서 request_hash 를 다시 계산. 업그레이드 뒤의 같은 멱등 키 재전송이 충돌이 되지 않기 위함.
func rehash(tx *sql.Tx) error {
	rows, err := tx.Query(`SELECT id, model, system, prompt, json_schema, stream FROM jobs WHERE idempotency_key IS NOT NULL`)
	if err != nil {
		return err
	}
	defer rows.Close()
	hashes := map[string]string{}
	for rows.Next() {
		var id string
		var req api.JobRequest
		var jsonSchema []byte
		if err := rows.Scan(&id, &req.Model, &req.System, &req.Prompt, &jsonSchema, &req.Stream); err != nil {
			return err
		}
		req.JSONSchema = jsonSchema
		if hashes[id], err = requestHash(req); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for id, hash := range hashes {
		if _, err := tx.Exec(`UPDATE jobs SET request_hash = ? WHERE id = ?`, hash, id); err != nil {
			return err
		}
	}
	return nil
}

func requestHash(req api.JobRequest) (string, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:]), nil
}

const schema = `
CREATE TABLE jobs (
	id                TEXT PRIMARY KEY,
	caller            TEXT NOT NULL,
	idempotency_key   TEXT,
	request_hash      TEXT NOT NULL,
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
CREATE INDEX jobs_queue ON jobs (stream, caller, created_at) WHERE status = 'queued';
-- 거의 모든 요청에서 도는 만료 확인이 대기 작업 전체를 읽지 않도록.
CREATE INDEX jobs_expiry ON jobs (expires_at) WHERE status = 'queued';
CREATE TABLE turns (
	stream INTEGER NOT NULL,
	caller TEXT NOT NULL,
	seq    INTEGER NOT NULL,
	PRIMARY KEY (stream, caller)
);
CREATE TABLE attempts (
	job_id        TEXT NOT NULL REFERENCES jobs (id),
	worker_name   TEXT NOT NULL,
	started_at    INTEGER NOT NULL,
	ended_at      INTEGER,
	kind          TEXT NOT NULL DEFAULT '',
	reason        TEXT NOT NULL DEFAULT '',
	input_tokens  INTEGER NOT NULL DEFAULT 0,
	output_tokens INTEGER NOT NULL DEFAULT 0,
	source        TEXT NOT NULL DEFAULT 'local'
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
);` + sharedSchema

// sharedSchema 는 프로세스의 메모리 대신 DB 에 두는 관리자 세션과 API 처리 상태. 새 파일과 이전이 함께 씀.
const sharedSchema = `
CREATE TABLE sessions (
	hash       TEXT PRIMARY KEY,
	expires_at INTEGER NOT NULL
);
CREATE TABLE api_state (
	id             INTEGER PRIMARY KEY CHECK (id = 1),
	configured     INTEGER NOT NULL,
	fallback       INTEGER NOT NULL,
	next_check     INTEGER,
	auth_failed_at INTEGER
);`

// Open 의 source 는 SQLite 파일 경로, 또는 postgres:// 나 postgresql:// 로 시작하는 접속 URL.
func Open(source string, opts Options) (*Store, error) {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	open, d := openSQLite, sqliteDialect
	if isPostgres(source) {
		open, d = func(url string, _ time.Time) (*sql.DB, error) { return openPostgres(url) }, postgresDialect
	}
	db, err := open(source, opts.Now())
	if err != nil {
		return nil, err
	}
	return &Store{db: db, opts: opts, dialect: d}, nil
}

func openSQLite(path string, now time.Time) (*sql.DB, error) {
	// 프롬프트가 평문으로 저장되므로 소유자 전용 권한.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := f.Close(); err != nil {
		return nil, err
	}
	// 트랜잭션을 시작할 때 쓰기 잠금. 같은 파일을 여는 프로세스가 둘일 때(관리자 화면 분리) 읽은 뒤에 쓰는 스키마 생성과 이전이 실패하지 않음.
	db, err := sql.Open("sqlite", path+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_txlock=immediate")
	if err != nil {
		return nil, err
	}
	// 연결 하나로 모든 트랜잭션을 직렬화.
	db.SetMaxOpenConns(1)
	err = initSchema(db, now)
	// 새 파일의 WAL 전환에는 busy_timeout 이 적용되지 않아, 동시에 처음 여는 프로세스가 있으면 다시 시도.
	for deadline := time.Now().Add(5 * time.Second); busy(err) && time.Now().Before(deadline); err = initSchema(db, now) {
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("database %s: %w", path, err)
	}
	return db, nil
}

func busy(err error) bool {
	var e *sqlite.Error
	return errors.As(err, &e) && e.Code()&0xff == sqlite3.SQLITE_BUSY
}

// initSchema 는 빈 파일에 스키마를 생성하고 옛 버전의 파일을 이전. 둘 다 한 트랜잭션.
func initSchema(db *sql.DB, now time.Time) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var version, objects int
	if err := tx.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		return err
	}
	if err := tx.QueryRow(`SELECT count(*) FROM sqlite_schema`).Scan(&objects); err != nil {
		return err
	}
	switch {
	case version == schemaVersion:
		return nil
	case version >= migrationFrom && version < schemaVersion:
		for v := version; v < schemaVersion; v++ {
			if err := migrations[v-migrationFrom](tx, now); err != nil {
				return fmt.Errorf("schema version %d to %d: %w", v, v+1, err)
			}
		}
	case version == 0 && objects == 0:
		if _, err := tx.Exec(schema); err != nil {
			return fmt.Errorf("create schema: %w", err)
		}
	default:
		return fmt.Errorf("스키마 버전 %d 은 지원하지 않음 (필요한 버전 %d, 이전 가능한 버전 %d 이상). 파일을 옮기거나 지운 뒤 다시 실행 필요", version, schemaVersion, migrationFrom)
	}
	if _, err := tx.Exec(fmt.Sprintf("PRAGMA user_version = %d", schemaVersion)); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) Close() error { return s.db.Close() }

// access 는 모든 DB 접근의 경계. fn 은 기한이 있는 자신의 ctx 만 사용.
func (s *Store) access(ctx context.Context, fn func(ctx context.Context) error) error {
	if s.dialect.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.dialect.timeout)
		defer cancel()
	}
	return hideAddress(fn(ctx))
}

// tx 는 지난 임대와 만료를 먼저 반영한 트랜잭션 안에서 fn 실행.
func (s *Store) tx(ctx context.Context, fn func(ctx context.Context, tx *sql.Tx, now time.Time) error) error {
	return s.access(ctx, func(ctx context.Context) error { return s.runTx(ctx, fn) })
}

func (s *Store) runTx(ctx context.Context, fn func(ctx context.Context, tx *sql.Tx, now time.Time) error) error {
	tx, err := s.db.BeginTx(ctx, s.dialect.txOptions)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if s.dialect.lock != "" {
		if _, err := tx.ExecContext(ctx, s.dialect.lock); err != nil {
			return fmt.Errorf("lock: %w", err)
		}
	}
	// 잠금을 기다린 뒤의 시각. 기다린 만큼 앞선 시각으로 임대를 판단하지 않기 위함.
	now := s.opts.Now()
	if err := s.sweep(ctx, tx, now); err != nil {
		return fmt.Errorf("sweep: %w", err)
	}
	// 거절 시에는 sweep 도 되돌림. 다음 호출이 같은 결과로 다시 반영.
	if err := fn(ctx, tx, now); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) sweep(ctx context.Context, tx *sql.Tx, now time.Time) error {
	exhausted := fmt.Sprintf("%d회 시도 소진: 임대 만료", s.opts.MaxAttempts)
	// 임대 만료도 시도 하나의 끝. 작업 상태를 바꾸기 전에 반영.
	if _, err := tx.ExecContext(ctx, `
		UPDATE attempts SET kind = $1, reason = '임대 만료',
			ended_at = (SELECT lease_until FROM jobs WHERE jobs.id = attempts.job_id)
		WHERE ended_at IS NULL AND job_id IN (SELECT id FROM jobs WHERE status = 'running' AND lease_until <= $2)`,
		LeaseExpired, now.UnixNano()); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `
		UPDATE jobs SET
			attempts = attempts + 1,
			finished_at = CASE WHEN attempts + 1 >= $1 THEN lease_until END,
			status = CASE WHEN attempts + 1 >= $1 THEN 'failed' ELSE 'queued' END,
			reason = CASE WHEN attempts + 1 >= $1 THEN $2 ELSE '임대 만료' END,
			lease_token = NULL, lease_until = NULL
		WHERE status = 'running' AND lease_until <= $3`,
		s.opts.MaxAttempts, exhausted, now.UnixNano())
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx,
		`UPDATE jobs `+s.dialect.expiry+` SET status = 'failed', reason = 'expired', finished_at = expires_at WHERE status = 'queued' AND expires_at <= $1`,
		now.UnixNano())
	return err
}

// Create 는 작업 등록. 멱등 키의 범위는 caller 하나.
func (s *Store) Create(ctx context.Context, caller api.Caller, req api.JobRequest, key string) (string, error) {
	hash, err := requestHash(req)
	if err != nil {
		return "", err
	}
	var id string
	err = s.tx(ctx, func(ctx context.Context, tx *sql.Tx, now time.Time) error {
		if key != "" {
			var oldHash string
			err := tx.QueryRowContext(ctx, `SELECT id, request_hash FROM jobs WHERE caller = $1 AND idempotency_key = $2`, caller, key).Scan(&id, &oldHash)
			switch {
			case err == nil && oldHash != hash:
				return ErrKeyConflict
			case err == nil:
				return nil
			case !errors.Is(err, sql.ErrNoRows):
				return err
			}
		}
		id = rand.Text()
		_, err := tx.ExecContext(ctx, `
			INSERT INTO jobs (id, caller, idempotency_key, request_hash, model, system, prompt, json_schema, stream, status, created_at, queued_at, expires_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'queued', $10, $11, $12)`,
			id, caller, sql.NullString{String: key, Valid: key != ""}, hash, req.Model, req.System, req.Prompt, []byte(req.JSONSchema), req.Stream,
			now.UnixNano(), now.UnixNano(), now.Add(s.opts.TTL).UnixNano())
		return err
	})
	if err != nil {
		return "", err
	}
	return id, nil
}

// Get 은 caller 의 작업만 조회. 다른 호출자의 작업은 없는 작업과 같은 ErrNotFound.
func (s *Store) Get(ctx context.Context, caller api.Caller, id string) (api.Job, error) {
	id = clean(id)
	var job api.Job
	err := s.tx(ctx, func(ctx context.Context, tx *sql.Tx, _ time.Time) error {
		var result sql.NullString
		var structured []byte
		// 작업을 끝낸 시도만 끝난 시각이 작업과 같음. 반납한 작업과 시도 없이 끝난 작업은 해당 없음.
		err := tx.QueryRowContext(ctx, `
			SELECT status, result, structured_output, reason,
				COALESCE((SELECT source FROM attempts WHERE job_id = jobs.id AND ended_at = jobs.finished_at ORDER BY rowid DESC LIMIT 1), '')
			FROM jobs WHERE id = $1 AND caller = $2`, id, caller).
			Scan(&job.Status, &result, &structured, &job.Reason, &job.Source)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if result.Valid {
			job.Result = &result.String
		}
		job.StructuredOutput = structured
		return nil
	})
	return job, err
}

// nextJobRow 는 차례인 호출자의 가장 먼저 등록된 queued 작업. {stream} 은 nextJobRows 에서 채움.
// 대기 중인 호출자를 jobs_queue 에서 하나씩 건너뛰며 찾아, 비용이 대기 작업 수가 아닌 호출자 수에 비례.
const nextJobRow = `
	WITH RECURSIVE waiting (caller) AS (
		SELECT min(caller) FROM jobs WHERE status = 'queued' AND stream = {stream}
		UNION ALL
		SELECT (SELECT min(caller) FROM jobs WHERE status = 'queued' AND stream = {stream} AND caller > waiting.caller)
		FROM waiting WHERE caller IS NOT NULL
	)
	SELECT j.rowid FROM waiting
	JOIN jobs j ON j.rowid = (
		SELECT rowid FROM jobs WHERE status = 'queued' AND stream = {stream} AND caller = waiting.caller
		ORDER BY created_at, rowid LIMIT 1)
	LEFT JOIN turns t ON t.stream = {stream} AND t.caller = waiting.caller
	ORDER BY COALESCE(t.seq, 0), j.created_at, j.rowid LIMIT 1`

// nextJobRows 는 stream 별 nextJobRow. 값을 바인딩하면 SQLite 의 문장 컴파일 시간이 두 배라 상수로 넣음.
var nextJobRows = map[bool]string{
	false: strings.ReplaceAll(nextJobRow, "{stream}", "FALSE"),
	true:  strings.ReplaceAll(nextJobRow, "{stream}", "TRUE"),
}

// Claim 은 queued 작업 중 stream 이 같은 것 하나를 임대. 없으면 nil.
// 호출자를 번갈아 배정. 마지막 배정이 가장 오래된 호출자(없으면 먼저)의 등록 순서상 첫 작업. 차례는 stream 별.
func (s *Store) Claim(ctx context.Context, stream bool, workerID string) (*api.Claim, State, error) {
	return s.claim(ctx, stream, workerID, api.SourceLocal)
}

// ClaimAPI 는 서버가 API 로 처리할 작업의 Claim. 차례와 임대는 워커와 같음.
func (s *Store) ClaimAPI(ctx context.Context, stream bool) (*api.Claim, State, error) {
	return s.claim(ctx, stream, "", api.SourceAPI)
}

// LeaseDuration 은 임대를 연장해야 하는 주기의 기준.
func (s *Store) LeaseDuration() time.Duration { return s.opts.Lease }

func (s *Store) claim(ctx context.Context, stream bool, workerID string, source api.Source) (*api.Claim, State, error) {
	workerID = clean(workerID)
	var claim *api.Claim
	var state State
	err := s.tx(ctx, func(ctx context.Context, tx *sql.Tx, now time.Time) error {
		c := api.Claim{LeaseToken: rand.Text()}
		var row int64
		err := tx.QueryRowContext(ctx, nextJobRows[stream]).Scan(&row)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		var jsonSchema []byte
		if err := tx.QueryRowContext(ctx, `
			UPDATE jobs SET status = 'running', lease_token = $1, lease_until = $2 WHERE rowid = $3
			RETURNING id, caller, model, system, prompt, json_schema, stream, attempts`,
			c.LeaseToken, now.Add(s.opts.Lease).UnixNano(), row).
			Scan(&c.ID, &c.Caller, &c.Request.Model, &c.Request.System, &c.Request.Prompt, &jsonSchema, &c.Request.Stream, &state.Attempts); err != nil {
			return err
		}
		// 시각 대신 순번. 시계가 되돌아가거나 같은 값이어도 차례가 유지됨.
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO turns (stream, caller, seq) VALUES ($1, $2, (SELECT COALESCE(max(seq), 0) + 1 FROM turns))
			ON CONFLICT (stream, caller) DO UPDATE SET seq = excluded.seq`, stream, c.Caller); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO attempts (job_id, worker_name, started_at, source)
			VALUES ($1, COALESCE((SELECT name FROM workers WHERE id = $2), ''), $3, $4)`,
			c.ID, workerID, now.UnixNano(), source); err != nil {
			return err
		}
		c.Request.JSONSchema = jsonSchema
		state.Caller, state.Model = c.Caller, c.Request.Model
		claim = &c
		return nil
	})
	if err != nil {
		return nil, State{}, err
	}
	return claim, state, nil
}

// Lease 는 token 이 현재 임대일 때의 만료 시각. 조각마다 불리므로 sweep 없이 읽기만.
func (s *Store) Lease(ctx context.Context, id, token string) (time.Time, error) {
	var until int64
	err := s.access(ctx, func(ctx context.Context) error {
		return s.db.QueryRowContext(ctx,
			`SELECT lease_until FROM jobs WHERE id = $1 AND status = 'running' AND lease_token = $2 AND lease_until > $3`,
			clean(id), clean(token), s.opts.Now().UnixNano()).Scan(&until)
	})
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, ErrLeaseLost
	}
	if err != nil {
		return time.Time{}, err
	}
	return time.Unix(0, until), nil
}

func (s *Store) Heartbeat(ctx context.Context, id, token string) error {
	id, token = clean(id), clean(token)
	return s.tx(ctx, func(ctx context.Context, tx *sql.Tx, now time.Time) error {
		res, err := tx.ExecContext(ctx,
			`UPDATE jobs SET lease_until = $1 WHERE id = $2 AND status = 'running' AND lease_token = $3`,
			now.Add(s.opts.Lease).UnixNano(), id, token)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return ErrLeaseLost
		}
		return nil
	})
}

func (s *Store) Finish(ctx context.Context, id, token string, o api.Outcome) (State, error) {
	id, token = clean(id), clean(token)
	// 저장할 수 없는 글 때문에 보고가 실패하면 같은 작업이 끝없이 다시 실행됨.
	o.Result, o.Reason = clean(o.Result), clean(o.Reason)
	if o.StructuredOutput != nil {
		o.StructuredOutput = []byte(clean(string(o.StructuredOutput)))
	}
	var state State
	err := s.tx(ctx, func(ctx context.Context, tx *sql.Tx, now time.Time) error {
		err := tx.QueryRowContext(ctx,
			`SELECT caller, model, attempts FROM jobs WHERE id = $1 AND status = 'running' AND lease_token = $2`, id, token).
			Scan(&state.Caller, &state.Model, &state.Attempts)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrLeaseLost
		}
		if err != nil {
			return err
		}
		var result sql.NullString
		var structured []byte
		reason := truncate(o.Reason, 500)
		switch o.Kind {
		case api.Success:
			state.Status, reason = api.Succeeded, ""
			result = sql.NullString{String: o.Result, Valid: true}
			structured = o.StructuredOutput
		case api.TaskError:
			state.Status = api.Failed
		case api.TransientError:
			state.Attempts++
			state.Status = api.Queued
			if state.Attempts >= s.opts.MaxAttempts {
				state.Status = api.Failed
				reason = fmt.Sprintf("%d회 시도 소진: %s", s.opts.MaxAttempts, reason)
			}
		case api.WorkerError:
			state.Status = api.Queued
		default:
			return fmt.Errorf("unknown outcome kind %q", o.Kind)
		}
		var finished sql.NullInt64
		if state.Status != api.Queued {
			finished = sql.NullInt64{Int64: now.UnixNano(), Valid: true}
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE attempts SET ended_at = $1, kind = $2, reason = $3, input_tokens = $4, output_tokens = $5
			WHERE job_id = $6 AND ended_at IS NULL`,
			now.UnixNano(), o.Kind, truncate(o.Reason, 500), tokens(o.InputTokens), tokens(o.OutputTokens), id); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `
			UPDATE jobs SET status = $1, attempts = $2, finished_at = $3, result = $4, structured_output = $5, reason = $6,
				lease_token = NULL, lease_until = NULL
			WHERE id = $7`, state.Status, state.Attempts, finished, result, structured, reason, id)
		return err
	})
	if err != nil {
		return State{}, err
	}
	return state, nil
}

// clean 은 저장하고 비교할 수 있는 글. PostgreSQL 의 TEXT 는 NUL 과 UTF-8 이 아닌 값을 거절.
func clean(s string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "\uFFFD")
}

// tokens 는 합계가 정수 범위를 넘지 않게 제한한 토큰 수.
func tokens(n int) int { return min(max(n, 0), math.MaxInt32) }

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	for max > 0 && !utf8.RuneStart(s[max]) {
		max--
	}
	return s[:max]
}
