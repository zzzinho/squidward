package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
)

// maxConns 는 프로세스 하나의 PostgreSQL 연결 상한. 역할별 연결 한도가 작은 DB 도 대상.
const maxConns = 2

const connectTimeout = 10 * time.Second

// accessTimeout 은 연결 대기부터 커밋까지의 기한. 상대가 알림 없이 사라진 연결은 읽기가 스스로 끝나지 않음.
const accessTimeout = 30 * time.Second

// postgresLock 은 SQLite 의 연결 하나와 같은 직렬화. 모든 트랜잭션의 첫 문장.
// 잠금 키를 스키마 이름에서 만들어 다른 스키마의 설치끼리는 기다리지 않음.
// 잠금을 쥔 채 사라진 프로세스가 나머지를 계속 막지 않도록, 멈춘 트랜잭션은 DB 가 끊음.
const postgresLock = `SELECT set_config('idle_in_transaction_session_timeout', '30s', true),
	pg_advisory_xact_lock(hashtextextended('squidward:' || current_schema(), 0))`

// postgresSchema 는 SQLite 의 schema 와 같은 표와 열. rowid 는 SQLite 가 자동으로 두는 열.
const postgresSchema = `
CREATE TABLE jobs (
	rowid             BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
	id                TEXT PRIMARY KEY,
	caller            TEXT COLLATE "C" NOT NULL,
	idempotency_key   TEXT,
	request_hash      TEXT NOT NULL,
	model             TEXT NOT NULL,
	system            TEXT NOT NULL,
	prompt            TEXT NOT NULL,
	json_schema       TEXT,
	status            TEXT NOT NULL CHECK (status IN ('queued','running','succeeded','failed')),
	attempts          BIGINT NOT NULL DEFAULT 0,
	lease_token       TEXT,
	lease_until       BIGINT,
	created_at        BIGINT NOT NULL,
	queued_at         BIGINT NOT NULL,
	expires_at        BIGINT NOT NULL,
	finished_at       BIGINT,
	result            TEXT,
	structured_output TEXT,
	reason            TEXT NOT NULL DEFAULT '',
	stream            BOOLEAN NOT NULL DEFAULT FALSE,
	UNIQUE (caller, idempotency_key)
);
CREATE INDEX jobs_status ON jobs (status, created_at);
CREATE INDEX jobs_created ON jobs (created_at);
CREATE INDEX jobs_caller ON jobs (caller, created_at);
CREATE INDEX jobs_queue ON jobs (stream, caller, created_at, rowid) WHERE status = 'queued';
CREATE INDEX jobs_expiry ON jobs (expires_at) WHERE status = 'queued';
CREATE TABLE turns (
	stream BOOLEAN NOT NULL,
	caller TEXT COLLATE "C" NOT NULL,
	seq    BIGINT NOT NULL,
	PRIMARY KEY (stream, caller)
);
CREATE TABLE attempts (
	rowid         BIGINT GENERATED ALWAYS AS IDENTITY,
	job_id        TEXT NOT NULL REFERENCES jobs (id),
	worker_name   TEXT NOT NULL,
	started_at    BIGINT NOT NULL,
	ended_at      BIGINT,
	kind          TEXT NOT NULL DEFAULT '',
	reason        TEXT NOT NULL DEFAULT '',
	input_tokens  BIGINT NOT NULL DEFAULT 0,
	output_tokens BIGINT NOT NULL DEFAULT 0,
	source        TEXT NOT NULL DEFAULT 'local'
);
CREATE INDEX attempts_job ON attempts (job_id);
CREATE TABLE workers (
	id               TEXT PRIMARY KEY,
	name             TEXT COLLATE "C" NOT NULL,
	version          TEXT NOT NULL,
	runner_version   TEXT NOT NULL,
	login_expires_at BIGINT,
	state            TEXT NOT NULL,
	state_until      BIGINT,
	reason           TEXT NOT NULL,
	last_seen        BIGINT NOT NULL
);
CREATE TABLE keys (
	rowid        BIGINT GENERATED ALWAYS AS IDENTITY,
	id           TEXT PRIMARY KEY,
	caller       TEXT COLLATE "C" NOT NULL,
	hash         TEXT NOT NULL UNIQUE,
	hint         TEXT NOT NULL,
	created_at   BIGINT NOT NULL,
	last_used_at BIGINT,
	revoked_at   BIGINT
);
CREATE TABLE sessions (
	hash       TEXT PRIMARY KEY,
	expires_at BIGINT NOT NULL
);
CREATE TABLE api_state (
	id             BIGINT PRIMARY KEY CHECK (id = 1),
	configured     BOOLEAN NOT NULL,
	fallback       BOOLEAN NOT NULL,
	next_check     BIGINT,
	auth_failed_at BIGINT
);
CREATE TABLE squidward_schema (version BIGINT NOT NULL);`

// isPostgres 는 source 가 파일 경로가 아닌 접속 URL 인지.
func isPostgres(source string) bool {
	return strings.HasPrefix(source, "postgres://") || strings.HasPrefix(source, "postgresql://")
}

// openPostgres 의 오류에는 URL 과 그 부분(계정, 주소, DB 이름)을 싣지 않음.
func openPostgres(url string) (*sql.DB, error) {
	cfg, err := pgx.ParseConfig(url)
	if err != nil {
		return nil, errors.New("PostgreSQL 접속 URL 을 해석할 수 없음")
	}
	if cfg.ConnectTimeout == 0 {
		cfg.ConnectTimeout = connectTimeout
	}
	db := sql.OpenDB(redacted{stdlib.GetConnector(*cfg)})
	db.SetMaxOpenConns(maxConns)
	db.SetMaxIdleConns(maxConns)
	ctx, cancel := context.WithTimeout(context.Background(), accessTimeout)
	defer cancel()
	if err := initPostgres(ctx, db); err != nil {
		db.Close()
		return nil, fmt.Errorf("postgres database: %w", hideAddress(err))
	}
	return db, nil
}

// redacted 는 접속 오류에서 접속 정보를 뺌. pgx 의 오류에는 계정, DB 이름, 주소가 포함.
type redacted struct{ driver.Connector }

func (r redacted) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := r.Connector.Connect(ctx)
	if err != nil {
		return nil, connectError(err)
	}
	return conn, nil
}

// hideAddress 는 맺은 연결이 끊긴 오류에서 두 끝의 주소를 뺌. 나머지 오류는 그대로.
func hideAddress(err error) error {
	var network *net.OpError
	if errors.As(err, &network) {
		return connectError(err)
	}
	return err
}

func connectError(err error) error {
	var server *pgconn.PgError
	var network *net.OpError
	var lookup *net.DNSError
	switch {
	case errors.As(err, &server):
		return fmt.Errorf("database connection refused: SQLSTATE %s", server.Code)
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("database connection: %w", context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("database connection: %w", context.DeadlineExceeded)
	case errors.As(err, &lookup):
		return errors.New("database connection failed: host lookup")
	case errors.As(err, &network):
		return fmt.Errorf("database connection failed: %w", network.Err)
	}
	return errors.New("database connection failed")
}

// initPostgres 는 빈 스키마에 표를 생성. 확인과 생성이 한 잠금 안이라 동시에 시작해도 한 번만 생성.
// 이 프로그램의 표가 없는 스키마의 다른 표는 그대로 두며, 이름이 겹치면 아무것도 만들지 않고 실패.
func initPostgres(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var named bool
	if err := tx.QueryRowContext(ctx, `SELECT current_schema() IS NOT NULL`).Scan(&named); err != nil {
		return err
	}
	if !named {
		return errors.New("search_path 에 사용할 스키마 없음")
	}
	if _, err := tx.ExecContext(ctx, postgresLock); err != nil {
		return err
	}
	var created bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_tables WHERE schemaname = current_schema() AND tablename = 'squidward_schema')`).
		Scan(&created); err != nil {
		return err
	}
	if !created {
		if _, err := tx.ExecContext(ctx, postgresSchema); err != nil {
			return fmt.Errorf("create schema: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO squidward_schema (version) VALUES ($1)`, schemaVersion); err != nil {
			return err
		}
		return tx.Commit()
	}
	var version int
	if err := tx.QueryRowContext(ctx, `SELECT version FROM squidward_schema`).Scan(&version); err != nil {
		return err
	}
	if version != schemaVersion {
		return fmt.Errorf("스키마 버전 %d 은 지원하지 않음 (필요한 버전 %d)", version, schemaVersion)
	}
	return nil
}
