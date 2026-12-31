package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// APIState 는 API 를 처리하는 서버가 기록하고 관리자 화면이 읽는 API 처리의 상태.
type APIState struct {
	Configured bool
	// Local 은 크레딧 소진으로 로컬 워커가 처리하는 상태.
	Local bool
	// NextCheck 는 Local 에서 다음으로 API 를 시험하는 시각. 지났으면 다음 작업으로 시험.
	NextCheck time.Time
	// AuthFailedAt 은 마지막 인증 실패. 이후에 성공한 호출이 있으면 빈 값.
	AuthFailedAt time.Time
}

func (s *Store) SaveAPIState(ctx context.Context, state APIState) error {
	return s.tx(ctx, func(ctx context.Context, tx *sql.Tx, _ time.Time) error {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO api_state (id, configured, fallback, next_check, auth_failed_at) VALUES (1, $1, $2, $3, $4)
			ON CONFLICT (id) DO UPDATE SET configured = excluded.configured, fallback = excluded.fallback,
				next_check = excluded.next_check, auth_failed_at = excluded.auth_failed_at`,
			state.Configured, state.Local, nanos(&state.NextCheck), nanos(&state.AuthFailedAt))
		return err
	})
}

// apiState 는 기록한 적이 없으면 빈 값.
func apiState(ctx context.Context, tx *sql.Tx) (APIState, error) {
	var state APIState
	var next, failed sql.NullInt64
	err := tx.QueryRowContext(ctx, `SELECT configured, fallback, next_check, auth_failed_at FROM api_state WHERE id = 1`).
		Scan(&state.Configured, &state.Local, &next, &failed)
	if errors.Is(err, sql.ErrNoRows) {
		return APIState{}, nil
	}
	state.NextCheck, state.AuthFailedAt = fromNanos(next), fromNanos(failed)
	return state, err
}

// CreateSession 은 관리자 로그인 세션 하나를 저장하고 만료된 것을 정리. hash 는 세션 ID 의 원문이 아닌 값.
func (s *Store) CreateSession(ctx context.Context, hash string, expires time.Time) error {
	return s.tx(ctx, func(ctx context.Context, tx *sql.Tx, now time.Time) error {
		if _, err := tx.ExecContext(ctx, `DELETE FROM sessions WHERE expires_at <= $1`, now.UnixNano()); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO sessions (hash, expires_at) VALUES ($1, $2)`, hash, expires.UnixNano())
		return err
	})
}

// SessionExpiry 는 없는 세션이면 빈 값. 관리자 화면의 모든 요청에서 돌아 sweep 없이 읽기만.
func (s *Store) SessionExpiry(ctx context.Context, hash string) (time.Time, error) {
	var expires sql.NullInt64
	err := s.access(ctx, func(ctx context.Context) error {
		return s.db.QueryRowContext(ctx, `SELECT expires_at FROM sessions WHERE hash = $1`, hash).Scan(&expires)
	})
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, nil
	}
	return fromNanos(expires), err
}

func (s *Store) DeleteSession(ctx context.Context, hash string) error {
	return s.tx(ctx, func(ctx context.Context, tx *sql.Tx, _ time.Time) error {
		_, err := tx.ExecContext(ctx, `DELETE FROM sessions WHERE hash = $1`, hash)
		return err
	})
}
