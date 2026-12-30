package store

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/store/storetest"
)

var options = Options{Lease: time.Minute, TTL: time.Hour, MaxAttempts: 3}

func openStore(t *testing.T, source string) *Store {
	t.Helper()
	s, err := Open(source, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func openRaw(t *testing.T, source string) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", source)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func withParam(t *testing.T, source, key, value string) string {
	t.Helper()
	u, err := url.Parse(source)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set(key, value)
	u.RawQuery = q.Encode()
	return u.String()
}

func count(t *testing.T, db *sql.DB, query string, args ...any) (n int) {
	t.Helper()
	if err := db.QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func create(t *testing.T, s *Store) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := s.Create(ctx, blog, api.JobRequest{Model: "m", Prompt: "p"}, "")
	return err
}

// holdLock 은 source 의 스키마에서 Store 의 트랜잭션 하나가 도는 상태.
func holdLock(t *testing.T, source string) {
	t.Helper()
	tx, err := openRaw(t, source).Begin()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tx.Rollback() })
	if _, err := tx.Exec(postgresLock); err != nil {
		t.Fatal(err)
	}
}

// PostgreSQL 에만 있는 성질.
func TestPostgres(t *testing.T) {
	if os.Getenv(storetest.Env) == "" {
		t.Skip(storetest.Env + " 없음")
	}
	tests := []struct {
		name  string
		check func(t *testing.T, source string)
	}{
		{"동시에 처음 시작해도 모두 성공", func(t *testing.T, source string) {
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					s, err := Open(source, options)
					if err != nil {
						t.Error(err)
						return
					}
					s.Close()
				})
			}
			wg.Wait()
		}},
		{"여러 Store 가 같은 작업을 두 번 배정하지 않고, 연결은 Store 마다 2개 이하", func(t *testing.T, source string) {
			const jobs, stores = 40, 4
			source = withParam(t, source, "application_name", t.Name()[len(t.Name())-20:])
			first := openStore(t, source)
			k, err := first.IssueKey(context.Background(), blog)
			if err != nil {
				t.Fatal(err)
			}
			for range jobs {
				if err := create(t, first); err != nil {
					t.Fatal(err)
				}
			}
			var mu sync.Mutex
			claimed := map[string]int{}
			var wg sync.WaitGroup
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			for range stores {
				s := openStore(t, source)
				// 잠금 없이 읽는 Authenticate 와 Lease 가 트랜잭션과 섞여도 교착 없음.
				for range 3 {
					wg.Go(func() {
						for {
							if _, err := s.Authenticate(ctx, k.Secret); err != nil {
								t.Error(err)
								return
							}
							c, _, err := s.Claim(ctx, false, "")
							if err != nil {
								t.Error(err)
								return
							}
							if c == nil {
								return
							}
							if _, err := s.Lease(ctx, c.ID, c.LeaseToken); err != nil {
								t.Error(err)
								return
							}
							mu.Lock()
							claimed[c.ID]++
							mu.Unlock()
						}
					})
				}
			}
			wg.Wait()
			for id, n := range claimed {
				if n != 1 {
					t.Errorf("job %s claimed %d times", id, n)
				}
			}
			if len(claimed) != jobs {
				t.Errorf("claimed %d jobs, want %d", len(claimed), jobs)
			}
			n := count(t, openRaw(t, source), `SELECT count(*) FROM pg_stat_activity WHERE application_name = $1 AND pid <> pg_backend_pid()`,
				t.Name()[len(t.Name())-20:])
			if n > maxConns*(stores+1) {
				t.Errorf("%d connections", n)
			}
		}},
		{"같은 스키마의 다른 트랜잭션이 끝날 때까지 대기", func(t *testing.T, source string) {
			s := openStore(t, source)
			holdLock(t, source)
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()
			if _, err := s.Create(ctx, blog, api.JobRequest{Model: "m", Prompt: "p"}, ""); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("err = %v", err)
			}
		}},
		{"다른 스키마의 트랜잭션은 기다리지 않음", func(t *testing.T, source string) {
			s := openStore(t, source)
			other := storetest.Source(t)
			openStore(t, other)
			holdLock(t, other)
			if err := create(t, s); err != nil {
				t.Error(err)
			}
		}},
		{"연결이 끊겨도 다시 열지 않고 회복", func(t *testing.T, source string) {
			const app = "sqw_test_reconnect"
			s := openStore(t, withParam(t, source, "application_name", app))
			if err := create(t, s); err != nil {
				t.Fatal(err)
			}
			if n := count(t, openRaw(t, source), `SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE application_name = $1`, app); n == 0 {
				t.Fatal("no connection to terminate")
			}
			var err error
			for range 20 {
				if err = create(t, s); err == nil {
					return
				}
				time.Sleep(100 * time.Millisecond)
			}
			t.Error(err)
		}},
		{"지원하지 않는 버전은 거절", func(t *testing.T, source string) {
			openStore(t, source)
			if _, err := openRaw(t, source).Exec(`UPDATE squidward_schema SET version = 99`); err != nil {
				t.Fatal(err)
			}
			if s, err := Open(source, options); err == nil {
				s.Close()
				t.Error("opened")
			}
		}},
		{"다른 프로그램의 표는 그대로", func(t *testing.T, source string) {
			db := openRaw(t, source)
			if _, err := db.Exec(`CREATE TABLE other (x BIGINT); INSERT INTO other VALUES (7)`); err != nil {
				t.Fatal(err)
			}
			openStore(t, source)
			if n := count(t, db, `SELECT x FROM other`); n != 7 {
				t.Errorf("x = %d", n)
			}
		}},
		{"이름이 겹치는 표가 있으면 거절하고 아무것도 만들지 않음", func(t *testing.T, source string) {
			db := openRaw(t, source)
			if _, err := db.Exec(`CREATE TABLE workers (x BIGINT)`); err != nil {
				t.Fatal(err)
			}
			if s, err := Open(source, options); err == nil {
				s.Close()
				t.Fatal("opened")
			}
			if n := count(t, db, `SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema()`); n != 1 {
				t.Errorf("%d columns", n)
			}
		}},
		{"표와 열이 SQLite 와 같음", func(t *testing.T, source string) {
			columns := func(db *sql.DB, query string) (all []string) {
				rows, err := db.Query(query)
				if err != nil {
					t.Fatal(err)
				}
				defer rows.Close()
				for rows.Next() {
					var c string
					if err := rows.Scan(&c); err != nil {
						t.Fatal(err)
					}
					all = append(all, c)
				}
				slices.Sort(all)
				return all
			}
			lite := openStore(t, t.TempDir()+"/jobs.db")
			openStore(t, source)
			want := columns(lite.db, `SELECT m.name || '.' || c.name FROM sqlite_schema m, pragma_table_info(m.name) c WHERE m.type = 'table'`)
			got := columns(openRaw(t, source), `SELECT table_name || '.' || column_name FROM information_schema.columns
				WHERE table_schema = current_schema() AND column_name <> 'rowid' AND table_name <> 'squidward_schema'`)
			if !slices.Equal(got, want) {
				t.Errorf("postgres %q\nsqlite %q", got, want)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.check(t, storetest.Source(t)) })
	}
}

// 접속 실패의 오류에는 URL, 계정, 비밀번호, DB 이름이 없음.
func TestPostgresErrorsHideURL(t *testing.T) {
	tests := []struct {
		name string
		url  string
	}{
		{"해석할 수 없는 URL", "postgres://sqwuser:hunter2@127.0.0.1:port/sqwdb"},
		{"접속할 수 없는 주소", "postgres://sqwuser:hunter2@127.0.0.1:1/sqwdb"},
		{"없는 호스트", "postgres://sqwuser:hunter2@db.invalid/sqwdb"},
	}
	if base := os.Getenv(storetest.Env); base != "" {
		u, err := url.Parse(base)
		if err != nil {
			t.Fatal(err)
		}
		u.User = url.UserPassword("sqwuser", "hunter2")
		tests = append(tests, struct{ name, url string }{"틀린 계정", u.String()})
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, err := Open(tt.url, options)
			if err == nil {
				s.Close()
				t.Fatal("opened")
			}
			for _, secret := range []string{"hunter2", "sqwuser", "sqwdb", "127.0.0.1", "db.invalid"} {
				if strings.Contains(err.Error(), secret) {
					t.Errorf("error has %q: %v", secret, err)
				}
			}
		})
	}
}
