// Package storetest 는 시험마다 빈 DB 하나를 준비. store 의 내부 시험도 쓰므로 store 를 import 하지 않음.
package storetest

import (
	"crypto/rand"
	"database/sql"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"
)

// Env 가 PostgreSQL 접속 URL 이면 시험은 PostgreSQL, 비어 있으면 SQLite.
const Env = "SQUIDWARD_TEST_DATABASE_URL"

// Source 는 store.Open 에 넘길 빈 DB. PostgreSQL 은 새 스키마이며 시험이 끝나면 삭제.
func Source(t testing.TB) string {
	t.Helper()
	base := os.Getenv(Env)
	if base == "" {
		return filepath.Join(t.TempDir(), "jobs.db")
	}
	u, err := url.Parse(base)
	if err != nil {
		t.Fatalf("%s is not a URL", Env)
	}
	db, err := sql.Open("pgx", base)
	if err != nil {
		t.Fatal(err)
	}
	schema := "sqw_test_" + strings.ToLower(rand.Text())
	if _, err := db.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatal(err)
	}
	// 시험의 Cleanup 은 등록의 역순이라 DB 를 닫은 뒤에 삭제.
	t.Cleanup(func() {
		defer db.Close()
		if _, err := db.Exec("DROP SCHEMA " + schema + " CASCADE"); err != nil {
			t.Error(err)
		}
	})
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return u.String()
}
