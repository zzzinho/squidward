package main

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/zzzinho/squidward/internal/store"
	"github.com/zzzinho/squidward/internal/store/storetest"
)

// serverLog 는 마지막 listener 의 시작 기록에서 서버를 종료.
type serverLog struct {
	strings.Builder
	stop context.CancelFunc
}

func (l *serverLog) Write(p []byte) (int, error) {
	n, err := l.Builder.Write(p)
	if strings.Contains(string(p), `msg="admin listening"`) {
		l.stop()
	}
	return n, err
}

// useDatabase 는 시험의 빈 DB 를 서버가 쓰도록 설정. 실행한 셸의 SQUIDWARD_DATABASE_URL 은 무시.
func useDatabase(t *testing.T) string {
	source := storetest.Source(t)
	url := ""
	if strings.Contains(source, "://") {
		url = source
	}
	t.Setenv(databaseURLEnv, url)
	return source
}

// fileFlag 는 --db 의 값. 접속 URL 은 플래그로 받지 않음.
func fileFlag(source string) string {
	if strings.Contains(source, "://") {
		return "unused.db"
	}
	return source
}

func TestServerStartsWithoutKeys(t *testing.T) {
	const hint = "issue one on the API keys page"
	tests := []struct {
		name   string
		keys   int
		revoke bool
		hinted bool
	}{
		{"키가 없으면 시작하고 발급 안내", 0, false, true},
		{"폐기한 키만 있으면 발급 안내", 1, true, true},
		{"유효한 키가 있으면 안내 없음", 1, false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(workerTokenEnv, "worker")
			t.Setenv(adminTokenEnv, "admin")
			path := useDatabase(t)
			st, err := store.Open(path, store.Options{})
			if err != nil {
				t.Fatal(err)
			}
			for range tt.keys {
				k, err := st.IssueKey(context.Background(), "blog")
				if err != nil {
					t.Fatal(err)
				}
				if tt.revoke {
					if _, err := st.RevokeKey(context.Background(), k.ID); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := st.Close(); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			logs := &serverLog{stop: cancel}
			err = runServer(ctx, []string{"--addr", "127.0.0.1:0", "--admin-addr", "127.0.0.1:0", "--db", fileFlag(path)},
				slog.New(slog.NewTextHandler(logs, nil)))
			if err != nil || strings.Contains(logs.String(), hint) != tt.hinted {
				t.Errorf("err = %v, log:\n%s", err, logs)
			}
		})
	}
}

func TestServerCredentials(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		wantErr bool
		api     bool
	}{
		{"워커 토큰만이면 시작", map[string]string{workerTokenEnv: "worker"}, false, false},
		{"API 키만이면 시작", map[string]string{apiKeyEnv: "sk-ant-test"}, false, true},
		{"둘 다 없으면 거절", nil, true, false},
		{"ANTHROPIC_API_KEY 는 읽지 않음", map[string]string{"ANTHROPIC_API_KEY": "sk-ant-test"}, true, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, name := range []string{workerTokenEnv, apiKeyEnv, "ANTHROPIC_API_KEY"} {
				t.Setenv(name, tt.env[name])
			}
			t.Setenv(adminTokenEnv, "admin")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			logs := &serverLog{stop: cancel}
			source := useDatabase(t)
			err := runServer(ctx, []string{"--addr", "127.0.0.1:0", "--admin-addr", "127.0.0.1:0", "--db", fileFlag(source)},
				slog.New(slog.NewTextHandler(logs, nil)))
			if (err != nil) != tt.wantErr || strings.Contains(logs.String(), "claude api enabled") != tt.api || strings.Contains(logs.String(), "sk-ant-test") {
				t.Errorf("err = %v, log:\n%s", err, logs)
			}
		})
	}
}

func TestDatabaseSource(t *testing.T) {
	const secret = "postgres://user:hunter2@db.invalid/jobs"
	tests := []struct {
		name    string
		env     string
		file    string
		want    string
		wantErr bool
	}{
		{"환경 변수가 없으면 --db 의 파일", "", "jobs.db", "jobs.db", false},
		{"환경 변수가 있으면 --db 대신 사용", secret, "jobs.db", secret, false},
		{"postgresql:// 도 사용", "postgresql://db.invalid/jobs", "jobs.db", "postgresql://db.invalid/jobs", false},
		{"다른 형식의 환경 변수는 SQLite 로 넘어가지 않고 거절", "host=db.invalid password=hunter2", "jobs.db", "", true},
		{"--db 의 접속 URL 은 거절", "", secret, "", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(databaseURLEnv, tt.env)
			got, err := database(tt.file)
			if got != tt.want || (err != nil) != tt.wantErr || (err != nil && strings.Contains(err.Error(), "hunter2")) {
				t.Errorf("got %q, %v", got, err)
			}
		})
	}
}

func TestServerAddresses(t *testing.T) {
	saved := store.APIState{Configured: true, Local: true}
	tests := []struct {
		name    string
		addr    string
		admin   string
		env     map[string]string
		wantErr bool
		jobAPI  bool
		state   store.APIState
	}{
		{"--addr 가 비면 워커 토큰과 API 키 없이 관리자 화면만", "", "127.0.0.1:0", nil, false, false, saved},
		{"관리자 화면만 실행은 API 처리를 하지 않고 기록한 상태를 유지", "", "127.0.0.1:0", map[string]string{apiKeyEnv: "sk-ant-test"}, false, false, saved},
		{"작업 API 서버는 시작할 때 API 상태를 기록", "127.0.0.1:0", "127.0.0.1:0", map[string]string{workerTokenEnv: "worker"}, false, true, store.APIState{}},
		{"두 주소가 모두 비면 거절", "", "", map[string]string{workerTokenEnv: "worker"}, true, false, saved},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, name := range []string{workerTokenEnv, apiKeyEnv} {
				t.Setenv(name, tt.env[name])
			}
			t.Setenv(adminTokenEnv, "admin")
			source := useDatabase(t)
			st, err := store.Open(source, store.Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			if err := st.SaveAPIState(context.Background(), saved); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			logs := &serverLog{stop: cancel}
			err = runServer(ctx, []string{"--addr", tt.addr, "--admin-addr", tt.admin, "--db", fileFlag(source)},
				slog.New(slog.NewTextHandler(logs, nil)))
			if (err != nil) != tt.wantErr || strings.Contains(logs.String(), "msg=listening") != tt.jobAPI ||
				strings.Contains(logs.String(), "claude api enabled") {
				t.Errorf("err = %v, log:\n%s", err, logs)
			}
			if o, err := st.Overview(context.Background()); err != nil || o.API != tt.state {
				t.Errorf("state = %+v, %v, want %+v", o.API, err, tt.state)
			}
		})
	}
}
