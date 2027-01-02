package workerctl

import (
	"context"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/server"
	"github.com/zzzinho/squidward/internal/store"
	"github.com/zzzinho/squidward/internal/store/storetest"
	"github.com/zzzinho/squidward/internal/worker"
)

// fakeDocker 는 컨테이너를 만들지 않고 claude 의 출력을 내는 docker.
const fakeDocker = `#!/bin/sh
printf '%s\n' "$*" >>"$0.calls"
case "$1" in
version) echo 29.9 ;;
image) echo abc123 ;;
ps) : ;;
logs) echo '중계 시작' ;;
run) cat >/dev/null; echo '{"type":"result","is_error":false,"result":"RESULT-TEXT"}' ;;
esac
`

// 실제 워커를 가짜 docker 로 돌려 종료 방식과 남는 파일을 확인.
func TestRunCommand(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		token   string
		docker  bool
		wantErr bool
		cause   worker.Cause
		job     api.Status
	}{
		{name: "작업을 처리하고 종료 신호에 정상 종료", token: testToken, docker: true, cause: worker.CauseShutdown, job: api.Succeeded},
		{name: "터미널에서 토큰 거절은 오류", token: "bad-token", docker: true, wantErr: true, cause: worker.CauseToken, job: api.Queued},
		{name: "서비스에서 토큰 거절은 exit 0", args: []string{"--service"}, token: "bad-token", docker: true, cause: worker.CauseToken, job: api.Queued},
		{name: "터미널에서 docker 없음은 오류", token: testToken, wantErr: true, cause: worker.CauseRunner, job: api.Queued},
		{name: "서비스에서 docker 없음은 exit 0", args: []string{"--service"}, token: testToken, cause: worker.CauseRunner, job: api.Queued},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st, err := store.Open(storetest.Source(t), store.Options{Lease: time.Minute, TTL: time.Hour, MaxAttempts: 3})
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			handler, err := server.New(st, server.Config{WorkerToken: testToken}, slog.New(slog.DiscardHandler))
			if err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewServer(handler)
			defer srv.Close()
			id, err := st.Create(context.Background(), "blog", api.JobRequest{Model: "m", Prompt: "PROMPT-TEXT"}, "")
			if err != nil {
				t.Fatal(err)
			}

			w := newWorld(t)
			bin := filepath.Join(t.TempDir(), "docker")
			if tt.docker {
				if err := os.WriteFile(bin, []byte(fakeDocker), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			w.cli.LookPath = lookPath
			w.save(Config{Server: srv.URL, Token: tt.token, Name: "box"})

			ctx, stop := context.WithTimeout(context.Background(), 20*time.Second)
			defer stop()
			// 작업이 끝나면 종료 신호.
			go func() {
				for ctx.Err() == nil {
					if job, _ := st.Get(ctx, "blog", id); job.Status == api.Succeeded {
						stop()
					}
					time.Sleep(20 * time.Millisecond)
				}
			}()
			err = w.cli.Command(ctx, append([]string{"run", "--docker", bin}, tt.args...))
			if (err != nil) != tt.wantErr {
				t.Fatalf("run = %v", err)
			}
			state, err := readState(w.cli.Paths)
			if err != nil || state == nil {
				t.Fatal(state, err)
			}
			job, err := st.Get(context.Background(), "blog", id)
			if err != nil {
				t.Fatal(err)
			}
			if state.State != api.Stopped || state.Cause != tt.cause || job.Status != tt.job || locked(w.cli.Paths) {
				t.Errorf("state = %+v, job = %s", state, job.Status)
			}
			// 끝날 때의 정리. docker 가 없으면 부를 것도 없음.
			calls, _ := os.ReadFile(bin + ".calls")
			last := "network ls --quiet --filter label=io.github.zzzinho.squidward.relay=" + w.cli.Paths.Install() + "\n"
			if tt.docker && !strings.HasSuffix(string(calls), last) {
				t.Errorf("정리하지 않음:\n%s", calls)
			}
			for _, path := range []string{w.cli.Paths.State(), w.cli.Paths.Log()} {
				b, _ := os.ReadFile(path)
				for _, secret := range []string{testToken, "bad-token", "PROMPT-TEXT", "RESULT-TEXT", claudeToken} {
					if strings.Contains(string(b), secret) {
						t.Errorf("%s 에 %q:\n%s", filepath.Base(path), secret, b)
					}
				}
			}
		})
	}
}

func TestBillingStopHoldsUntilConfirmed(t *testing.T) {
	held := State{PID: 7, Service: true, Snapshot: worker.Snapshot{State: api.Stopped, Cause: worker.CauseBilling, Reason: "추가 요금 발생"}}
	other := held
	other.Cause = worker.CauseToken
	tests := []struct {
		name     string
		state    State
		args     []string
		terminal bool
		stdin    string
		runs     bool
		says     []string
		wantErr  bool
	}{
		{name: "로그인 때의 자동 시작은 멈춘 채로 둠", state: held, args: []string{"run", "--service"}},
		{name: "다른 이유로 멈췄으면 자동 시작", state: other, args: []string{"run", "--service"}, runs: true},
		{name: "터미널이 아니면 입력과 무관하게 거절하고 해결 방법 안내", state: held, args: []string{"run"}, stdin: "y\n",
			says: []string{"추가 요금 발생", "터미널에서 `squidward worker run`"}, wantErr: true},
		{name: "터미널에서 예로 답하면 시작", state: held, args: []string{"run"}, terminal: true, stdin: "y\n",
			runs: true, says: []string{"추가 요금 발생"}, wantErr: true},
		{name: "터미널에서 아니오로 답하면 멈춘 채로 둠", state: held, args: []string{"run"}, terminal: true, stdin: "n\n"},
		{name: "터미널에서 답 없이 입력이 끝나면 멈춘 채로 둠", state: held, args: []string{"run"}, terminal: true},
		{name: "다른 이유로 멈췄으면 터미널이 아니어도 시작", state: other, args: []string{"run"}, runs: true, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := newWorld(t)
			w.dockerMissing = true
			w.save(saved)
			w.live(tt.state)
			w.terminal = tt.terminal
			w.stdin(tt.stdin)
			text, err := w.command(tt.args...)
			if (err != nil) != tt.wantErr {
				t.Errorf("run = %v", err)
			}
			for _, want := range tt.says {
				if !strings.Contains(text, want) {
					t.Errorf("출력에 %q 없음:\n%s", want, text)
				}
			}
			got, err := readState(w.cli.Paths)
			if err != nil {
				t.Fatal(err)
			}
			// 시작한 워커는 docker 를 찾지 못해 다른 이유를 남김.
			if runs := got.Cause == worker.CauseRunner; runs != tt.runs || locked(w.cli.Paths) {
				t.Errorf("state = %+v", got)
			}
			if !tt.runs && *got != tt.state {
				t.Errorf("멈춘 이유가 바뀜: %+v", got)
			}
		})
	}
	t.Run("start 는 해제하고 시작", func(t *testing.T) {
		w := newWorld(t)
		w.save(saved)
		w.live(held)
		var before *State
		w.starts = func(*State) { before, _ = readState(w.cli.Paths) }
		if text, err := w.command("start"); err != nil || len(w.installed) != 1 || before.heldForBilling() {
			t.Errorf("start = %v, 직전 상태 %+v\n%s", err, before, text)
		}
	})
}
