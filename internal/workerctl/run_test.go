package workerctl

import (
	"context"
	"errors"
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

func writeDocker(t *testing.T, script string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "docker")
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return bin
}

// newServer 는 대기 중인 작업이 있는 실제 서버.
func newServer(t *testing.T, jobs int) (url string, st *store.Store, ids []string) {
	t.Helper()
	st, err := store.Open(storetest.Source(t), store.Options{Lease: time.Minute, TTL: time.Hour, MaxAttempts: 3})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	handler, err := server.New(st, server.Config{WorkerToken: testToken}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	for range jobs {
		id, err := st.Create(context.Background(), "blog", api.JobRequest{Model: "m", Prompt: "PROMPT-TEXT"}, "")
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	return srv.URL, st, ids
}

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
			url, st, ids := newServer(t, 1)
			id := ids[0]

			w := newWorld(t)
			bin := filepath.Join(t.TempDir(), "docker")
			if tt.docker {
				bin = writeDocker(t, fakeDocker)
			}
			w.cli.LookPath = lookPath
			w.save(Config{Server: url, Token: tt.token, Name: "box"})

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
			err := w.cli.Command(ctx, append([]string{"run", "--docker", bin}, tt.args...))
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

// 작업마다 추가 요금 신호를 내는 claude 로 워커를 한 번 멈춘 뒤, 다음 run 이 작업을 가져오는지 확인.
func TestBillingStopHoldsUntilConfirmed(t *testing.T) {
	billingDocker := strings.Replace(fakeDocker, "cat >/dev/null;",
		`cat >/dev/null; echo '{"type":"rate_limit_event","rate_limit_info":{"isUsingOverage":true}}';`, 1)
	write := func(path func(Paths) string, text string) func(*world) {
		return func(w *world) {
			if err := os.WriteFile(path(w.cli.Paths), []byte(text), 0o600); err != nil {
				w.t.Fatal(err)
			}
		}
	}
	const held = "일할 수 없음: 워커 멈춤: 추가 요금 발생"
	tests := []struct {
		name string
		// extra 는 다른 워커가 lock 을 쥔 동안 멈춘 추가 워커.
		extra bool
		// before 는 멈춘 뒤, asking 은 다음 run 이 확인을 묻기 직전.
		before   func(*world)
		asking   func(w *world, run func() error)
		args     []string
		terminal bool
		stdin    string
		runs     bool
		wantErr  bool
		says     string
		status   string
	}{
		{name: "로그인 때의 자동 시작은 멈춘 채로 둠", args: []string{"--service"}, status: held},
		{name: "터미널이 아니면 입력과 무관하게 거절하고 해결 방법 안내", stdin: "y\n", wantErr: true,
			says: "터미널에서 `squidward worker run`", status: held},
		{name: "터미널에서 답하지 않으면 멈춘 채로 둠", terminal: true, says: "추가 요금 발생", status: held},
		{name: "터미널에서 예로 답하면 시작하고 다시 신호를 보면 다시 정지", terminal: true, stdin: "y\n", runs: true, wantErr: true, status: held},
		{name: "추가 워커의 정지도 유지하고 status 에 표시", extra: true, wantErr: true, status: held},
		{name: "상태 파일이 깨져도 정지 유지", before: write(Paths.State, "{"), wantErr: true, status: held},
		{name: "정지 기록이 비어도 정지 유지", before: write(Paths.BillingStop, ""), wantErr: true, status: "이유 기록 없음"},
		{name: "정지 기록을 읽지 못하면 시작하지 않음", before: func(w *world) {
			if err := errors.Join(os.Remove(w.cli.Paths.BillingStop()), os.Mkdir(w.cli.Paths.BillingStop(), 0o700)); err != nil {
				w.t.Fatal(err)
			}
		}, wantErr: true, says: "정지 기록 확인 실패", status: "정지 기록 확인 실패"},
		{name: "확인을 묻는 동안 터미널이 아닌 실행도 거절", terminal: true, asking: func(w *world, run func() error) {
			if run() == nil {
				w.t.Error("거절하지 않음")
			}
		}, status: held},
		{name: "답하기 전에 새로 멈췄으면 새 이유로 다시 확인", terminal: true, stdin: "y\n",
			asking: func(w *world, _ func() error) { write(Paths.BillingStop, "새 이유")(w) }, says: "새 이유", status: "새 이유"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url, st, ids := newServer(t, 3)
			finished := func() (n int) {
				for _, id := range ids {
					if job, err := st.Get(context.Background(), "blog", id); err != nil {
						t.Fatal(err)
					} else if job.Status == api.Succeeded {
						n++
					}
				}
				return n
			}
			w := newWorld(t)
			w.cli.LookPath = lookPath
			w.save(Config{Server: url, Token: testToken, Name: "box"})
			args := []string{"run", "--docker", writeDocker(t, billingDocker)}
			if tt.extra {
				release, err := acquireLock(w.cli.Paths)
				if err != nil {
					t.Fatal(err)
				}
				w.release = release
			}
			w.stdin("")
			if text, err := w.command(args...); err == nil || finished() != 1 {
				t.Fatalf("첫 run = %v, 처리 %d\n%s", err, finished(), text)
			}
			w.die()

			if tt.before != nil {
				tt.before(w)
			}
			w.stdin(tt.stdin)
			w.cli.Interactive = func() bool {
				if tt.asking != nil {
					other := *w.cli
					other.Interactive = func() bool { return false }
					tt.asking(w, func() error { return other.Command(context.Background(), args) })
				}
				return tt.terminal
			}
			text, err := w.command(append(args, tt.args...)...)
			if (err != nil) != tt.wantErr || !strings.Contains(text, tt.says) {
				t.Errorf("run = %v\n%s", err, text)
			}
			if runs := finished() > 1; runs != tt.runs {
				t.Errorf("작업 처리 = %v", runs)
			}
			if text, _ := w.command("status"); !strings.Contains(text, tt.status) {
				t.Errorf("status 에 %q 없음:\n%s", tt.status, text)
			}
		})
	}
}

func TestBillingStopRelease(t *testing.T) {
	tests := []struct {
		name  string
		setup func(*world)
		args  []string
		stdin string
		// released 면 다음의 터미널이 아닌 run 이 시작.
		released bool
	}{
		{name: "터미널에서 예로 답하면 다음 실행은 확인 없이 시작", args: []string{"run"}, stdin: "y\n", released: true,
			setup: func(w *world) { w.dockerMissing = true }},
		{name: "start 는 해제한 뒤 등록", args: []string{"start"}, released: true, setup: func(*world) {}},
		{name: "백그라운드 워커가 실행 중이어도 start 는 추가 워커의 정지를 해제", args: []string{"start"}, released: true,
			setup: func(w *world) {
				cfg, err := loadConfig(w.cli.Paths)
				if err != nil {
					w.t.Fatal(err)
				}
				w.live(w.running(cfg))
			}},
		{name: "사전 점검에 실패한 start 는 해제하지 않음", args: []string{"start"}, setup: func(w *world) { w.daemonDown = true }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := newWorld(t)
			w.save(saved)
			if err := writeFile(w.cli.Paths.BillingStop(), []byte("추가 요금 발생\n")); err != nil {
				t.Fatal(err)
			}
			tt.setup(w)
			w.terminal = true
			w.stdin(tt.stdin)
			w.starts = func(*State) {
				if _, err := os.Stat(w.cli.Paths.BillingStop()); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("등록할 때 정지 기록이 남음: %v", err)
				}
			}
			first, _ := w.command(tt.args...)
			w.die()

			// 시작한 워커는 docker 를 찾지 못해 이유를 남김.
			if err := os.Remove(w.cli.Paths.State()); err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
			w.terminal, w.dockerMissing = false, true
			text, _ := w.command("run")
			if state, err := readState(w.cli.Paths); err != nil || (state != nil) != tt.released {
				t.Errorf("state = %+v, %v\n%s\n%s", state, err, first, text)
			}
		})
	}
}
