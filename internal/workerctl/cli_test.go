package workerctl

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/claude"
	"github.com/zzzinho/squidward/internal/service"
	"github.com/zzzinho/squidward/internal/worker"
)

const (
	testToken   = "tok-4f1d9c-secret"
	claudeToken = "sk-ant-oat01-7c2e-secret"
)

// world 는 CLI 바깥의 가짜. 서비스 Install 은 워커가 뜬 것처럼 lock 과 상태 파일을 남김.
type world struct {
	t   *testing.T
	cli *CLI
	out bytes.Buffer
	env map[string]string
	// terminal 은 입력이 터미널인 것처럼 동작.
	terminal bool

	info      service.Info
	installed []service.Spec
	removed   bool
	// starts 는 Install 뒤 새 워커가 남기는 상태를 고침.
	starts func(*State)

	dockerMissing bool
	daemonDown    bool
	imageMissing  bool
	buildErr      error
	builds        int
	pingErr       error
	pinged        []string
	exeID         string
	release       func()
	version       string
	relay         bool
	cleanErr      error
	// install 은 마지막으로 만든 Sandbox 의 대상, cleaned 는 정리한 대상.
	install string
	cleaned []string
}

func newWorld(t *testing.T) *world {
	w := &world{t: t, env: map[string]string{"PATH": "/usr/bin:relative:/bin"}, exeID: "v1"}
	dir := t.TempDir()
	w.cli = &CLI{
		Paths:   Paths{Home: dir, Dir: dir, Plist: filepath.Join(dir, "a.plist"), Label: "test"},
		Service: w,
		Sandbox: func(_, install string, _ io.Writer) Sandbox {
			w.install = install
			return w
		},
		LookPath: func(name string) (string, error) {
			if w.dockerMissing {
				return "", errors.New("not found")
			}
			if name == "docker" {
				return "/opt/bin/docker", nil
			}
			return name, nil
		},
		Ping: func(_ context.Context, server, token string) error {
			w.pinged = append(w.pinged, server+" "+token)
			return w.pingErr
		},
		Getenv:      func(k string) string { return w.env[k] },
		Interactive: func() bool { return w.terminal },
		Out:         &w.out,
		Executable:  func() (string, string, error) { return "/opt/bin/squidward", w.exeID, nil },
		StartWait:   200 * time.Millisecond,
	}
	t.Cleanup(w.die)
	w.tokenFile(string(claude.SetToken(nil, claudeToken, time.Now())))
	return w
}

func (w *world) Info(context.Context) (service.Info, error) { return w.info, nil }

func (w *world) Install(_ context.Context, spec service.Spec) error {
	w.die()
	w.installed = append(w.installed, spec)
	cfg, err := loadConfig(w.cli.Paths)
	if err != nil {
		return err
	}
	s := w.running(cfg)
	if w.starts != nil {
		w.starts(&s)
	}
	w.live(s)
	return nil
}

func (w *world) Uninstall(context.Context) error {
	w.die()
	w.removed, w.info = true, service.Info{}
	return nil
}

func (w *world) Daemon(context.Context) (string, error) {
	if w.daemonDown {
		return "", claude.ErrNoDaemon
	}
	return cmp.Or(w.version, "29.9"), nil
}

func (w *world) Relay(context.Context) bool { return w.relay }

func (w *world) Cleanup(context.Context) error {
	w.cleaned = append(w.cleaned, w.install)
	return w.cleanErr
}

func (w *world) HasImage(context.Context) (bool, error) { return !w.imageMissing, nil }

func (w *world) Build(context.Context) error {
	w.builds++
	return w.buildErr
}

// tokenFile 은 claude.env 의 내용. 빈 문자열은 파일 없음.
func (w *world) tokenFile(content string) {
	w.t.Helper()
	path := w.cli.Paths.ClaudeEnv()
	err := os.Remove(path)
	if content != "" {
		err = os.WriteFile(path, []byte(content), 0o600)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		w.t.Fatal(err)
	}
}

func (w *world) running(cfg Config) State {
	return State{PID: 42, StartedAt: time.Now(), Service: true, Server: cfg.Server, Docker: "/opt/bin/docker",
		Executable: w.exeID, ConfigRevision: cfg.Revision,
		Snapshot: worker.Snapshot{State: api.Idle, Connected: true}}
}

// live 는 상태 파일을 쓰고, 멈춘 상태가 아니면 lock 도 쥠.
func (w *world) live(s State) {
	if err := writeState(w.cli.Paths, s); err != nil {
		w.t.Fatal(err)
	}
	if s.State != api.Stopped {
		release, err := acquireLock(w.cli.Paths)
		if err != nil || release == nil {
			w.t.Fatal("lock", err)
		}
		w.release = release
		w.info = service.Info{Loaded: true, PID: s.PID}
	}
}

func (w *world) die() {
	if w.release != nil {
		w.release()
		w.release = nil
	}
}

func (w *world) save(c Config) Config {
	w.t.Helper()
	if err := saveConfig(w.cli.Paths, c); err != nil {
		w.t.Fatal(err)
	}
	c, err := loadConfig(w.cli.Paths)
	if err != nil {
		w.t.Fatal(err)
	}
	return c
}

func (w *world) stdin(input string) {
	file := filepath.Join(w.t.TempDir(), "stdin")
	if err := os.WriteFile(file, []byte(input), 0o600); err != nil {
		w.t.Fatal(err)
	}
	f, err := os.Open(file)
	if err != nil {
		w.t.Fatal(err)
	}
	w.t.Cleanup(func() { f.Close() })
	w.cli.In = f
}

func (w *world) command(args ...string) (string, error) {
	w.out.Reset()
	err := w.cli.Command(context.Background(), args)
	text := w.out.String()
	if err != nil && !Reported(err) {
		text += err.Error()
	}
	return text, err
}

var saved = Config{Server: "https://sq.example.com", Token: testToken, Name: "box"}

func TestSetup(t *testing.T) {
	tests := []struct {
		name  string
		old   *Config
		env   map[string]string
		args  []string
		stdin string
		ping  error
		want  Config
		says  []string
		// oldEnv 와 env 파일의 기대 줄.
		oldEnv  string
		wantEnv []string
	}{
		{name: "stdin 의 주소, 토큰, 이름을 저장",
			stdin: "https://sq.example.com/\n" + testToken + "\nbox\n", want: saved},
		{name: "빈 입력은 저장된 값 유지", old: &saved, stdin: "\n\n\n", want: saved, says: []string{"[저장됨]", "[box]"}},
		{name: "플래그로 받은 항목은 묻지 않고 stdin 의 첫 줄이 토큰",
			args: []string{"--server", saved.Server, "--name", "box"}, stdin: testToken, want: saved},
		{name: "환경 변수의 토큰이 저장된 값보다 우선", old: &Config{Server: saved.Server, Token: "old", Name: "box"},
			env: map[string]string{tokenEnv: testToken}, stdin: "\n\n\n", want: saved},
		{name: "loopback 이 아닌 http 주소는 경고", stdin: "http://10.0.0.2:8080\n" + testToken + "\nbox\n",
			want: Config{Server: "http://10.0.0.2:8080", Token: testToken, Name: "box"}, says: []string{"평문 http"}},
		{name: "토큰이 거절되면 저장하지 않음", ping: errTokenRejected,
			stdin: saved.Server + "\n" + testToken + "\nbox\n", says: []string{"저장하지 않음"}},
		{name: "주소 자리에 넣은 토큰은 오류에 되비추지 않음", stdin: testToken + "\n", says: []string{"주소 형식 오류"}},
		{name: "토큰이 없으면 거절", stdin: "\n\n\n", says: []string{"워커 토큰 필요"}},
		{name: "Claude 토큰을 운영자의 줄은 두고 저장", old: &saved, oldEnv: "HTTPS_PROXY=http://p\nCLAUDE_CODE_OAUTH_TOKEN=old\n",
			stdin: "\n\n\n" + claudeToken + "\n", want: saved,
			wantEnv: []string{"HTTPS_PROXY=http://p\n", "CLAUDE_CODE_OAUTH_TOKEN=" + claudeToken + "\n", "# squidward:saved="}},
		{name: "빈 입력은 저장된 Claude 토큰 유지", old: &saved, oldEnv: "CLAUDE_CODE_OAUTH_TOKEN=old\n",
			stdin: "\n\n\n\n", want: saved, wantEnv: []string{"CLAUDE_CODE_OAUTH_TOKEN=old\n"}, says: []string{"Claude 토큰 [저장됨]"}},
		{name: "Claude 토큰이 없어도 저장하되 알림", old: &saved, stdin: "\n\n\n\n", want: saved, says: []string{"주의: Claude 토큰 없음"}},
		{name: "API 키가 있으면 토큰보다 먼저 쓰임을 알림", old: &saved, oldEnv: "ANTHROPIC_API_KEY=k\n",
			stdin: "\n\n\n" + claudeToken + "\n", want: saved, wantEnv: []string{"ANTHROPIC_API_KEY=k\n"}, says: []string{"먼저 쓰임"}},
		{name: "제어 문자가 든 Claude 토큰은 아무것도 저장하지 않음", stdin: saved.Server + "\n" + testToken + "\nbox\nsk\x1b[Ax\n", says: []string{"제어 문자"}},
		{name: "워커 토큰이 거절되면 Claude 토큰도 저장하지 않음", old: &saved, ping: errTokenRejected,
			stdin: "\n\n\n" + claudeToken + "\n", want: saved, says: []string{"저장하지 않음"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := newWorld(t)
			if tt.old != nil {
				w.save(*tt.old)
			}
			for k, v := range tt.env {
				w.env[k] = v
			}
			w.pingErr = tt.ping
			w.tokenFile(tt.oldEnv)
			w.stdin(tt.stdin)
			text, _ := w.command(append([]string{"setup"}, tt.args...)...)
			got, err := loadConfig(w.cli.Paths)
			if err != nil {
				t.Fatal(err)
			}
			got.Revision = ""
			if got != tt.want {
				t.Errorf("config = %+v\n%s", got, text)
			}
			for _, s := range tt.says {
				if !strings.Contains(text, s) {
					t.Errorf("출력에 %q 없음:\n%s", s, text)
				}
			}
			if strings.Contains(text, testToken) || strings.Contains(text, claudeToken) {
				t.Errorf("출력에 토큰:\n%s", text)
			}
			env, _ := os.ReadFile(w.cli.Paths.ClaudeEnv())
			if tt.wantEnv == nil && string(env) != tt.oldEnv {
				t.Errorf("claude.env 변경: %q", env)
			}
			for _, s := range tt.wantEnv {
				if !strings.Contains(string(env), s) {
					t.Errorf("claude.env 에 %q 없음: %q", s, env)
				}
			}
			if st, err := os.Stat(w.cli.Paths.ClaudeEnv()); err == nil && st.Mode().Perm() != 0o600 {
				t.Errorf("claude.env mode = %v", st.Mode().Perm())
			}
		})
	}
}

func TestSavedFilesArePrivate(t *testing.T) {
	w := newWorld(t)
	w.cli.Paths.Dir = filepath.Join(w.cli.Paths.Dir, "new")
	w.save(saved)
	for path, want := range map[string]os.FileMode{w.cli.Paths.Dir: 0o700, w.cli.Paths.Config(): 0o600} {
		st, err := os.Stat(path)
		if err != nil || st.Mode().Perm() != want {
			t.Errorf("%s mode = %v, %v", filepath.Base(path), st.Mode().Perm(), err)
		}
	}
}

func TestStartPreflight(t *testing.T) {
	// 앞 항목이 실패하면 뒤 항목의 고장은 알리지 않음.
	tests := []struct {
		name  string
		setup func(*world)
		says  []string
		pings int
	}{
		{"설정이 없으면 setup 안내", func(w *world) { w.dockerMissing = true }, []string{"저장된 설정 없음", "squidward worker setup"}, 0},
		{"docker 가 없으면 설치 안내", func(w *world) { w.save(saved); w.dockerMissing, w.daemonDown = true, true }, []string{"docker 실행 파일 없음", "--docker"}, 0},
		{"Docker 가 꺼져 있으면 실행 안내", func(w *world) { w.save(saved); w.daemonDown = true; w.tokenFile("") }, []string{"Docker 에 접속할 수 없음", "Docker 실행 뒤"}, 0},
		{"오래된 Docker 는 업데이트 안내", func(w *world) { w.save(saved); w.version = "27.5.1" }, []string{"Docker Engine 28.0 이상 필요", "Docker 업데이트"}, 0},
		{"Claude 토큰이 없으면 발급 안내", func(w *world) { w.save(saved); w.tokenFile(""); w.imageMissing = true }, []string{"Claude 토큰 없음", "claude setup-token", "squidward worker setup"}, 0},
		{"이미지 빌드에 실패하면 시작하지 않음", func(w *world) {
			w.save(saved)
			w.imageMissing, w.buildErr, w.pingErr = true, errors.New("빌드 실패"), errTokenRejected
		}, []string{"빌드 실패", "squidward worker start"}, 0},
		{"서버에 접속할 수 없으면 서버 확인 안내", func(w *world) { w.save(saved); w.pingErr = errors.New("서버 접속 불가: refused") }, []string{"서버 접속 불가", "실행 확인"}, 1},
		{"토큰이 거절되면 setup 안내", func(w *world) { w.save(saved); w.pingErr = errTokenRejected }, []string{"토큰을 거절", "squidward worker setup"}, 1},
		{"환경 변수의 토큰은 백그라운드 점검에 쓰지 않음", func(w *world) { w.env[tokenEnv], w.env[serverEnv] = testToken, saved.Server }, []string{"저장된 설정 없음"}, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := newWorld(t)
			tt.setup(w)
			text, err := w.command("start")
			if err == nil || len(w.installed) != 0 || len(w.pinged) != tt.pings {
				t.Fatalf("err = %v, install %d, ping %d", err, len(w.installed), len(w.pinged))
			}
			for _, s := range tt.says {
				if !strings.Contains(text, s) {
					t.Errorf("출력에 %q 없음:\n%s", s, text)
				}
			}
		})
	}
}

func TestStartRegistersWithoutSecrets(t *testing.T) {
	w := newWorld(t)
	w.save(saved)
	text, err := w.command("start")
	if err != nil || !strings.Contains(text, "서버 접속 확인") {
		t.Fatalf("start = %v\n%s", err, text)
	}
	if st, err := os.Stat(w.cli.Paths.CrashLog()); err != nil || st.Mode().Perm() != 0o600 {
		t.Errorf("crash log = %v, %v", st, err)
	}
	spec := w.installed[0]
	want := []string{"/opt/bin/squidward", "worker", "run", "--service", "--docker=/opt/bin/docker"}
	if strings.Join(spec.Args, " ") != strings.Join(want, " ") || spec.Env["PATH"] != "/usr/bin:/bin" || spec.Env[homeEnv] != w.cli.Paths.Home {
		t.Errorf("spec = %+v", spec)
	}
	if plist := string(service.Plist("test", spec)); strings.Contains(plist, testToken) {
		t.Errorf("plist 에 토큰:\n%s", plist)
	}
}

func TestStartAgain(t *testing.T) {
	tests := []struct {
		name     string
		change   func(*world)
		installs int
		says     string
	}{
		{"바뀐 것이 없으면 그대로 둠", func(*world) {}, 0, "이미 실행 중"},
		{"서버가 잠시 안 닿아도 그대로 둠", func(w *world) { w.pingErr = errors.New("down") }, 0, "이미 실행 중"},
		{"같은 값으로 다시 setup 해도 그대로 둠", func(w *world) { w.save(saved) }, 0, "이미 실행 중"},
		{"설정이 바뀌면 다시 시작", func(w *world) { w.save(Config{Server: saved.Server, Token: "new", Name: "box"}) }, 1, "다시 시작"},
		{"squidward 가 바뀌면 다시 시작", func(w *world) { w.exeID = "v2" }, 1, "다시 시작"},
		{"점검에 실패하면 실행 중인 워커를 내리지 않음", func(w *world) { w.exeID, w.daemonDown = "v2", true }, 0, "Docker 실행"},
		{"Claude 토큰 교체는 다시 시작하지 않음", func(w *world) { w.tokenFile("CLAUDE_CODE_OAUTH_TOKEN=new\n") }, 0, "이미 실행 중"},
		{"Docker 가 꺼져도 실행 중인 워커는 그대로 둠", func(w *world) { w.daemonDown = true }, 0, "이미 실행 중"},
		{"죽은 워커는 다시 시작", func(w *world) { w.die(); w.info.PID = 0 }, 1, "워커 시작"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := newWorld(t)
			w.live(w.running(w.save(saved)))
			tt.change(w)
			text, _ := w.command("start")
			if len(w.installed) != tt.installs || !strings.Contains(text, tt.says) || w.removed {
				t.Errorf("install %d, removed %v\n%s", len(w.installed), w.removed, text)
			}
		})
	}
}

func TestStartReportsFailedLaunch(t *testing.T) {
	tests := []struct {
		name   string
		starts func(*State)
		says   string
	}{
		{"바로 멈춘 워커는 이유를 알림", func(s *State) { s.State, s.Reason = api.Stopped, "claude 실행 실패" }, "claude 실행 실패"},
		{"접속하지 못한 워커는 확인 명령을 알림", func(s *State) { s.Connected = false }, "squidward worker logs"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := newWorld(t)
			w.save(saved)
			w.starts = tt.starts
			text, err := w.command("start")
			if err == nil || !strings.Contains(text, tt.says) {
				t.Errorf("start = %v\n%s", err, text)
			}
		})
	}
}

func TestStop(t *testing.T) {
	tests := []struct {
		name    string
		running bool
		says    string
	}{
		{"실행 중이면 정지", true, "워커 정지"},
		{"떠 있지 않으면 그렇게 알림", false, "실행 중이 아님"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := newWorld(t)
			if tt.running {
				w.live(w.running(w.save(saved)))
			}
			text, err := w.command("stop")
			if err != nil || !w.removed || !strings.Contains(text, tt.says) {
				t.Errorf("stop = %v, removed %v\n%s", err, w.removed, text)
			}
		})
	}
}

func TestUnsupportedOS(t *testing.T) {
	for _, name := range []string{"start", "stop"} {
		t.Run(name+" 은 worker run 안내", func(t *testing.T) {
			w := newWorld(t)
			w.cli.Service = nil
			if text, err := w.command(name); err == nil || !strings.Contains(text, "worker run") {
				t.Errorf("%s = %v\n%s", name, err, text)
			}
		})
	}
}

func TestUsage(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{"하위 명령이 없으면 사용법", nil},
		{"모르는 명령이면 사용법", []string{"restart"}},
		{"남는 인자가 있으면 사용법", []string{"stop", "now"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := newWorld(t).cli.Command(context.Background(), tt.args)
			if err == nil || !strings.HasPrefix(err.Error(), "usage:") {
				t.Errorf("Command(%q) = %v", tt.args, err)
			}
		})
	}
}

func TestStatusCommand(t *testing.T) {
	tests := []struct {
		name  string
		setup func(*world)
		ok    bool
		says  []string
	}{
		{"정상 워커", func(w *world) {
			s := w.running(w.save(saved))
			s.State, s.JobID, s.JobStarted = api.Busy, "JOB1", time.Now().Add(-time.Minute)
			w.live(s)
		}, true, []string{"일할 수 있음: 작업 실행 중", "JOB1 (1m0s 경과)", "접속 가능 (29.9), 이미지 있음", "예상 만료", "claude " + claude.Version, "worker.log"}},
		{"작업 두 개를 함께 표시", func(w *world) {
			s := w.running(w.save(saved))
			s.State, s.JobID, s.JobStarted = api.Busy, "JOB1", time.Now().Add(-time.Minute)
			s.StreamJobID, s.StreamJobStarted = "JOB2", time.Now().Add(-2*time.Second)
			w.live(s)
		}, true, []string{"JOB1 (1m0s 경과)", "JOB2 (스트리밍, 2s 경과)"}},
		{"Docker 를 기다리는 워커는 이유를 표시", func(w *world) {
			s := w.running(w.save(saved))
			s.State, s.Cause, s.Reason = api.Blocked, worker.CauseNotReady, claude.ErrNoDaemon.Error()
			w.live(s)
			w.daemonDown = true
		}, false, []string{"일할 수 없음: Docker 에 접속할 수 없음", "환경 대기", "접속 불가", "Docker 실행"}},
		{"실행 중으로 남은 상태 파일만 있으면 살아 있다고 하지 않음", func(w *world) {
			w.live(w.running(w.save(saved)))
			w.die()
			w.info = service.Info{}
		}, false, []string{"비정상 종료", "실행 중이 아님", "squidward worker start"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := newWorld(t)
			tt.setup(w)
			text, err := w.command("status")
			if (err == nil) != tt.ok || strings.Contains(text, testToken) || strings.Contains(text, claudeToken) {
				t.Fatalf("status = %v\n%s", err, text)
			}
			for _, s := range tt.says {
				if !strings.Contains(text, s) {
					t.Errorf("출력에 %q 없음:\n%s", s, text)
				}
			}
		})
	}
}

func TestResolvePaths(t *testing.T) {
	home := t.TempDir()
	p, err := ResolvePaths(func(k string) string { return map[string]string{homeEnv: home}[k] })
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{p.Config(), p.State(), p.Lock(), p.Log(), p.CrashLog(), p.ClaudeEnv(), p.BillingStop(), p.Plist} {
		if filepath.Dir(path) != home {
			t.Errorf("SQUIDWARD_HOME 밖의 파일: %s", path)
		}
	}
	def, err := ResolvePaths(func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	if def.Install() == p.Install() {
		t.Error("설치마다 다른 label 값이어야 함")
	}
	if def.Label != serviceName || p.Label == def.Label || !strings.HasPrefix(p.Label, serviceName+".") {
		t.Errorf("label = %q, %q", p.Label, def.Label)
	}
}

func TestServiceEnvKeepsDockerTarget(t *testing.T) {
	w := newWorld(t)
	w.env["DOCKER_HOST"], w.env["DOCKER_CONTEXT"], w.env["SSH_AUTH_SOCK"] = "unix:///d.sock", "colima", "/agent"
	env := w.cli.serviceEnv()
	if env["DOCKER_HOST"] != "unix:///d.sock" || env["DOCKER_CONTEXT"] != "colima" || env["SSH_AUTH_SOCK"] != "" {
		t.Errorf("env = %v", env)
	}
}

// stop 은 살아 있는 워커의 것을 두고 남은 컨테이너와 네트워크를 삭제.
func TestStopCleanup(t *testing.T) {
	tests := []struct {
		name  string
		setup func(*world)
		// cleaned 는 정리한 설치. "" 은 첫 워커, ".extra" 는 추가 워커의 것.
		cleaned []string
		says    string
	}{
		{"실행된 적이 없으면 Docker 를 부르지 않음", func(*world) {}, nil, "실행 중이 아님"},
		{"정지 뒤 남은 것을 삭제", func(w *world) { w.live(w.running(w.save(saved))) }, []string{"", ".extra"}, "워커 정지"},
		{"터미널 워커의 것은 둠", func(w *world) {
			w.live(w.running(w.save(saved)))
			w.die()
			w.info = service.Info{}
			release, err := acquireLock(w.cli.Paths)
			if err != nil {
				w.t.Fatal(err)
			}
			w.t.Cleanup(release)
		}, []string{".extra"}, "Ctrl-C"},
		{"살아 있는 추가 워커의 것은 둠", func(w *world) {
			w.live(w.running(w.save(saved)))
			_, done, err := joinExtras(w.cli.Paths)
			if err != nil {
				w.t.Fatal(err)
			}
			w.t.Cleanup(done)
		}, []string{""}, "워커 정지"},
		{"Docker 가 꺼져 있어도 성공하고 사실대로 안내", func(w *world) {
			w.live(w.running(w.save(saved)))
			w.cleanErr = claude.ErrNoDaemon
		}, []string{""}, "확인하지 못함"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := newWorld(t)
			tt.setup(w)
			text, err := w.command("stop")
			var want []string
			for _, suffix := range tt.cleaned {
				want = append(want, w.cli.Paths.Install()+suffix)
			}
			if err != nil || !slices.Equal(w.cleaned, want) || !strings.Contains(text, tt.says) {
				t.Errorf("stop = %v, cleaned %v, want %v\n%s", err, w.cleaned, want, text)
			}
		})
	}
}
