package workerctl

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/claude"
	"github.com/zzzinho/squidward/internal/worker"
)

type runOptions struct {
	config worker.Config
	docker string
	// service 는 서비스 관리자 아래의 실행. 로그는 파일로, 사람이 필요한 정지는 exit 0.
	service bool
}

func runFlags(fs *flag.FlagSet) *runOptions {
	var o runOptions
	fs.StringVar(&o.config.Server, "server", "", "server URL (default: setup value, "+defaultServer+")")
	fs.StringVar(&o.config.Name, "name", "", "worker name shown in the admin UI (default: setup value, hostname)")
	fs.DurationVar(&o.config.Heartbeat, "heartbeat", 30*time.Second, "heartbeat interval, shorter than the server lease")
	fs.DurationVar(&o.config.Timeout, "timeout", 10*time.Minute, "maximum run time of one job")
	fs.DurationVar(&o.config.RateLimitRest, "rate-limit-rest", 5*time.Minute, "rest after a rate limit")
	fs.StringVar(&o.docker, "docker", "docker", "docker executable")
	fs.BoolVar(&o.service, "service", false, "run under the service manager (used by start)")
	return &o
}

// run 은 워커를 이 프로세스에서 실행.
func (c *CLI) run(ctx context.Context, o runOptions) error {
	release, err := acquireLock(c.Paths)
	if err != nil {
		return err
	}
	var out io.Writer = os.Stderr
	if o.service {
		// launchd 가 이어 쓰는 파일이라 시작할 때만 비움.
		if st, err := os.Stat(c.Paths.CrashLog()); err == nil && st.Size() > maxCrashLog {
			os.Truncate(c.Paths.CrashLog(), 0)
		}
		out = &rotatingLog{path: c.Paths.Log(), max: maxLog}
	}
	log := slog.New(slog.NewTextHandler(out, nil))

	if release != nil {
		held, _ := readState(c.Paths)
		switch {
		case !held.heldForBilling():
		case o.service:
			release()
			log.Warn("추가 요금 때문에 멈춘 상태 유지. squidward worker start 로 다시 시작")
			return nil
		default:
			if ok, err := c.confirmBilling(ctx, held.Reason); !ok {
				release()
				return err
			}
		}
	}

	_, exeID, err := c.Executable()
	if err != nil {
		return err
	}
	state := State{PID: os.Getpid(), StartedAt: time.Now(), Service: o.service, Executable: exeID,
		Snapshot: worker.Snapshot{State: api.Idle, Version: worker.Version()}}
	// 상태 파일의 주인은 lock 을 쥔 워커 하나.
	save := func() {}
	if release != nil {
		defer release()
		save = func() {
			if err := writeState(c.Paths, state); err != nil {
				log.Warn("state file not written", "error", err)
			}
		}
	} else {
		log.Warn("another worker is running, status shows only that one")
	}

	runner := &claude.Runner{EnvFile: c.Paths.ClaudeEnv(), Install: c.Paths.Install(), Sweep: release != nil, Progress: out}
	last := func() bool { return true }
	if release == nil {
		runner.Install = c.Paths.extraInstall()
		leave, done, err := joinExtras(c.Paths)
		if err != nil {
			return err
		}
		defer done()
		last = leave
	}
	err = c.work(ctx, o, runner, log, &state, save)
	// 워커가 끝나면 컨테이너, 중계, 네트워크를 남기지 않음. lock 은 정리 뒤에 풀림.
	if runner.Docker != "" && last() {
		if err := runner.Cleanup(context.WithoutCancel(ctx)); err != nil {
			log.Warn("cleanup failed", "error", err)
		}
	}
	if !o.service {
		return err
	}
	// 다시 시작해도 같은 실패라 exit 0. 죽은 경우만 서비스 관리자가 다시 시작.
	if err != nil {
		log.Error("worker stopped", "reason", err.Error())
	}
	return nil
}

// confirmBilling 은 추가 요금 때문에 멈춘 워커를 다시 시작할지 터미널의 사람에게 확인. 사람이 없으면
// 오류라, 서비스 관리자가 되풀이해 실행해도 작업을 가져오지 않음.
func (c *CLI) confirmBilling(ctx context.Context, reason string) (bool, error) {
	if !c.Interactive() {
		return false, fmt.Errorf("추가 요금 때문에 멈춘 상태 유지: %s\n다음: 사용량 크레딧을 끈 뒤 터미널에서 `squidward worker run` 을 실행해 확인", reason)
	}
	c.say("추가 요금 때문에 멈춘 워커: %s", reason)
	answer, err := c.ask(ctx, "사용량 크레딧을 껐으면 다시 시작 [y/N]: ", false)
	if err != nil {
		return false, err
	}
	switch strings.ToLower(answer) {
	case "y", "yes":
		return true, nil
	}
	c.say("시작하지 않음. 멈춘 상태 유지")
	return false, nil
}

func (c *CLI) work(ctx context.Context, o runOptions, runner *claude.Runner, log *slog.Logger, state *State, save func()) error {
	// fail 은 워커를 만들기 전의 실패를 상태 파일에 남김.
	fail := func(cause worker.Cause, err error) error {
		state.State, state.Cause, state.Reason = api.Stopped, cause, err.Error()
		save()
		return err
	}
	saved, err := loadConfig(c.Paths)
	if err != nil {
		return fail("", err)
	}
	effective := saved.withEnv(c.Getenv)
	cfg := o.config
	cfg.Server = cmp.Or(cfg.Server, effective.Server, defaultServer)
	cfg.Name = cmp.Or(cfg.Name, effective.Name)
	cfg.Token = effective.Token
	if cfg.Name == "" {
		if cfg.Name, err = os.Hostname(); err != nil {
			cfg.Name = "worker"
		}
	}
	state.Server, state.ConfigRevision = cfg.Server, saved.Revision
	if cfg.Token == "" {
		return fail(worker.CauseToken, fmt.Errorf("%s 설정 또는 `squidward worker setup` 필요", tokenEnv))
	}
	path, err := c.LookPath(o.docker)
	if err != nil {
		return fail(worker.CauseRunner, errors.New("docker 실행 파일 없음: "+err.Error()))
	}
	state.Docker, runner.Docker = path, path
	cfg.Observe = func(s worker.Snapshot) {
		state.Snapshot = s
		save()
	}
	w, err := worker.New(cfg, runner, log)
	if err != nil {
		return fail("", err)
	}
	log.Info("worker started", "server", cfg.Server)
	return w.Run(ctx)
}
