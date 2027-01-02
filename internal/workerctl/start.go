package workerctl

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"strings"
	"time"

	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/claude"
	"github.com/zzzinho/squidward/internal/service"
)

var errUnsupported = errors.New("백그라운드 실행은 macOS 만 지원. `squidward worker run` 으로 직접 실행")

func (c *CLI) start(ctx context.Context, bin string) error {
	if c.Service == nil {
		return errUnsupported
	}
	info, err := c.Service.Info(ctx)
	if err != nil {
		return err
	}
	if !info.Loaded && locked(c.Paths) {
		return errors.New("터미널의 `worker run` 이 실행 중. 종료 뒤 다시 실행")
	}
	exe, exeID, err := c.Executable()
	if err != nil {
		return err
	}
	path, lookErr := c.LookPath(bin)

	restart := ""
	if info.Loaded && info.PID > 0 {
		cfg, err := loadConfig(c.Paths)
		if err != nil {
			return err
		}
		st, err := readState(c.Paths)
		if err != nil {
			return err
		}
		if st != nil && st.PID == info.PID && st.State != api.Stopped && locked(c.Paths) {
			// docker 를 못 찾는 셸에서 부른 경우는 실행 중인 것을 그대로 둠.
			same := st.ConfigRevision == cfg.Revision && st.Executable == exeID && (lookErr != nil || st.Docker == path)
			// 추가 워커가 남긴 정지 기록은 아래에서 점검한 뒤 해제.
			stop, err := readBillingStop(c.Paths)
			held := stop != nil || err != nil
			if same && !held {
				c.say("이미 실행 중 (pid %d). 상태: squidward worker status", info.PID)
				return nil
			}
			restart = "설정이나 실행 파일이 바뀌어 다시 시작"
			if held {
				restart = "추가 요금 정지를 해제하고 다시 시작"
			}
			if st.JobID != "" || st.StreamJobID != "" {
				restart += ". 하던 작업은 서버에 반납"
			}
		}
	}

	cfg, err := c.preflight(ctx, path, lookErr)
	if err != nil {
		return err
	}
	if warning := plaintextWarning(cfg.Server); warning != "" {
		c.say("%s", warning)
	}
	if restart != "" {
		c.say("%s", restart)
	}

	since := time.Now()
	spec := service.Spec{
		Args:     []string{exe, "worker", "run", "--service", "--docker=" + path},
		Env:      c.serviceEnv(),
		ErrorLog: c.Paths.CrashLog(),
	}
	// launchd 가 만들면 0644 라 먼저 소유자 전용으로 만듦.
	if err := createPrivate(c.Paths.CrashLog()); err != nil {
		return err
	}
	if err := clearBillingStop(c.Paths); err != nil {
		return err
	}
	if err := c.Service.Install(ctx, spec); err != nil {
		return err
	}
	return c.awaitStart(ctx, since)
}

// preflight 는 백그라운드 워커가 볼 설정으로 점검하고 처음 실패한 것을 알림.
// 셸의 환경 변수는 백그라운드에 전달되지 않으므로 저장된 값만 사용.
func (c *CLI) preflight(ctx context.Context, docker string, lookErr error) (Config, error) {
	cfg, err := loadConfig(c.Paths)
	if err != nil {
		return cfg, fmt.Errorf("%w\n다음: squidward worker setup", err)
	}
	if cfg.Server == "" || cfg.Token == "" {
		return cfg, errors.New("저장된 설정 없음\n다음: squidward worker setup")
	}
	saved := map[string]string{serverEnv: cfg.Server, tokenEnv: cfg.Token, nameEnv: cfg.Name}
	for name := range maps.Keys(saved) {
		if v := c.Getenv(name); v != "" && v != saved[name] {
			c.say("주의: %s 는 백그라운드 워커에 전달되지 않음. 저장된 값 사용", name)
		}
	}
	if lookErr != nil {
		return cfg, errors.New("docker 실행 파일 없음\n다음: Docker 설치 (https://docs.docker.com/get-docker/) 뒤 `squidward worker start`, 또는 `squidward worker start --docker <경로>`")
	}
	sandbox := c.Sandbox(docker, c.Paths.Install(), c.Out)
	version, err := sandbox.Daemon(ctx)
	if err != nil {
		return cfg, fmt.Errorf("%w\n다음: Docker 실행 뒤 `squidward worker start`", err)
	}
	if err := claude.CheckVersion(version); err != nil {
		return cfg, fmt.Errorf("%w\n다음: Docker 업데이트 뒤 `squidward worker start`", err)
	}
	token, err := claude.ReadToken(c.Paths.ClaudeEnv())
	if err != nil {
		return cfg, fmt.Errorf("Claude 토큰 파일 확인 실패: %w", err)
	}
	if !token.Found() {
		return cfg, errors.New("Claude 토큰 없음\n다음: `claude setup-token` 으로 발급한 뒤 `squidward worker setup`")
	}
	if !token.Expires.IsZero() && !token.Expires.After(time.Now()) {
		c.say("주의: Claude 토큰의 예상 만료일(%s) 지남", token.Expires.Local().Format("2006-01-02"))
	}
	has, err := sandbox.HasImage(ctx)
	if err == nil && !has {
		err = sandbox.Build(ctx)
	}
	if err != nil {
		return cfg, fmt.Errorf("%w\n다음: 위의 출력과 Docker 의 네트워크, 디스크 확인 뒤 `squidward worker start`", err)
	}
	switch err := c.Ping(ctx, cfg.Server, cfg.Token); {
	case errors.Is(err, errTokenRejected):
		return cfg, fmt.Errorf("%w\n다음: squidward worker setup", err)
	case err != nil:
		return cfg, fmt.Errorf("%w\n다음: 서버 %s 실행 확인. 주소 변경은 squidward worker setup", err, cfg.Server)
	}
	return cfg, nil
}

// serviceEnv 는 launchd 의 기본 PATH 에 없는 실행 파일(docker 의 보조 프로그램 등)을 위해 현재 셸의 PATH 를,
// 같은 Docker 에 접속하도록 DOCKER_ 환경 변수를 전달.
func (c *CLI) serviceEnv() map[string]string {
	env := map[string]string{}
	var dirs []string
	for _, dir := range filepath.SplitList(c.Getenv("PATH")) {
		if filepath.IsAbs(dir) {
			dirs = append(dirs, dir)
		}
	}
	if len(dirs) > 0 {
		env["PATH"] = strings.Join(dirs, string(filepath.ListSeparator))
	}
	for _, name := range claude.DockerEnv {
		if v := c.Getenv(name); v != "" && strings.HasPrefix(name, "DOCKER_") {
			env[name] = v
		}
	}
	if c.Paths.Home != "" {
		env[homeEnv] = c.Paths.Home
	}
	return env
}

// awaitStart 는 새 워커가 서버에 접속하거나 멈출 때까지 대기.
func (c *CLI) awaitStart(ctx context.Context, since time.Time) error {
	deadline := time.Now().Add(c.StartWait)
	for {
		st, err := readState(c.Paths)
		if err != nil {
			return err
		}
		if st != nil && st.StartedAt.After(since) {
			if st.State == api.Stopped {
				return fmt.Errorf("워커가 바로 멈춤: %s\n다음: squidward worker status", st.Reason)
			}
			if st.Connected && locked(c.Paths) {
				c.say("워커 시작, 서버 접속 확인 (pid %d). 다음 로그인부터 자동 시작", st.PID)
				return nil
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s 안에 서버 접속을 확인하지 못함\n다음: squidward worker status, squidward worker logs", c.StartWait)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (c *CLI) stop(ctx context.Context) error {
	if c.Service == nil {
		return errUnsupported
	}
	info, err := c.Service.Info(ctx)
	if err != nil {
		return err
	}
	// 등록이 없어도 남은 정의를 지워 다음 로그인의 자동 시작을 막음.
	if err := c.Service.Uninstall(ctx); err != nil {
		return err
	}
	switch {
	case info.Loaded:
		c.say("워커 정지. 자동 시작 해제")
	case locked(c.Paths):
		c.say("백그라운드 워커 없음. 터미널의 `worker run` 은 Ctrl-C 로 종료")
	default:
		c.say("워커가 실행 중이 아님")
	}
	return c.cleanup(ctx)
}

// cleanup 은 강제 종료된 워커가 남긴 컨테이너, 중계, 네트워크를 삭제. 살아 있는 워커의 것은 두고,
// 확인하지 못해도 정지는 성공.
func (c *CLI) cleanup(ctx context.Context) error {
	st, err := readState(c.Paths)
	// 상태 파일이 없으면 워커가 실행된 적 없음.
	if err != nil || st == nil {
		return err
	}
	docker, err := c.LookPath(cmp.Or(st.Docker, "docker"))
	if err != nil {
		docker, err = c.LookPath("docker")
	}
	if err != nil {
		c.say("남은 컨테이너와 네트워크를 확인하지 못함: docker 실행 파일 없음")
		return nil
	}
	release, err := acquireLock(c.Paths)
	if err != nil {
		return err
	}
	var installs []string
	if release != nil {
		defer release()
		installs = append(installs, c.Paths.Install())
	}
	leave, done, err := joinExtras(c.Paths)
	if err != nil {
		return err
	}
	defer done()
	if leave() {
		installs = append(installs, c.Paths.extraInstall())
	}
	for _, install := range installs {
		if err := c.Sandbox(docker, install, c.Out).Cleanup(ctx); err != nil {
			c.say("남은 컨테이너와 네트워크를 확인하지 못함. Docker 실행 뒤 `squidward worker stop` 다시 실행\n  %v", err)
			break
		}
	}
	return nil
}
