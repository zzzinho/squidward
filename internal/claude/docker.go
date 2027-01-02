package claude

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"
)

const (
	// Version 은 이미지에 설치하는 Claude Code 버전. Dockerfile 과 함께 변경.
	Version = "2.1.358"
	// installLabel 은 컨테이너를 띄운 워커 설치의 label. 남은 컨테이너 정리의 범위.
	installLabel = "io.github.zzzinho.squidward.worker"
	// stopGrace 는 중단 뒤 docker 명령이 스스로 끝나기를 기다리는 상한.
	stopGrace = 10 * time.Second
	// controlTimeout 은 컨테이너를 만들지 않는 docker 명령의 상한.
	controlTimeout = 10 * time.Second
	buildTimeout   = 15 * time.Minute
	// splitSystem 은 stdin 의 앞 $1 바이트를 $2 파일로 나누고 나머지 stdin 으로 명령을 실행.
	splitSystem = `set -e; head -c "$1" >"$2"; shift 2; exec "$@"`
	systemFile  = "/tmp/system.txt"
)

//go:embed Dockerfile
var dockerfile []byte

// Image 는 Dockerfile 내용마다 다른 태그.
var Image = func() string {
	sum := sha256.Sum256(dockerfile)
	return "squidward-claude:" + Version + "-" + hex.EncodeToString(sum[:6])
}()

// 문구는 서버에 보고되므로 이 머신의 경로를 담지 않음.
var (
	ErrNoDaemon = errors.New("Docker 에 접속할 수 없음")
	errNoImage  = errors.New("Claude 실행 이미지 빌드 실패")
	errSweep    = errors.New("남은 컨테이너 정리 실패")
)

// DockerEnv 는 docker 명령에 전달하는 환경 변수. --env-file 의 값 없는 줄이 호스트의 값을 끌어오지 않도록 제한.
var DockerEnv = []string{"DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_CONFIG", "DOCKER_CERT_PATH", "DOCKER_TLS_VERIFY", "XDG_RUNTIME_DIR", "SSH_AUTH_SOCK"}

func (r *Runner) command(ctx context.Context, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, r.Docker, args...)
	cmd.Env = []string{}
	for _, name := range append([]string{"HOME", "PATH", "USER"}, DockerEnv...) {
		if v, ok := os.LookupEnv(name); ok {
			cmd.Env = append(cmd.Env, name+"="+v)
		}
	}
	// docker 가 띄운 플러그인까지 함께 끝내기 위한 프로세스 그룹. 터미널의 Ctrl-C 도 직접 받지 않음.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 5 * time.Second
	return cmd
}

// control 은 컨테이너를 만들지 않는 docker 명령 하나. 실패의 오류에는 stderr 의 첫 줄.
func (r *Runner) control(ctx context.Context, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, controlTimeout)
	defer cancel()
	cmd := r.command(ctx, args...)
	out, errOut := &capped{max: 64 << 10}, &capped{max: 64 << 10}
	cmd.Stdout, cmd.Stderr = out, errOut
	if err := cmd.Run(); err != nil {
		if line, _, _ := strings.Cut(strings.TrimSpace(errOut.buf.String()), "\n"); line != "" {
			err = fmt.Errorf("%w: %s", err, line)
		}
		return "", err
	}
	return strings.TrimSpace(out.buf.String()), nil
}

// Daemon 은 Docker 서버의 버전. 접속하지 못하면 ErrNoDaemon 을 감싼 오류.
func (r *Runner) Daemon(ctx context.Context) (string, error) {
	version, err := r.control(ctx, "version", "--format", "{{.Server.Version}}")
	if err != nil {
		return "", fmt.Errorf("%w (%w)", ErrNoDaemon, err)
	}
	return version, nil
}

// HasImage 는 Image 의 존재 여부. Docker 에 접속하지 못하면 오류.
func (r *Runner) HasImage(ctx context.Context) (bool, error) {
	id, err := r.control(ctx, "image", "ls", "--quiet", Image)
	return id != "", err
}

// Build 는 이미지를 만듦. 사용자의 기본 builder 설정은 읽지도 바꾸지도 않음.
func (r *Runner) Build(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, buildTimeout)
	defer cancel()
	r.logf("Claude 실행 이미지 빌드: %s (첫 빌드는 수십 초 이상)", Image)
	cmd := r.command(ctx, "build", "--tag", Image, "-")
	// 기본 builder 가 원격이면 결과가 이 Docker 에 남지 않아, 현재 context 의 builder 를 지정.
	if current, err := r.control(ctx, "context", "show"); err == nil && current != "" {
		cmd.Env = append(cmd.Env, "BUILDX_BUILDER="+current)
	}
	cmd.Stdin = bytes.NewReader(dockerfile)
	cmd.Stdout, cmd.Stderr = r.progress(), r.progress()
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%w: %w", errNoImage, err)
	}
	r.logf("이미지 빌드 완료")
	return nil
}

// Prepare 는 Docker 접속, 이미지, 중계를 확인하고 없으면 만듦. Sweep 이면 처음 한 번 이전 실행이 남긴 것을 삭제.
func (r *Runner) Prepare(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	has, err := r.HasImage(ctx)
	if err != nil {
		return ErrNoDaemon
	}
	if !has {
		if err := r.Build(ctx); err != nil {
			r.logf("%v", err)
			return errNoImage
		}
	}
	// 중간에 끊은 생성은 뒤늦게 남을 수 있어, 정리와 중계 생성은 종료 신호에도 끝까지 실행.
	ctx = context.WithoutCancel(ctx)
	// 첫 성공 전에는 어떤 작업도 실행되지 않아, 이 시점의 것은 모두 이전 실행의 것.
	if r.Sweep && !r.swept {
		if err := r.Cleanup(ctx); err != nil {
			r.logf("%v: %v", errSweep, err)
			return errSweep
		}
		r.swept = true
	}
	return r.ensureRelay(ctx)
}

func (r *Runner) remove(name string) {
	// 없는 컨테이너도 성공이라 결과를 보지 않음.
	r.control(context.Background(), "rm", "--force", name)
}

// container 는 새 컨테이너 하나에서 command 를 실행. ctx 가 끝나면 컨테이너를 이름으로 삭제.
func (r *Runner) container(ctx context.Context, stdin io.Reader, stdout io.Writer, command ...string) (stderr []byte, err error) {
	name := "squidward-" + strings.ToLower(rand.Text())
	args := []string{
		"run", "--rm", "--interactive", "--init", "--pull=never",
		"--name", name, "--label", installLabel + "=" + r.Install,
		"--read-only", "--tmpfs", "/tmp", "--tmpfs", "/home/claude:uid=10001,gid=10001,mode=0700",
		"--cap-drop", "ALL", "--security-opt", "no-new-privileges",
		"--memory", "1g", "--pids-limit", "256",
		// 출력은 LLM 의 답. 데몬의 기본 드라이버가 journald 나 syslog 면 컨테이너를 지워도 호스트에 남음.
		"--log-driver", "none",
		"--env-file", r.EnvFile, "--env", "CLAUDE_CODE_MAX_RETRIES=" + maxRetries,
		"--env", "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1",
		"--network", r.networkName(),
	}
	// Docker 설정의 proxies 와 claude.env 의 값을 모두 덮음. 상위 프록시는 중계만 사용.
	for _, v := range []string{"https_proxy", "http_proxy", "no_proxy", "all_proxy", "ftp_proxy"} {
		value := ""
		if v == "https_proxy" || v == "http_proxy" {
			value = proxyURL
		}
		args = append(args, "--env", v+"="+value, "--env", strings.ToUpper(v)+"="+value)
	}
	args = append(args, Image)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// 취소는 아래에서 직접 처리. docker 명령만 죽이면 컨테이너가 남음.
	cmd := r.command(context.Background(), append(args, command...)...)
	errOut := &capped{max: 64 << 10}
	cmd.Stdin, cmd.Stdout, cmd.Stderr = stdin, stdout, errOut
	if err := cmd.Start(); err != nil {
		return nil, &startError{err}
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err = <-done:
		var exit *exec.ExitError
		// 신호로 죽은 docker 명령은 컨테이너를 남길 수 있음.
		if errors.As(err, &exit) && exit.ExitCode() < 0 {
			r.remove(name)
		}
	case <-ctx.Done():
		err = r.stop(name, cmd, done)
	}
	return errOut.buf.Bytes(), err
}

// stop 은 docker 명령이 끝날 때까지 컨테이너 삭제를 반복. 만들어지는 중의 중단은 첫 삭제 뒤에 컨테이너가 생김.
func (r *Runner) stop(name string, cmd *exec.Cmd, done <-chan error) error {
	grace := r.grace
	if grace == 0 {
		grace = stopGrace
	}
	deadline := time.After(grace)
	for {
		r.remove(name)
		select {
		case err := <-done:
			r.remove(name)
			return err
		case <-deadline:
			syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			err := <-done
			r.remove(name)
			return err
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (r *Runner) progress() io.Writer {
	if r.Progress == nil {
		return io.Discard
	}
	return r.Progress
}

func (r *Runner) logf(format string, args ...any) {
	fmt.Fprintf(r.progress(), format+"\n", args...)
}
