package claude

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// 작업 컨테이너는 외부와 끊긴 네트워크에만 연결. 밖으로 나가는 길은 Claude API 만 통과시키는 중계 하나.

const (
	// relayLabel 은 중계와 네트워크의 설치 label. 작업 컨테이너의 installLabel 과 구분.
	relayLabel  = "io.github.zzzinho.squidward.relay"
	configLabel = relayLabel + ".config"
	// relayAlias 와 relayPort 는 relay.js 가 듣는 곳.
	relayAlias = "relay"
	proxyURL   = "http://" + relayAlias + ":3128"
	relayReady = "중계 시작"
	defaultAPI = "https://api.anthropic.com:443"
	// relayCheck 는 실행 중에 중계를 확인하는 간격.
	relayCheck = 5 * time.Second
	// minDocker 부터 gateway_mode_ipv4=isolated 지원.
	// https://docs.docker.com/engine/release-notes/28/
	minDocker = 28
)

//go:embed relay.js
var relayScript string

var (
	errRelay     = errors.New("Claude API 중계 시작 실패. 워커 로그 확인")
	errBaseURL   = errors.New("claude.env 의 ANTHROPIC_BASE_URL 을 해석할 수 없음")
	errOldDocker = fmt.Errorf("Docker Engine %d.0 이상 필요", minDocker)
)

// CheckVersion 은 Daemon 의 버전이 작업 네트워크를 만들 수 있는지 확인.
func CheckVersion(version string) error {
	major, _, _ := strings.Cut(version, ".")
	if n, err := strconv.Atoi(major); err == nil && n < minDocker {
		return errOldDocker
	}
	return nil
}

func (r *Runner) networkName() string { return "squidward-net-" + r.Install }
func (r *Runner) relayName() string   { return "squidward-relay-" + r.Install }

// gateway 는 claude.env 의 ANTHROPIC_BASE_URL. 없으면 nil.
func (r *Runner) gateway() (*url.URL, error) {
	// 읽지 못하는 토큰 파일은 Run 이 보고.
	b, _ := os.ReadFile(r.EnvFile)
	base := ""
	for line := range strings.SplitSeq(string(b), "\n") {
		if name, value, ok := envLine(line); ok && name == "ANTHROPIC_BASE_URL" {
			base = strings.TrimSpace(value)
		}
	}
	if base == "" {
		return nil, nil
	}
	u, err := url.Parse(base)
	if err != nil || u.Hostname() == "" || u.Scheme != "http" && u.Scheme != "https" {
		return nil, errBaseURL
	}
	return u, nil
}

// target 은 중계가 통과시키는 목적지 하나. claude.env 의 ANTHROPIC_BASE_URL 이 있으면 그 주소.
func (r *Runner) target() (string, error) {
	u, err := r.gateway()
	if err != nil {
		return "", err
	}
	if u == nil {
		return defaultAPI, nil
	}
	port := u.Port()
	if port == "" {
		port = map[string]string{"http": "80", "https": "443"}[u.Scheme]
	}
	return u.Scheme + "://" + net.JoinHostPort(strings.ToLower(u.Hostname()), port), nil
}

// gatewayMask 는 글에서 지정한 게이트웨이의 주소를 가리는 함수. 기본 목적지면 글을 그대로 둠.
func (r *Runner) gatewayMask() func(string) string {
	u, err := r.gateway()
	if target, _ := r.target(); err != nil || u == nil || target == defaultAPI {
		return func(text string) string { return text }
	}
	host := strings.TrimSuffix(u.Hostname(), ".")
	names := regexp.QuoteMeta(host)
	// claude 는 IPv6 을 줄인 표기로 출력.
	if ip, err := netip.ParseAddr(host); err == nil {
		names += "|" + regexp.QuoteMeta(ip.String())
	}
	address := regexp.MustCompile(`(?i)(?:https?://(?:[^\s/]*@)?)?\[?(` + names + `)\]?(?:\.?:\d+)?(?:` +
		regexp.QuoteMeta(strings.TrimRight(u.EscapedPath(), "/")) + `)?`)
	// 점이 없는 짧은 host 는 모델 이름 같은 다른 낱말의 일부일 수 있음.
	short := !strings.ContainsAny(host, ".:")
	return func(text string) string {
		var b strings.Builder
		end := 0
		for _, m := range address.FindAllStringSubmatchIndex(text, -1) {
			if short && (m[2] > 0 && wordByte(text[m[2]-1]) || m[3] < len(text) && wordByte(text[m[3]])) {
				continue
			}
			b.WriteString(text[end:m[0]] + "[게이트웨이]")
			end = m[1]
		}
		return b.String() + text[end:]
	}
}

func wordByte(c byte) bool {
	return c == '-' || c == '_' || '0' <= c && c <= '9' || 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z'
}

func relayConfig(target string) string {
	sum := sha256.Sum256([]byte(target + "\n" + Image + "\n" + relayScript))
	return hex.EncodeToString(sum[:8])
}

// relayState 의 ok 는 중계가 실행 중이고 작업 네트워크에 연결됨. config 는 그 중계를 만든 설정.
func (r *Runner) relayState(ctx context.Context) (config string, ok bool) {
	out, err := r.control(ctx, "inspect", "--type", "container", "--format",
		`{{.State.Running}} {{index .Config.Labels "`+configLabel+`"}} {{range $name, $_ := .NetworkSettings.Networks}}{{$name}} {{end}}`,
		r.relayName())
	fields := strings.Fields(out)
	if err != nil || len(fields) < 3 || fields[0] != "true" || !slices.Contains(fields[2:], r.networkName()) {
		return "", false
	}
	return fields[1], true
}

// Relay 는 중계의 실행 여부.
func (r *Runner) Relay(ctx context.Context) bool {
	_, ok := r.relayState(ctx)
	return ok
}

// relayKept 는 generation 이후 중계가 그대로인지 확인. 다른 통로가 이미 다시 만든 것도 끊긴 것.
func (r *Runner) relayKept(ctx context.Context, generation int64) bool {
	return r.Relay(ctx) && r.generation.Load() == generation
}

// watchRelay 의 ctx 는 중계를 잇달아 두 번 확인하지 못하면 끝남. stop 은 감시를 끝내고 그 여부를 반환.
// 연결이 끊긴 claude 는 다시 시도하기까지 1분 넘게 기다리기도 해, 스스로 실패할 때까지 두지 않음.
func (r *Runner) watchRelay(ctx context.Context, generation int64) (watched context.Context, stop func() (lost bool)) {
	watched, cancel := context.WithCancel(ctx)
	done := make(chan bool, 1)
	go func() {
		ticker := time.NewTicker(relayCheck)
		defer ticker.Stop()
		for missed := 0; missed < 2; {
			select {
			case <-watched.Done():
				done <- false
				return
			case <-ticker.C:
			}
			if r.relayKept(watched, generation) {
				missed = 0
			} else if watched.Err() == nil {
				missed++
			}
		}
		done <- true
		cancel()
	}()
	return watched, func() bool {
		cancel()
		return <-done
	}
}

// ensureRelay 는 정상이면 docker 호출 한 번. 아니면 네트워크를 갖추고 중계를 새로 만듦.
func (r *Runner) ensureRelay(ctx context.Context) error {
	target, err := r.target()
	if err != nil {
		return err
	}
	config := relayConfig(target)
	if current, ok := r.relayState(ctx); ok && current == config {
		return nil
	}
	version, err := r.Daemon(ctx)
	if err != nil {
		return ErrNoDaemon
	}
	if err := CheckVersion(version); err != nil {
		return err
	}
	r.generation.Add(1)
	if err := r.startRelay(ctx, target, config); err != nil {
		r.logf("%v: %s", errRelay, redact(r.EnvFile, err.Error()))
		return errRelay
	}
	return nil
}

func (r *Runner) startRelay(ctx context.Context, target, config string) error {
	name, network, label := r.relayName(), r.networkName(), relayLabel+"="+r.Install
	if _, err := r.control(ctx, "rm", "--force", name); err != nil {
		return err
	}
	found, err := r.control(ctx, "network", "ls", "--quiet", "--filter", "label="+label)
	if err != nil {
		return err
	}
	if found == "" {
		// isolated 가 없으면 Linux 에서 게이트웨이 주소로 호스트에 닿음. IPv6 은 같은 이유로 사용 안 함.
		if _, err := r.control(ctx, "network", "create", "--internal", "--ipv6=false",
			"--opt", "com.docker.network.bridge.gateway_mode_ipv4=isolated", "--label", label, network); err != nil {
			return err
		}
	}
	for _, args := range [][]string{
		{"create", "--name", name, "--label", label, "--label", configLabel + "=" + config,
			"--init", "--pull=never", "--network", network, "--network-alias", relayAlias,
			"--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
			"--memory", "128m", "--pids-limit", "64",
			"--log-driver", "local", "--log-opt", "max-size=1m", "--log-opt", "max-file=1", "--log-opt", "compress=false",
			Image, "node", "-e", relayScript, target},
		{"network", "connect", "bridge", name},
		{"start", name},
	} {
		if _, err := r.control(ctx, args...); err != nil {
			return err
		}
	}
	// 듣기 전에 시작한 작업은 접속에 실패.
	deadline := time.Now().Add(controlTimeout)
	for {
		logs, err := r.control(ctx, "logs", name)
		if err != nil {
			return err
		}
		if strings.Contains(logs, relayReady) {
			r.logf("Claude API 중계 시작: %s", target)
			return nil
		}
		if _, running := r.relayState(ctx); !running || time.Now().After(deadline) {
			line, _, _ := strings.Cut(logs, "\n")
			return fmt.Errorf("중계가 준비되지 않음: %s", line)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Cleanup 은 이 Install 의 작업 컨테이너, 중계, 네트워크를 삭제.
func (r *Runner) Cleanup(ctx context.Context) error {
	var containers []string
	for _, label := range []string{installLabel, relayLabel} {
		ids, err := r.control(ctx, "ps", "--all", "--quiet", "--filter", "label="+label+"="+r.Install)
		if err != nil {
			return err
		}
		containers = append(containers, strings.Fields(ids)...)
	}
	if len(containers) > 0 {
		r.logf("남은 컨테이너 %d개 삭제", len(containers))
		if _, err := r.control(ctx, append([]string{"rm", "--force"}, containers...)...); err != nil {
			return err
		}
	}
	out, err := r.control(ctx, "network", "ls", "--quiet", "--filter", "label="+relayLabel+"="+r.Install)
	if err != nil {
		return err
	}
	if networks := strings.Fields(out); len(networks) > 0 {
		r.logf("남은 네트워크 %d개 삭제", len(networks))
		_, err = r.control(ctx, append([]string{"network", "rm"}, networks...)...)
	}
	return err
}
