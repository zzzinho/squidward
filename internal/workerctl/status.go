package workerctl

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/claude"
	"github.com/zzzinho/squidward/internal/service"
	"github.com/zzzinho/squidward/internal/worker"
)

// expiryWarning 은 토큰의 예상 만료를 미리 알리는 기간.
const expiryWarning = 7 * 24 * time.Hour

// facts 는 상태 판정의 재료.
type facts struct {
	now    time.Time
	config Config
	// service 가 nil 이면 서비스 관리자 없음.
	service *service.Info
	// alive 는 살아 있는 워커가 lock 을 보유.
	alive bool
	state *State
	// billing 은 추가 요금 때문에 멈춘 기록. 없으면 nil.
	billing *billingStop
	// ping 은 지금 이 명령에서 확인한 결과.
	ping   error
	pinged bool
	// Docker 확인. dockerFound 가 거짓이거나 dockerErr 가 있으면 image 는 모름.
	dockerFound bool
	dockerErr   error
	image       bool
	relay       bool
	token       claude.Token
	tokenErr    error
}

var tokenFixes = []string{"claude setup-token", "squidward worker setup"}

type report struct {
	ok       bool
	headline string
	warnings []string
	// fixes 는 차례대로 실행할 해결 명령.
	fixes []string
}

// problem 은 일할 수 없는 이유 하나와 사람이 먼저 할 일.
type problem struct {
	reason string
	fixes  []string
	// restart 는 해결 뒤 워커를 다시 시작해야 하는 문제.
	restart bool
}

// evaluate 는 첫 줄의 "지금 일할 수 있는가" 를 결정. 첫 이유는 워커가 죽었으면 워커,
// 살아 있으면 Docker, 토큰, 서버 쪽.
func evaluate(f facts) report {
	restart := "squidward worker start"
	if f.service == nil {
		restart = "squidward worker run"
	}
	var problems []problem
	switch {
	case !f.alive && f.billing == nil && (f.config.Server == "" || f.config.Token == ""):
		problems = []problem{{reason: "저장된 설정 없음", fixes: []string{"squidward worker setup"}, restart: true}}
	case f.alive:
		problems = append(environmentProblems(f), workerProblems(f)...)
	default:
		problems = append(workerProblems(f), environmentProblems(f)...)
	}

	var r report
	needRestart := false
	addFix := func(fix string) {
		if fix != "" && !slices.Contains(r.fixes, fix) {
			r.fixes = append(r.fixes, fix)
		}
	}
	for i, p := range problems {
		// 멈춘 원인이 지금도 남아 있으면 첫 줄과 같은 이유라 생략.
		if i > 0 && !strings.HasSuffix(problems[0].reason, p.reason) {
			r.warnings = append(r.warnings, p.reason)
		}
		for _, fix := range p.fixes {
			addFix(fix)
		}
		needRestart = needRestart || p.restart
	}
	// 예상일일 뿐이라 지나도 일할 수 없음으로 판정하지 않음. 실제 만료는 작업의 401 로 확인.
	if expires := f.token.Expires; !expires.IsZero() && expires.Sub(f.now) < expiryWarning {
		text := "Claude 토큰 만료 임박(예상): "
		if !expires.After(f.now) {
			text = "Claude 토큰의 예상 만료일 지남: "
		}
		r.warnings = append(r.warnings, text+expires.Local().Format("2006-01-02"))
		for _, fix := range tokenFixes {
			addFix(fix)
		}
	}
	// 살아 있지 않은 워커의 이미지는 start 가 빌드.
	if f.alive && f.dockerFound && f.dockerErr == nil && !f.image {
		r.warnings = append(r.warnings, "Claude 실행 이미지 없음. 워커가 다음 작업 전에 빌드")
	}
	if f.alive && f.state != nil && f.state.Service && f.config.Revision != "" && f.state.ConfigRevision != f.config.Revision {
		r.warnings = append(r.warnings, "저장한 설정이 실행 중인 워커에 미반영")
		needRestart = true
	}
	if needRestart {
		addFix(restart)
	}

	switch {
	case len(problems) > 0:
		r.headline = "일할 수 없음: " + problems[0].reason
	case f.state.State == api.Busy:
		r.ok, r.headline = true, "일할 수 있음: 작업 실행 중"
	default:
		r.ok, r.headline = true, "일할 수 있음: 작업 대기 중"
	}
	return r
}

func environmentProblems(f facts) []problem {
	var problems []problem
	// 죽은 워커는 고친 뒤 어차피 다시 시작.
	switch {
	case !f.dockerFound:
		problems = append(problems, problem{reason: "docker 실행 파일 없음", fixes: []string{"Docker 설치"}, restart: true})
	case f.dockerErr != nil:
		problems = append(problems, problem{reason: claude.ErrNoDaemon.Error(), fixes: []string{"Docker 실행"}})
	}
	switch {
	case f.tokenErr != nil:
		problems = append(problems, problem{reason: "Claude 토큰 파일 확인 실패: " + f.tokenErr.Error()})
	case !f.token.Found():
		problems = append(problems, problem{reason: "Claude 토큰 없음", fixes: tokenFixes})
	}
	switch {
	case errors.Is(f.ping, errTokenRejected):
		problems = append(problems, problem{reason: errTokenRejected.Error(), fixes: []string{"squidward worker setup"}, restart: true})
	case f.ping != nil:
		problems = append(problems, problem{reason: f.ping.Error(), fixes: []string{"서버 " + f.config.Server + " 실행 확인"}})
	}
	return problems
}

func workerProblems(f facts) []problem {
	st := f.state
	switch {
	case f.alive && (st == nil || st.State == api.Stopped):
		return []problem{{reason: "워커가 시작 또는 종료 중", fixes: []string{"squidward worker status"}}}
	case f.alive:
		var problems []problem
		if st.Cause == worker.CauseNotReady {
			problems = append(problems, problem{reason: st.Reason, fixes: []string{"squidward worker logs"}})
		}
		// 남은 작업을 실행하는 동안의 휴식도 새 작업은 가져오지 않음.
		if !st.Until.IsZero() {
			problems = append(problems, problem{reason: "한도 초과로 휴식 중, " + st.Until.Format("15:04") + " 까지"})
		}
		if !st.Connected && f.ping == nil {
			problems = append(problems, problem{reason: "워커의 마지막 서버 요청 실패", fixes: []string{"squidward worker logs"}})
		}
		return problems
	case f.billing != nil:
		return []problem{{reason: "워커 멈춤: " + f.billing.reason, fixes: []string{"claude.ai Settings > Usage 에서 사용량 크레딧 끄기"}, restart: true}}
	case st != nil && st.State == api.Stopped && st.Cause != worker.CauseShutdown:
		p := problem{reason: "워커 멈춤: " + st.Reason, restart: true}
		switch st.Cause {
		case worker.CauseToken:
			p.fixes = []string{"squidward worker setup"}
		case worker.CauseLogin:
			p.fixes = tokenFixes
		}
		return []problem{p}
	case st != nil && st.State != api.Stopped:
		reason := "워커가 비정상 종료. 상태 파일만 남음"
		if f.service != nil && f.service.Loaded && st.Service {
			reason += " (launchd 가 다시 시작할 수 있음)"
		}
		return []problem{{reason: reason, restart: true}}
	}
	return []problem{{reason: "워커가 실행 중이 아님", restart: true}}
}

func (c *CLI) status(ctx context.Context) error {
	f := facts{now: time.Now()}
	saved, err := loadConfig(c.Paths)
	if err != nil {
		return err
	}
	f.config = saved
	if c.Service != nil {
		info, err := c.Service.Info(ctx)
		if err != nil {
			return err
		}
		f.service = &info
	}
	// 백그라운드 워커는 저장된 값만 사용. 터미널 워커는 환경 변수가 우선.
	if f.service == nil || !f.service.Loaded {
		f.config = saved.withEnv(c.Getenv)
	}
	f.alive = locked(c.Paths)
	if f.state, err = readState(c.Paths); err != nil {
		return err
	}
	if f.billing, err = readBillingStop(c.Paths); err != nil {
		return err
	}
	server := f.config.Server
	if f.alive && f.state != nil {
		server = f.state.Server
		f.config.Server = server
	}
	if server != "" && f.config.Token != "" {
		f.ping, f.pinged = c.Ping(ctx, server, f.config.Token), true
	}

	docker := ""
	if f.state != nil {
		docker = f.state.Docker
	}
	if _, err := os.Stat(docker); docker == "" || (!f.alive && err != nil) {
		docker, _ = c.LookPath("docker")
	}
	var dockerVersion string
	if docker != "" {
		if path, err := c.LookPath(docker); err == nil {
			f.dockerFound = true
			sandbox := c.Sandbox(path, c.Paths.Install(), io.Discard)
			if dockerVersion, f.dockerErr = sandbox.Daemon(ctx); f.dockerErr == nil {
				f.image, f.dockerErr = sandbox.HasImage(ctx)
				f.relay = sandbox.Relay(ctx)
			}
		}
	}
	f.token, f.tokenErr = claude.ReadToken(c.Paths.ClaudeEnv())

	r := evaluate(f)
	c.say("%s", r.headline)
	c.print(f, server, dockerVersion)
	for _, w := range r.warnings {
		c.say("주의: %s", w)
	}
	if len(r.fixes) > 0 {
		c.say("해결:")
		for _, fix := range r.fixes {
			c.say("  %s", fix)
		}
	}
	if !r.ok {
		return errReported
	}
	return nil
}

// print 는 첫 줄 아래의 세부 항목.
func (c *CLI) print(f facts, server, dockerVersion string) {
	row := func(label, value string) { c.say("  %s%s%s", label, strings.Repeat(" ", 12-width(label)), value) }
	st := f.state

	state := "실행 중이 아님"
	switch {
	case f.alive && st != nil:
		state = map[api.WorkerState]string{api.Idle: "대기", api.Busy: "실행", api.Resting: "휴식", api.Blocked: "환경 대기", api.Stopped: "종료 중"}[st.State]
		mode := "터미널"
		if st.Service {
			mode = "백그라운드"
		}
		state += fmt.Sprintf(" (pid %d, %s)", st.PID, mode)
	case f.billing != nil, st != nil && st.State == api.Stopped:
		state = "멈춤"
	}
	row("상태", state)

	var jobs []string
	if f.alive && st != nil {
		elapsed := func(since time.Time) time.Duration { return f.now.Sub(since).Round(time.Second) }
		if st.JobID != "" {
			jobs = append(jobs, fmt.Sprintf("%s (%s 경과)", st.JobID, elapsed(st.JobStarted)))
		}
		if st.StreamJobID != "" {
			jobs = append(jobs, fmt.Sprintf("%s (스트리밍, %s 경과)", st.StreamJobID, elapsed(st.StreamJobStarted)))
		}
	}
	if len(jobs) == 0 {
		jobs = []string{"없음"}
	}
	row("현재 작업", jobs[0])
	for _, job := range jobs[1:] {
		row("", job)
	}

	switch {
	case server == "":
		row("서버", "설정 없음")
	case !f.pinged:
		row("서버", server+" (확인 불가: 토큰 없음)")
	case f.ping != nil:
		row("서버", server+" ("+f.ping.Error()+")")
	default:
		row("서버", server+" (접속 가능, 토큰 확인)")
	}

	docker := "접속 불가"
	switch {
	case !f.dockerFound:
		docker = "실행 파일 없음"
	case f.dockerErr == nil && f.image:
		docker = "접속 가능 (" + dockerVersion + "), 이미지 있음"
	case f.dockerErr == nil:
		docker = "접속 가능 (" + dockerVersion + "), 이미지 없음"
	}
	row("Docker", docker)

	relay := "확인 불가"
	switch {
	case !f.dockerFound || f.dockerErr != nil:
	case f.relay:
		relay = "실행 중"
	default:
		relay = "없음"
	}
	row("중계", relay)

	token := "없음"
	switch {
	case f.tokenErr != nil:
		token = "확인 불가"
	case f.token.APIKey:
		token = "API 키"
	case !f.token.Expires.IsZero():
		days := int(f.token.Expires.Sub(f.now).Hours() / 24)
		token = fmt.Sprintf("저장됨, 예상 만료 %s (%d일 남음)", f.token.Expires.Local().Format("2006-01-02"), max(days, 0))
	case f.token.OAuth:
		token = "저장됨, 만료일 알 수 없음"
	}
	row("Claude 토큰", token)

	version := "squidward " + worker.Version()
	if f.alive && st != nil {
		version = "squidward " + st.Version
	}
	version += ", claude " + claude.Version
	row("버전", version)

	logs := c.Paths.Log()
	if st != nil && !st.Service {
		logs = "`worker run` 을 실행한 터미널"
	}
	row("로그", logs)
	if info, err := os.Stat(c.Paths.CrashLog()); err == nil && info.Size() > 0 {
		row("오류 출력", c.Paths.CrashLog())
	}
}

// width 는 한글을 두 칸으로 센 화면 폭.
func width(s string) int {
	n := 0
	for _, r := range s {
		n++
		if r >= 0x1100 {
			n++
		}
	}
	return n
}

func (c *CLI) logs(ctx context.Context, follow bool) error {
	if !follow {
		if _, err := os.Stat(c.Paths.Log()); errors.Is(err, os.ErrNotExist) {
			c.say("로그 없음: %s. `worker run` 의 로그는 실행한 터미널에 출력", c.Paths.Log())
			return nil
		}
	}
	return showLogs(ctx, c.Out, c.Paths.Log(), follow)
}
