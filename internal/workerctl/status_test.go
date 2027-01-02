package workerctl

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/claude"
	"github.com/zzzinho/squidward/internal/service"
	"github.com/zzzinho/squidward/internal/worker"
)

func TestEvaluate(t *testing.T) {
	now := time.Date(2026, 1, 10, 12, 0, 0, 0, time.UTC)
	healthy := func() facts {
		return facts{now: now, config: Config{Server: "s", Token: "t", Revision: "r"}, service: &service.Info{Loaded: true, PID: 1},
			alive: true, pinged: true, dockerFound: true, image: true, token: claude.Token{OAuth: true, Expires: now.Add(30 * 24 * time.Hour)},
			state: &State{Service: true, ConfigRevision: "r", Snapshot: worker.Snapshot{State: api.Idle, Connected: true}}}
	}
	stopped := func(cause worker.Cause, reason string) func(*facts) {
		return func(f *facts) {
			f.alive, f.service = false, &service.Info{Loaded: true}
			f.state.State, f.state.Cause, f.state.Reason = api.Stopped, cause, reason
		}
	}
	tests := []struct {
		name     string
		change   func(*facts)
		headline string
		ok       bool
		warning  string
		fixes    []string
	}{
		{name: "모두 정상", change: func(*facts) {}, ok: true, headline: "일할 수 있음: 작업 대기 중"},
		{name: "토큰 만료 임박은 일할 수 있되 주의", change: func(f *facts) { f.token.Expires = now.Add(48 * time.Hour) },
			ok: true, headline: "일할 수 있음", warning: "만료 임박(예상)", fixes: []string{"claude setup-token", "squidward worker setup"}},
		{name: "예상 만료일이 지난 것만으로는 일할 수 없음이 아님", change: func(f *facts) { f.token.Expires = now.Add(-time.Hour) },
			ok: true, headline: "일할 수 있음", warning: "예상 만료일 지남", fixes: []string{"claude setup-token", "squidward worker setup"}},
		{name: "Claude 토큰이 없으면 일할 수 없음", change: func(f *facts) { f.token = claude.Token{} },
			headline: "Claude 토큰 없음", fixes: []string{"claude setup-token", "squidward worker setup"}},
		{name: "Docker 가 꺼져 있으면 일할 수 없음", change: func(f *facts) {
			f.dockerErr, f.image = claude.ErrNoDaemon, false
			f.state.State, f.state.Cause, f.state.Reason = api.Blocked, worker.CauseNotReady, claude.ErrNoDaemon.Error()
		}, headline: "일할 수 없음: Docker 에 접속할 수 없음", fixes: []string{"Docker 실행", "squidward worker logs"}},
		{name: "Docker 가 돌아왔는데 워커가 아직 대기 중", change: func(f *facts) {
			f.state.State, f.state.Cause, f.state.Reason = api.Blocked, worker.CauseNotReady, "Claude 실행 이미지 빌드 실패"
		}, headline: "이미지 빌드 실패", fixes: []string{"squidward worker logs"}},
		{name: "살아 있는 워커의 이미지가 없으면 주의", change: func(f *facts) { f.image = false },
			ok: true, headline: "일할 수 있음", warning: "이미지 없음"},
		{name: "로그인 문제로 멈춘 워커는 토큰 저장 뒤 start", change: stopped(worker.CauseLogin, "Claude 토큰 필요"),
			headline: "워커 멈춤: Claude 토큰 필요", fixes: []string{"claude setup-token", "squidward worker setup", "squidward worker start"}},
		{name: "추가 요금 때문에 멈춘 워커는 크레딧을 끈 뒤 start", change: func(f *facts) { f.alive, f.billing = false, &billingStop{reason: "추가 요금 가능"} },
			headline: "워커 멈춤: 추가 요금 가능", fixes: []string{"claude.ai Settings > Usage 에서 사용량 크레딧 끄기", "squidward worker start"}},
		{name: "토큰 거절로 멈춘 워커는 setup 뒤 start", change: func(f *facts) {
			stopped(worker.CauseToken, "서버가 워커 토큰을 거절")(f)
			f.ping = errTokenRejected
		}, headline: "워커 멈춤: 서버가 워커 토큰을 거절", fixes: []string{"squidward worker setup", "squidward worker start"}},
		{name: "stop 이나 종료 신호로 멈춘 것은 실행 중이 아님", change: stopped(worker.CauseShutdown, "워커 종료"),
			headline: "워커가 실행 중이 아님", fixes: []string{"squidward worker start"}},
		{name: "죽었는데 상태 파일만 남음", change: func(f *facts) { f.alive, f.service = false, &service.Info{} },
			headline: "상태 파일만 남음", fixes: []string{"squidward worker start"}},
		{name: "실행한 적 없음", change: func(f *facts) { f.alive, f.state = false, nil },
			headline: "워커가 실행 중이 아님", fixes: []string{"squidward worker start"}},
		{name: "설정 없음", change: func(f *facts) { f.alive, f.state, f.config = false, nil, Config{} },
			headline: "저장된 설정 없음", fixes: []string{"squidward worker setup", "squidward worker start"}},
		{name: "설정이 환경 변수에만 있어도 추가 요금의 정지를 먼저 표시", change: func(f *facts) {
			f.alive, f.state, f.config, f.service, f.billing = false, nil, Config{}, nil, &billingStop{reason: "추가 요금 가능"}
		}, headline: "워커 멈춤: 추가 요금 가능", fixes: []string{"claude.ai Settings > Usage 에서 사용량 크레딧 끄기", "squidward worker run"}},
		{name: "서버 접속 불가", change: func(f *facts) { f.ping = errors.New("서버 접속 불가") },
			headline: "서버 접속 불가", fixes: []string{"서버 s 실행 확인"}},
		{name: "서버는 닿는데 워커의 요청은 실패", change: func(f *facts) { f.state.Connected = false },
			headline: "워커의 마지막 서버 요청 실패", fixes: []string{"squidward worker logs"}},
		{name: "한도 초과로 휴식", change: func(f *facts) { f.state.State, f.state.Until = api.Resting, now.Add(time.Minute) },
			headline: "휴식 중, 12:01 까지"},
		{name: "남은 작업을 실행하는 중에도 휴식 이유 표시", change: func(f *facts) { f.state.State, f.state.Until = api.Busy, now.Add(time.Minute) },
			headline: "휴식 중, 12:01 까지"},
		{name: "저장한 설정이 미반영이면 주의", change: func(f *facts) { f.state.ConfigRevision = "old" },
			ok: true, headline: "일할 수 있음", warning: "미반영", fixes: []string{"squidward worker start"}},
		{name: "서비스 관리자가 없으면 run 안내", change: func(f *facts) { f.alive, f.state, f.service = false, nil, nil },
			headline: "실행 중이 아님", fixes: []string{"squidward worker run"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := healthy()
			tt.change(&f)
			r := evaluate(f)
			for _, w := range r.warnings {
				if strings.HasSuffix(r.headline, w) {
					t.Errorf("첫 줄의 이유가 주의에 반복: %q", w)
				}
			}
			if r.ok != tt.ok || !strings.Contains(r.headline, tt.headline) || !slices.Equal(r.fixes, tt.fixes) ||
				!strings.Contains(strings.Join(r.warnings, "\n"), tt.warning) {
				t.Errorf("evaluate = %+v", r)
			}
		})
	}
}
