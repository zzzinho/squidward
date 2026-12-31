package server

import (
	"sync"
	"time"

	"github.com/zzzinho/squidward/internal/llm"
)

// APIState 는 관리자 화면에 보이는 API 처리의 상태.
type APIState struct {
	Configured bool
	// Local 은 크레딧 소진으로 로컬 워커가 처리하는 상태.
	Local bool
	// NextCheck 는 Local 에서 다음으로 API 를 시험하는 시각. 지났으면 다음 작업으로 시험.
	NextCheck time.Time
	// AuthFailedAt 은 마지막 인증 실패. 이후에 성공한 호출이 있으면 빈 값.
	AuthFailedAt time.Time
}

// upstream 은 작업을 API 와 로컬 워커 중 어디에 배정할지의 스위치. 메모리에만 유지.
//
// API 사용 중에는 API 만 배정받음. 로컬에서는 워커가 배정받고, recheck 마다 작업 하나만 API 로 시험(probe).
type upstream struct {
	recheck time.Duration
	// gate 는 admit 부터 claim 까지 읽기 잠금. done 은 쓰기 잠금으로, 전환 전에 admit 한 claim 이 끝나기를 기다림.
	gate sync.RWMutex

	mu    sync.Mutex
	local bool
	next  time.Time
	// probing 은 한 통로가 시험 작업을 가져오거나 실행 중. probeClaimed 는 작업을 실제로 가져옴.
	probing, probeClaimed bool
	// full 은 stream 별로 API 의 빈 자리가 없음. 이 통로는 시험할 작업을 가져갈 수 없음.
	full         map[bool]bool
	authFailedAt time.Time
}

// admit 는 API 가 작업을 하나 가져와도 되는지. probe 이면 claimed, done 이나 abandon 으로 끝내야 함.
func (u *upstream) admit() (probe, ok bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	switch {
	case !u.local:
		return false, true
	case u.probing || time.Now().Before(u.next):
		return false, false
	}
	u.probing = true
	return true, true
}

// abandon 은 가져올 작업이 없던 시험.
func (u *upstream) abandon(probe bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if probe {
		u.probing = false
	}
}

func (u *upstream) setFull(stream, full bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.full[stream] = full
}

func (u *upstream) claimed(probe bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if probe {
		u.probeClaimed = true
	}
}

// done 은 실행 결과의 반영. 작업을 반납하기 전에 불러야 반납한 작업이 API 로 다시 가지 않음.
// 진행 중인 claim 도 반납한 작업을 가져갈 수 있어 gate 로 대기.
// 로컬에서 돌아오는 것은 시험의 성공뿐. 소진 전에 시작한 호출의 늦은 성공은 근거가 아님.
func (u *upstream) done(probe bool, verdict llm.Verdict) (changed bool) {
	u.gate.Lock()
	defer u.gate.Unlock()
	u.mu.Lock()
	defer u.mu.Unlock()
	was := u.local
	switch verdict {
	case llm.Succeeded:
		u.authFailedAt = time.Time{}
		if probe {
			u.local = false
		}
	case llm.RateLimited:
		u.local, u.next = true, time.Now().Add(u.recheck)
	case llm.LoggedOut:
		u.authFailedAt = time.Now()
	}
	if probe {
		u.probing, u.probeClaimed = false, false
		if verdict != llm.Succeeded {
			u.next = time.Now().Add(u.recheck)
		}
	}
	return was != u.local
}

// workersAllowed 는 워커에 배정해도 되는지. 시험할 때가 되면 시험이 작업 하나를 먼저 가져갈 때까지 거절.
// API 에 빈 자리가 없는 통로는 시험이 가져갈 수 없으므로 거절하지 않음.
func (u *upstream) workersAllowed(stream bool) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.local && (u.probeClaimed || u.full[stream] || time.Now().Before(u.next))
}

func (u *upstream) state() APIState {
	u.mu.Lock()
	defer u.mu.Unlock()
	s := APIState{Configured: true, Local: u.local, AuthFailedAt: u.authFailedAt}
	if u.local {
		s.NextCheck = u.next
	}
	return s
}
