package server

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/store"
)

var errResultTooLarge = errors.New("chunks exceed the result limit")

// relay 는 실행 중인 시도의 조각을 메모리에 보관하고 구독자를 깨움.
type relay struct {
	store *store.Store
	// ingest 는 임대 확인과 버퍼 변경을 묶어, 끝난 시도의 버퍼가 다시 생기지 않게 함. 구독자는 잡지 않음.
	ingest      sync.Mutex
	mu          sync.Mutex
	buffers     map[string]*buffer
	subscribers map[string]map[*subscriber]struct{}
}

// buffer 는 임대 토큰 하나의 조각. text 는 뒤에 붙이기만 하므로 읽은 slice 는 잠금 없이 사용 가능.
type buffer struct {
	token  string
	text   []byte
	expiry *time.Timer
}

// subscriber 의 채널은 신호가 겹쳐도 보내는 쪽이 기다리지 않도록 크기 1.
type subscriber struct {
	chunked, finished chan struct{}
}

func signal(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

func newRelay(st *store.Store) *relay {
	return &relay{store: st, buffers: map[string]*buffer{}, subscribers: map[string]map[*subscriber]struct{}{}}
}

func (r *relay) subscribe(id string) (*subscriber, func()) {
	sub := &subscriber{chunked: make(chan struct{}, 1), finished: make(chan struct{}, 1)}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.subscribers[id] == nil {
		r.subscribers[id] = map[*subscriber]struct{}{}
	}
	r.subscribers[id][sub] = struct{}{}
	return sub, func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		delete(r.subscribers[id], sub)
		if len(r.subscribers[id]) == 0 {
			delete(r.subscribers, id)
		}
	}
}

// read 는 가진 조각. 빈 token 은 버퍼 없음.
func (r *relay) read(id string) (token string, text []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if b := r.buffers[id]; b != nil {
		return b.token, b.text
	}
	return "", nil
}

// add 는 조각을 이어 붙이고 가진 길이를 반환. 임대 토큰이 바뀌면 새 시도라 버퍼를 비움.
func (r *relay) add(ctx context.Context, id string, c api.Chunk) (int, error) {
	r.ingest.Lock()
	defer r.ingest.Unlock()
	until, err := r.store.Lease(ctx, id, c.LeaseToken)
	if err != nil {
		return 0, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	b := r.buffers[id]
	if b == nil || b.token != c.LeaseToken {
		if b != nil {
			b.expiry.Stop()
		}
		b = &buffer{token: c.LeaseToken}
		b.expiry = time.AfterFunc(time.Until(until), func() { r.expire(id, b) })
		r.buffers[id] = b
	}
	// 빠진 부분이 있는 조각은 버리고, 겹치는 부분은 제외.
	if overlap := len(b.text) - c.Offset; overlap >= 0 && overlap < len(c.Text) {
		rest := c.Text[overlap:]
		if len(b.text)+len(rest) > maxFinishBody {
			return 0, errResultTooLarge
		}
		b.text = append(b.text, rest...)
	}
	for sub := range r.subscribers[id] {
		signal(sub.chunked)
	}
	return len(b.text), nil
}

// finish 는 끝난 시도의 버퍼를 지우고 구독자가 작업 상태를 확인하게 함.
func (r *relay) finish(id, token string) {
	r.ingest.Lock()
	defer r.ingest.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if b := r.buffers[id]; b != nil && b.token == token {
		b.expiry.Stop()
		delete(r.buffers, id)
	}
	for sub := range r.subscribers[id] {
		signal(sub.finished)
	}
}

// expire 는 완료 보고 없이 끝난 시도의 버퍼 삭제. 하트비트로 연장된 임대는 다시 예약.
// 확인에 실패해도 삭제. 워커가 처음부터 다시 채움.
func (r *relay) expire(id string, b *buffer) {
	r.ingest.Lock()
	defer r.ingest.Unlock()
	until, err := r.store.Lease(context.Background(), id, b.token)
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.buffers[id] != b:
	case err != nil:
		delete(r.buffers, id)
	default:
		b.expiry.Reset(max(time.Until(until), pollInterval))
	}
}
