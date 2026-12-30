package server

import (
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zzzinho/squidward/internal/anthropic"
	fake "github.com/zzzinho/squidward/internal/anthropic/anthropictest"
	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/store"
	"github.com/zzzinho/squidward/internal/store/storetest"
)

const recheck = 3 * time.Second

var (
	lowCredit = fake.Failure{Status: 400, Type: "invalid_request_error", Message: "Your credit balance is too low to access the Anthropic API."}
	badKey    = fake.Failure{Status: 401, Type: "authentication_error", Message: "invalid x-api-key"}
)

// fakeAPI 의 reply 는 시험 도중에 바꿀 수 있음. calls 는 받은 요청 수.
type fakeAPI struct {
	mu    sync.Mutex
	reply http.HandlerFunc
	calls int
}

func (a *fakeAPI) set(reply http.HandlerFunc) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.reply = reply
}

func (a *fakeAPI) count() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.calls
}

func (a *fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	io.Copy(io.Discard, r.Body)
	a.mu.Lock()
	a.calls++
	reply := a.reply
	a.mu.Unlock()
	reply(w, r)
}

func answer(chunks ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) { fake.Reply(w, chunks...) }
}

func refuse(f fake.Failure) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) { fake.Fail(w, f) }
}

// hang 은 release 가 닫히거나 요청이 끊길 때까지 응답하지 않음.
func hang(release <-chan struct{}) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
			fake.Reply(w, "late")
		case <-r.Context().Done():
		}
	}
}

// apiLive 는 API 처리를 켠 서버. stop 은 Run 을 끝내고 반환까지 대기.
type apiLive struct {
	*live
	srvAPI *fakeAPI
	s      *Server
	source string
	stop   func()
}

// broken 은 fn 이 도는 동안 작업을 읽고 쓰는 DB 접근이 모두 실패하는 상태.
func (l *apiLive) broken(fn func()) {
	l.t.Helper()
	db := openDB(l.t, l.source)
	rename := func(from, to string) {
		l.t.Helper()
		if _, err := db.Exec("ALTER TABLE " + from + " RENAME TO " + to); err != nil {
			l.t.Fatal(err)
		}
	}
	rename("jobs", "jobs_away")
	fn()
	rename("jobs_away", "jobs")
}

// openDB 는 Store 를 거치지 않는 연결.
func openDB(t *testing.T, source string) *sql.DB {
	t.Helper()
	driver := "pgx"
	if !strings.Contains(source, "://") {
		driver, source = "sqlite", source+"?_pragma=busy_timeout(5000)"
	}
	db, err := sql.Open(driver, source)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func newAPILive(t *testing.T, reply http.HandlerFunc) *apiLive {
	upstream := &fakeAPI{reply: reply}
	api := httptest.NewServer(upstream)
	t.Cleanup(api.Close)
	source := storetest.Source(t)
	st, err := store.Open(source, defaults)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	s, err := New(st, Config{WorkerToken: "worker", API: anthropic.New("sk-test", api.URL), Concurrency: 4, Recheck: recheck},
		slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	ran := make(chan struct{})
	go func() {
		defer close(ran)
		s.Run(ctx)
	}()
	stop := func() {
		cancel()
		<-ran
	}
	t.Cleanup(stop)
	k, err := st.IssueKey(context.Background(), "blog")
	if err != nil {
		t.Fatal(err)
	}
	l := &live{t: t, f: fixture{h: s, st: st, keys: map[string]string{"worker": "worker", "caller": k.Secret}}, streams: map[string]*sse{}}
	l.serve(nil)
	t.Cleanup(func() {
		for _, s := range l.streams {
			s.cancel()
		}
		l.srv.Close()
	})
	return &apiLive{live: l, srvAPI: upstream, s: s, source: source, stop: stop}
}

// submit 은 저장소에 바로 등록. 스트림 요청의 HTTP 등록은 작업이 끝날 때까지 반환하지 않음.
func (l *apiLive) submit(body string) string {
	l.t.Helper()
	var req api.JobRequest
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		l.t.Fatal(err)
	}
	id, err := l.f.st.Create(context.Background(), "blog", req, "")
	if err != nil {
		l.t.Fatal(err)
	}
	return id
}

func (l *apiLive) detail(id string) store.JobDetail {
	l.t.Helper()
	d, err := l.f.st.Detail(context.Background(), id)
	if err != nil {
		l.t.Fatal(err)
	}
	return d
}

func (l *apiLive) job(id string) api.Job {
	l.t.Helper()
	code, resp := l.f.do("GET", "/v1/jobs/"+id+"?wait=5", "caller", "", "")
	var job api.Job
	if code != 200 || json.Unmarshal([]byte(resp), &job) != nil {
		l.t.Fatalf("get: %d %s", code, resp)
	}
	return job
}

func (l *apiLive) claimNow() *api.Claim {
	l.t.Helper()
	code, resp := l.f.do("POST", "/v1/worker/claim", "worker", "", "")
	if code == http.StatusNoContent {
		return nil
	}
	var c api.Claim
	if code != 200 || json.Unmarshal([]byte(resp), &c) != nil {
		l.t.Fatalf("claim: %d %s", code, resp)
	}
	return &c
}

func (l *apiLive) finishLocal(c *api.Claim, result string) {
	l.t.Helper()
	body, _ := json.Marshal(api.Finish{LeaseToken: c.LeaseToken, Outcome: api.Outcome{Kind: api.Success, Result: result}})
	if code, resp := l.f.do("POST", "/v1/worker/jobs/"+c.ID+"/finish", "worker", "", string(body)); code != 204 {
		l.t.Fatalf("finish: %d %s", code, resp)
	}
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("timeout: " + what)
		}
	}
}

// apiState 는 관리자 화면이 읽는 API 처리의 상태.
func (l *apiLive) apiState() store.APIState {
	l.t.Helper()
	o, err := l.f.st.Overview(context.Background())
	if err != nil {
		l.t.Fatal(err)
	}
	return o.API
}

// released 는 로컬로 전환하고 소진된 작업의 반납까지 대기. 전환이 반납보다 먼저.
func (l *apiLive) released(id string) {
	l.t.Helper()
	eventually(l.t, "released", func() bool { return l.apiState().Local && l.detail(id).Status == api.Queued })
}

func TestAPIJob(t *testing.T) {
	const schemaJob = `{"model":"m","prompt":"p","json_schema":{"type":"object"}}`
	tests := []struct {
		name     string
		job      string
		reply    http.HandlerFunc
		want     string
		attempts int
		calls    int
	}{
		{"비동기 작업의 성공", asyncJob, answer("he", "llo"),
			`{"status":"succeeded","result":"hello","source":"api"}`, 0, 1},
		{"json_schema 작업의 성공", schemaJob, answer(`{"a":1}`),
			`{"status":"succeeded","result":"{\"a\":1}","structured_output":{"a":1},"source":"api"}`, 0, 1},
		{"인증 실패는 작업 실패", asyncJob, refuse(badKey),
			`{"status":"failed","reason":"Claude API 인증 실패 (401): 서버의 API 키 확인 필요","source":"api"}`, 0, 1},
		{"요청 오류는 작업 실패", asyncJob, refuse(fake.Failure{Status: 404, Type: "not_found_error", Message: "model: m"}),
			`{"status":"failed","reason":"Claude API 404: model: m","source":"api"}`, 0, 1},
		{"일시 오류는 3회 시도 뒤 실패", asyncJob, func(w http.ResponseWriter, _ *http.Request) {
			fake.Start(w)
			fake.StreamFail(w, fake.Failure{Type: "overloaded_error", Message: "busy"})
		}, `{"status":"failed","reason":"3회 시도 소진: Claude API 오류: busy","source":"api"}`, 3, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := newAPILive(t, tt.reply)
			id := l.submit(tt.job)
			eventually(t, "finished", func() bool { s := l.detail(id).Status; return s == api.Succeeded || s == api.Failed })
			got, _ := json.Marshal(l.job(id))
			d := l.detail(id)
			if string(got) != tt.want || d.Attempts != tt.attempts || l.srvAPI.count() != tt.calls || d.History[0].Source != api.SourceAPI {
				t.Errorf("got %s, attempts %d, calls %d", got, d.Attempts, l.srvAPI.count())
			}
			if l.apiState().Local {
				t.Error("switched to local")
			}
		})
	}
}

func TestAPIStream(t *testing.T) {
	var first sync.Once
	proceed := make(chan struct{})
	l := newAPILive(t, func(w http.ResponseWriter, _ *http.Request) {
		cut := false
		first.Do(func() { cut = true })
		if cut {
			fake.Start(w)
			fake.Delta(w, "버릴 조각")
			<-proceed
			fake.Cut()
		}
		fake.Reply(w, "새 ", "답")
	})
	post("a", "")(l.live)
	see("a", delta("버릴 조각"))(l.live)
	close(proceed)
	see("a", reset)(l.live)
	// 둘째 시도의 조각은 완료가 빠르면 합쳐져 도착.
	var text string
	for {
		e, ok := l.next("a")
		if !ok {
			t.Fatal("stream ended")
		}
		data, isDelta := strings.CutPrefix(e, "delta ")
		if !isDelta {
			if want := `done {"status":"succeeded","result":"새 답","source":"api"}`; e != want || text != "새 답" {
				t.Errorf("text %q, done %q", text, e)
			}
			return
		}
		var d api.Delta
		json.Unmarshal([]byte(data), &d)
		text += d.Text
	}
}

// settle 은 API 의 응답이 서버에 도착해 DB 접근이 실패할 때까지의 여유.
const settle = 300 * time.Millisecond

func TestAPIStreamKeepsChunks(t *testing.T) {
	tests := []struct {
		name string
		// second 는 둘째 조각을 보내는 send 를 부름.
		second func(l *apiLive, id string, send func())
	}{
		{"전달에 실패한 조각은 다음 조각과 함께 도착", func(l *apiLive, _ string, send func()) {
			l.broken(func() {
				send()
				time.Sleep(settle)
			})
		}},
		{"서버가 조각을 잃으면 처음부터 다시 채움", func(l *apiLive, id string, send func()) {
			token, _ := l.s.relay.read(id)
			l.s.relay.finish(id, token)
			send()
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			next := make(chan string)
			l := newAPILive(t, func(w http.ResponseWriter, r *http.Request) {
				fake.Start(w)
				for {
					select {
					case text := <-next:
						fake.Delta(w, text)
					case <-r.Context().Done():
						return
					}
				}
			})
			id := l.submit(streamJob)
			have := func(want string) {
				t.Helper()
				eventually(t, want, func() bool { _, text := l.s.relay.read(id); return string(text) == want })
			}
			next <- "가"
			have("가")
			tt.second(l, id, func() { next <- "나" })
			next <- "다"
			have("가나다")
		})
	}
}

func TestAPIReportRetried(t *testing.T) {
	tests := []struct {
		name  string
		reply http.HandlerFunc
		want  string
	}{
		{"완료 보고가 실패해도 API 를 다시 부르지 않고 결과 저장", answer("ok"), `{"status":"succeeded","result":"ok","source":"api"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			release := make(chan struct{})
			l := newAPILive(t, func(w http.ResponseWriter, r *http.Request) {
				<-release
				tt.reply(w, r)
			})
			id := l.submit(asyncJob)
			eventually(t, "call", func() bool { return l.srvAPI.count() == 1 })
			l.broken(func() {
				close(release)
				time.Sleep(settle)
			})
			got, _ := json.Marshal(l.job(id))
			if string(got) != tt.want || l.srvAPI.count() != 1 {
				t.Errorf("got %s, calls %d", got, l.srvAPI.count())
			}
		})
	}
}

func TestAPIUsedFirst(t *testing.T) {
	release := make(chan struct{})
	l := newAPILive(t, hang(release))
	var ids []string
	// 동시 처리 상한(4)을 넘는 작업은 대기해도 워커에 배정하지 않음.
	for range 6 {
		ids = append(ids, l.submit(asyncJob))
	}
	eventually(t, "4 calls", func() bool { return l.srvAPI.count() == 4 })
	if c := l.claimNow(); c != nil {
		t.Errorf("worker claimed %s", c.ID)
	}
	// 비동기가 상한까지 차도 스트리밍은 바로 시작.
	ids = append(ids, l.submit(streamJob))
	eventually(t, "stream call", func() bool { return l.srvAPI.count() == 5 })
	close(release)
	for _, id := range ids {
		if job := l.job(id); job.Source != api.SourceAPI || job.Status != api.Succeeded {
			t.Errorf("job %+v", job)
		}
	}
}

func TestAPIFallbackAndRecovery(t *testing.T) {
	l := newAPILive(t, refuse(lowCredit))
	first := l.submit(asyncJob)
	l.released(first)

	c := l.claimNow()
	if c == nil || c.ID != first {
		t.Fatalf("claim = %+v", c)
	}
	l.finishLocal(c, "local answer")
	d := l.detail(first)
	if job := l.job(first); job.Source != api.SourceLocal || d.Attempts != 0 || len(d.History) != 2 ||
		d.History[0].Source != api.SourceAPI || d.History[0].Kind != api.WorkerError || d.History[1].Source != api.SourceLocal {
		t.Fatalf("job %+v, history %+v", job, d.History)
	}

	// 시험할 때가 되기 전에는 API 를 부르지 않음.
	second := l.submit(asyncJob)
	if c := l.claimNow(); c == nil || c.ID != second || l.srvAPI.count() != 1 {
		t.Fatalf("claim = %+v, calls %d", c, l.srvAPI.count())
	} else {
		l.finishLocal(c, "x")
	}

	// 소진이 계속되면 시험한 작업은 반납되어 워커가 처리.
	time.Sleep(recheck)
	third := l.submit(asyncJob)
	eventually(t, "probe", func() bool {
		return l.srvAPI.count() == 2 && l.detail(third).Status == api.Queued && len(l.detail(third).History) == 1
	})
	if c := l.claimNow(); c == nil || c.ID != third {
		t.Fatalf("claim = %+v", c)
	} else {
		l.finishLocal(c, "x")
	}

	l.srvAPI.set(answer("api answer"))
	time.Sleep(recheck)
	fourth := l.submit(asyncJob)
	eventually(t, "recovered", func() bool { return !l.apiState().Local })
	if job := l.job(fourth); job.Source != api.SourceAPI || *job.Result != "api answer" {
		t.Errorf("job %+v", job)
	}
	l.srvAPI.set(hang(nil))
	l.submit(asyncJob)
	if c := l.claimNow(); c != nil {
		t.Errorf("worker claimed %s", c.ID)
	}
}

func TestAPIProbesOneJob(t *testing.T) {
	l := newAPILive(t, refuse(lowCredit))
	l.released(l.submit(asyncJob))
	l.finishLocal(l.claimNow(), "x")

	release := make(chan struct{})
	defer close(release)
	l.srvAPI.set(hang(release))
	time.Sleep(recheck)
	for range 3 {
		l.submit(asyncJob)
		l.submit(streamJob)
	}
	eventually(t, "probe", func() bool { return l.srvAPI.count() == 2 })
	// 시험이 도는 동안 나머지 비동기 작업은 워커가 처리하고, API 는 더 가져가지 않음.
	workers := 0
	for c := l.claimNow(); c != nil; c = l.claimNow() {
		l.finishLocal(c, "x")
		workers++
	}
	time.Sleep(2 * pollInterval)
	if workers < 2 || l.srvAPI.count() != 2 {
		t.Errorf("workers %d, calls %d", workers, l.srvAPI.count())
	}
}

// 전환 전에 시작한 호출이 자리를 모두 차지하면 시험할 작업을 가져갈 수 없음. 그동안에도 워커는 처리.
func TestAPIFullDoesNotHoldWorkers(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	l := newAPILive(t, hang(release))
	for range 4 {
		l.submit(asyncJob)
	}
	eventually(t, "4 calls", func() bool { return l.srvAPI.count() == 4 })
	l.srvAPI.set(refuse(lowCredit))
	l.released(l.submit(streamJob))
	if code, resp := l.f.do("POST", "/v1/worker/claim?stream=true", "worker", "", ""); code != 200 {
		t.Fatalf("stream claim: %d %s", code, resp)
	}

	time.Sleep(recheck)
	id := l.submit(asyncJob)
	eventually(t, "worker claim", func() bool {
		c := l.claimNow()
		return c != nil && c.ID == id
	})
}

func TestAPIAuthFailureShown(t *testing.T) {
	l := newAPILive(t, refuse(badKey))
	l.submit(asyncJob)
	eventually(t, "auth", func() bool { return !l.apiState().AuthFailedAt.IsZero() })
	l.srvAPI.set(answer("ok"))
	l.submit(asyncJob)
	eventually(t, "cleared", func() bool { return l.apiState().AuthFailedAt.IsZero() })
}

func TestAPIShutdownReleases(t *testing.T) {
	l := newAPILive(t, hang(nil))
	async, stream := l.submit(asyncJob), l.submit(streamJob)
	eventually(t, "running", func() bool { return l.srvAPI.count() == 2 })
	l.stop()
	for _, id := range []string{async, stream} {
		d := l.detail(id)
		if d.Status != api.Queued || d.Attempts != 0 || len(d.History) != 1 ||
			d.History[0].Kind != api.WorkerError || d.History[0].Source != api.SourceAPI {
			t.Errorf("%+v", d)
		}
	}
}

func TestNewConfig(t *testing.T) {
	runner := anthropic.New("sk-test", "http://127.0.0.1:1")
	tests := []struct {
		name   string
		cfg    Config
		ok     bool
		worker int
	}{
		{"워커 토큰만", Config{WorkerToken: "worker"}, true, 204},
		{"API 만이면 워커 API 는 401", Config{API: runner, Concurrency: 1, Recheck: time.Minute}, true, 401},
		{"둘 다 없으면 거절", Config{}, false, 0},
		{"API 의 동시 처리 상한이 없으면 거절", Config{API: runner, Recheck: time.Minute}, false, 0},
		{"API 의 재확인 간격이 없으면 거절", Config{API: runner, Concurrency: 1}, false, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st, err := store.Open(storetest.Source(t), defaults)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { st.Close() })
			s, err := New(st, tt.cfg, slog.New(slog.DiscardHandler))
			if (err == nil) != tt.ok {
				t.Fatalf("err = %v", err)
			}
			if !tt.ok {
				return
			}
			// 워커 토큰이 없는 서버는 빈 토큰도 거절.
			for _, token := range []string{tt.cfg.WorkerToken, ""} {
				r := httptest.NewRequest("GET", "/v1/worker/ping", nil)
				r.Header.Set("Authorization", "Bearer "+token)
				w := httptest.NewRecorder()
				s.ServeHTTP(w, r)
				want := tt.worker
				if token == "" {
					want = 401
				}
				if w.Code != want {
					t.Errorf("token %q: %d, want %d", token, w.Code, want)
				}
			}
		})
	}
}

func TestAPIStateIsSaved(t *testing.T) {
	runner := anthropic.New("sk-test", "http://127.0.0.1:1")
	old := store.APIState{Configured: true, Local: true}
	tests := []struct {
		name string
		cfg  Config
		want store.APIState
	}{
		{"API 를 처리하는 서버는 시작할 때 사용 중을 기록", Config{API: runner, Concurrency: 1, Recheck: time.Minute}, store.APIState{Configured: true}},
		{"API 가 없는 서버는 시작할 때 미설정을 기록", Config{WorkerToken: "worker"}, store.APIState{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st, err := store.Open(storetest.Source(t), defaults)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { st.Close() })
			if err := st.SaveAPIState(context.Background(), old); err != nil {
				t.Fatal(err)
			}
			s, err := New(st, tt.cfg, slog.New(slog.DiscardHandler))
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			s.Run(ctx)
			if o, err := st.Overview(context.Background()); err != nil || o.API != tt.want {
				t.Errorf("state = %+v, %v, want %+v", o.API, err, tt.want)
			}
		})
	}
}

// 배포가 겹치면 옛 프로세스가 자기 상태를 나중에 기록할 수 있음.
func TestAPIStateOverwrittenByAnotherProcess(t *testing.T) {
	l := newAPILive(t, answer("ok"))
	l.job(l.submit(asyncJob))
	if err := l.f.st.SaveAPIState(context.Background(), store.APIState{Configured: true, Local: true}); err != nil {
		t.Fatal(err)
	}
	l.job(l.submit(asyncJob))
	if got := l.apiState(); got.Local {
		t.Errorf("state = %+v", got)
	}
}

// 상태 기록의 실패는 작업 처리를 막지 않음.
func TestAPIRunsWithoutSavedState(t *testing.T) {
	tests := []struct {
		name  string
		table string
	}{
		{"상태 표가 없어도 작업은 성공", "api_state"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			source := storetest.Source(t)
			st, err := store.Open(source, defaults)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { st.Close() })
			if _, err := openDB(t, source).Exec("DROP TABLE " + tt.table); err != nil {
				t.Fatal(err)
			}
			upstream := httptest.NewServer(&fakeAPI{reply: answer("ok")})
			t.Cleanup(upstream.Close)
			s, err := New(st, Config{API: anthropic.New("sk-test", upstream.URL), Concurrency: 1, Recheck: time.Minute}, slog.New(slog.DiscardHandler))
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			ran := make(chan struct{})
			go func() {
				defer close(ran)
				s.Run(ctx)
			}()
			defer func() {
				cancel()
				<-ran
			}()
			id, err := st.Create(context.Background(), "blog", api.JobRequest{Model: "m", Prompt: "p"}, "")
			if err != nil {
				t.Fatal(err)
			}
			eventually(t, "succeeded", func() bool {
				job, err := st.Get(context.Background(), "blog", id)
				return err == nil && job.Status == api.Succeeded
			})
		})
	}
}
