package claude

// 작업 컨테이너의 네트워크 제한. SQUIDWARD_DOCKER_TEST=1 로 실행.

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zzzinho/squidward/internal/api"
	"github.com/zzzinho/squidward/internal/llm"
)

// probeScript 는 argv[1] 의 시도마다 결과 하나를 JSON 으로 출력.
const probeScript = `
const net = require('net'), dns = require('dns').promises, http = require('http');
const tcp = (host, port) => new Promise((done) => {
  const s = net.connect({ host, port });
  const end = (x) => { s.destroy(); done(x); };
  s.setTimeout(4000, () => end('blocked'));
  s.on('connect', () => end('open'));
  s.on('error', () => end('blocked'));
});
const tunnel = (path) => new Promise((done) => {
  const req = http.request({ host: 'relay', port: 3128, method: 'CONNECT', path });
  req.setTimeout(5000, () => req.destroy(new Error('timeout')));
  req.on('connect', (res, s) => {
    if (res.statusCode !== 200) { s.destroy(); return done(String(res.statusCode)); }
    s.once('data', (d) => { s.destroy(); done('200 ' + d); });
    s.write('ping');
  });
  req.on('error', (e) => done(e.message));
  req.end();
});
const get = (path) => new Promise((done) => {
  const req = http.request({ host: 'relay', port: 3128, path }, (res) => { res.resume(); done(String(res.statusCode)); });
  req.setTimeout(5000, () => req.destroy(new Error('timeout')));
  req.on('error', (e) => done(e.message));
  req.end();
});
(async () => {
  const out = [];
  for (const [kind, a, b] of JSON.parse(process.argv[1])) {
    if (kind === 'tcp') out.push(await tcp(a, b));
    if (kind === 'dns') out.push(await dns.lookup(a).then(() => 'resolved', () => 'blocked'));
    if (kind === 'connect') out.push(await tunnel(a));
    if (kind === 'get') out.push(await get(a));
    if (kind === 'route') out.push(require('fs').readFileSync('/proc/net/route', 'utf8').split('\n').some((l) => l.split('\t')[1] === '00000000') ? 'default' : 'none');
  }
  console.log(JSON.stringify(out));
})();
`

type attempt struct {
	name string
	args []any
	want string
}

// probe 는 작업과 같은 인자의 컨테이너에서 접속을 시도.
func probe(t *testing.T, r *Runner, attempts []attempt) {
	t.Helper()
	var plan [][]any
	for _, a := range attempts {
		plan = append(plan, a.args)
	}
	arg, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	stderr, err := r.container(context.Background(), nil, &out, "node", "-e", probeScript, string(arg))
	var got []string
	if err == nil {
		err = json.Unmarshal([]byte(out.String()), &got)
	}
	if err != nil || len(got) != len(attempts) {
		t.Fatalf("%v: %s %s", err, stderr, out.String())
	}
	for i, a := range attempts {
		t.Run(a.name, func(t *testing.T) {
			if got[i] != a.want {
				t.Errorf("got %q, want %q", got[i], a.want)
			}
		})
	}
}

// echoServer 는 받은 글을 돌려주는 loopback 서버의 포트.
func echoServer(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() { defer c.Close(); io.Copy(c, c) }()
		}
	}()
	_, port, _ := net.SplitHostPort(l.Addr().String())
	return port
}

// hostIP 는 컨테이너에서 보이는 host.docker.internal 의 주소.
func hostIP(t *testing.T) string {
	return dockerCmd(t, "run", "--rm", Image, "node", "-e", "require('dns').lookup('host.docker.internal',4,(e,a)=>console.log(a))")
}

func TestDockerEgress(t *testing.T) {
	port := echoServer(t)
	f := newFakeAPI(t)
	_, apiPort, _ := net.SplitHostPort(strings.TrimPrefix(f.url, "http://"))

	blocked := func(ip string) []attempt {
		return []attempt{
			{"기본 경로 없음", []any{"route"}, "none"},
			{"호스트 loopback 을 이름으로 접속 불가", []any{"tcp", "host.docker.internal", port}, "blocked"},
			{"호스트 loopback 을 IP 로 접속 불가", []any{"tcp", ip, port}, "blocked"},
			{"외부 인터넷 직접 접속 불가", []any{"tcp", "1.1.1.1", 443}, "blocked"},
			{"Claude API 직접 접속 불가", []any{"tcp", "api.anthropic.com", 443}, "blocked"},
			{"외부 이름 해석 불가", []any{"dns", "example.com"}, "blocked"},
		}
	}

	t.Run("https 목적지", func(t *testing.T) {
		r := dockerRunner(t, "https://host.docker.internal:"+port)
		ip := hostIP(t)
		probe(t, r, append(blocked(ip),
			attempt{"허용 목적지의 CONNECT 통과", []any{"connect", "host.docker.internal:" + port}, "200 ping"},
			attempt{"같은 호스트의 다른 포트 거절", []any{"connect", "host.docker.internal:" + apiPort}, "403"},
			attempt{"같은 곳의 IP 거절", []any{"connect", ip + ":" + port}, "403"},
			attempt{"다른 목적지 거절", []any{"connect", "example.com:443"}, "403"},
			attempt{"https 목적지의 평문 요청 거절", []any{"get", "http://host.docker.internal:" + port + "/"}, "403"},
		))
		if logs := dockerCmd(t, "logs", r.relayName()); !strings.Contains(logs, "거절: CONNECT example.com:443") {
			t.Errorf("logs = %s", logs)
		}
	})
	t.Run("http 목적지", func(t *testing.T) {
		r := dockerRunner(t, f.url)
		probe(t, r, []attempt{
			{"허용 목적지의 요청 통과", []any{"get", f.url + "/none"}, "404"},
			{"다른 포트 거절", []any{"get", "http://host.docker.internal:" + port + "/"}, "403"},
			{"http 목적지의 CONNECT 거절", []any{"connect", "host.docker.internal:" + apiPort}, "403"},
		})
	})
}

// 기본 목적지의 중계는 api.anthropic.com 으로만. 요청은 보내지 않고 터널만 확인.
func TestDockerDefaultTarget(t *testing.T) {
	r := dockerRunner(t, "")
	var out strings.Builder
	const script = `const req=require('http').request({host:'relay',port:3128,method:'CONNECT',path:'api.anthropic.com:443'});
req.on('connect',(res,s)=>{console.log(res.statusCode);s.destroy()});req.end()`
	if stderr, err := r.container(context.Background(), nil, &out, "node", "-e", script); err != nil || out.String() != "200\n" {
		t.Errorf("%v %s %q", err, stderr, out.String())
	}
}

func TestDockerRelayLost(t *testing.T) {
	f := newFakeAPI(t)
	r := dockerRunner(t, f.url)
	run := func() llm.Result {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		return r.Run(ctx, api.JobRequest{Model: "haiku", Prompt: "p"}, nil)
	}
	recover := func(t *testing.T) {
		if err := r.Prepare(context.Background()); err != nil {
			t.Fatal(err)
		}
		if got := run(); got.Verdict != llm.Succeeded {
			t.Errorf("다시 만든 뒤 %+v", got)
		}
	}
	tests := []struct {
		name string
		lose func()
	}{
		{"중계 강제 삭제", func() { dockerCmd(t, "rm", "--force", r.relayName()) }},
		{"중계 강제 종료", func() { dockerCmd(t, "kill", r.relayName()) }},
		{"중계와 네트워크 삭제", func() {
			dockerCmd(t, "rm", "--force", r.relayName())
			dockerCmd(t, "network", "rm", r.networkName())
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.lose()
			if got := run(); got.Verdict != llm.NotReady {
				t.Errorf("got %+v", got)
			}
			recover(t)
		})
	}
	t.Run("실행 중 삭제", func(t *testing.T) {
		for len(f.arrived) > 0 {
			<-f.arrived
		}
		f.hold = make(chan struct{})
		done := make(chan llm.Result, 1)
		go func() { done <- run() }()
		<-f.arrived
		start := time.Now()
		dockerCmd(t, "rm", "--force", r.relayName())
		got := <-done
		if took := time.Since(start); got.Verdict != llm.NotReady || took > 20*time.Second {
			t.Errorf("%s 뒤 %+v", took.Round(time.Millisecond), got)
		}
		close(f.hold)
		recover(t)
	})
}

// resources 는 설치의 label 이 붙은 컨테이너와 네트워크.
func resources(t *testing.T, install string) []string {
	t.Helper()
	found := containers(t, install)
	found = append(found, strings.Fields(dockerCmd(t, "ps", "--all", "--quiet", "--filter", "label="+relayLabel+"="+install))...)
	return append(found, strings.Fields(dockerCmd(t, "network", "ls", "--quiet", "--filter", "label="+relayLabel+"="+install))...)
}

func TestDockerCleanup(t *testing.T) {
	first := dockerRunner(t, "http://127.0.0.1:1")
	extra := &Runner{Docker: first.Docker, EnvFile: first.EnvFile, Install: first.Install + ".extra"}
	t.Cleanup(func() { extra.Cleanup(context.Background()) })
	if err := extra.Prepare(context.Background()); err != nil {
		t.Fatal(err)
	}
	dockerCmd(t, "run", "--detach", "--network", first.networkName(), "--label", installLabel+"="+first.Install, Image, "sleep", "60")

	if err := first.Cleanup(context.Background()); err != nil {
		t.Fatal(err)
	}
	if mine, others := resources(t, first.Install), resources(t, extra.Install); len(mine) != 0 || len(others) != 2 {
		t.Errorf("mine = %v, extra = %v", mine, others)
	}
	// 남은 것이 없어도 성공.
	if err := first.Cleanup(context.Background()); err != nil {
		t.Error(err)
	}
}

// Docker 설정의 proxies 는 중계가 상위 프록시로 사용. 작업 컨테이너에는 전달하지 않음.
func TestDockerUpstreamProxy(t *testing.T) {
	f := newFakeAPI(t)
	_, apiPort, _ := net.SplitHostPort(strings.TrimPrefix(f.url, "http://"))
	echoPort := echoServer(t)

	var mu sync.Mutex
	var seen []string
	const user, password = "op", "p@ss:word"
	want := "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+password))
	// gateway.test 는 이 프록시만 아는 이름.
	forward := &httputil.ReverseProxy{Director: func(r *http.Request) { r.URL.Host = "127.0.0.1:" + r.URL.Port() }, FlushInterval: -1}
	proxy := &http.Server{Handler: http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		mu.Lock()
		seen = append(seen, req.Method+" "+req.Host)
		mu.Unlock()
		if req.Header.Get("Proxy-Authorization") != want {
			rw.WriteHeader(http.StatusProxyAuthRequired)
			return
		}
		if req.Method != http.MethodConnect {
			forward.ServeHTTP(rw, req)
			return
		}
		_, port, _ := net.SplitHostPort(req.Host)
		remote, err := net.Dial("tcp", "127.0.0.1:"+port)
		if err != nil {
			rw.WriteHeader(http.StatusBadGateway)
			return
		}
		client, _, err := rw.(http.Hijacker).Hijack()
		if err != nil {
			remote.Close()
			return
		}
		io.WriteString(client, "HTTP/1.1 200 OK\r\n\r\n")
		go func() { io.Copy(remote, client); remote.Close() }()
		io.Copy(client, remote)
		client.Close()
	})}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go proxy.Serve(l)
	t.Cleanup(func() { proxy.Close() })
	_, proxyPort, _ := net.SplitHostPort(l.Addr().String())

	if os.Getenv("SQUIDWARD_DOCKER_TEST") == "" {
		t.Skip("SQUIDWARD_DOCKER_TEST=1 필요")
	}
	// 설정 디렉터리를 바꾸면 context 도 사라져 접속 주소를 직접 지정.
	host := dockerCmd(t, "context", "inspect", "--format", "{{.Endpoints.docker.Host}}")
	dir := t.TempDir()
	config := `{"proxies":{"default":{"httpProxy":"http://op:p%40ss%3Aword@host.docker.internal:` + proxyPort + `"}}}`
	if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DOCKER_HOST", host)
	t.Setenv("DOCKER_CONFIG", dir)
	saw := func(t *testing.T, line string) {
		t.Helper()
		mu.Lock()
		defer mu.Unlock()
		if !strings.Contains(strings.Join(seen, "\n"), line) {
			t.Errorf("상위 프록시 요청 %q 에 %q 없음", seen, line)
		}
	}
	t.Run("http 목적지는 절대 URL 요청으로", func(t *testing.T) {
		r := dockerRunner(t, "http://gateway.test:"+apiPort)
		got := r.Run(context.Background(), api.JobRequest{Model: "haiku", Prompt: "p"}, nil)
		if got.Verdict != llm.Succeeded {
			t.Errorf("got %+v", got)
		}
		saw(t, "POST gateway.test:"+apiPort)
		var out strings.Builder
		if _, err := r.container(context.Background(), nil, &out, "env"); err != nil || strings.Contains(out.String(), "p%40ss") {
			t.Errorf("작업 컨테이너에 상위 프록시 정보: %v\n%s", err, out.String())
		}
	})
	t.Run("https 목적지는 CONNECT 로", func(t *testing.T) {
		r := dockerRunner(t, "https://gateway.test:"+echoPort)
		probe(t, r, []attempt{{"터널 통과", []any{"connect", "gateway.test:" + echoPort}, "200 ping"}})
		saw(t, "CONNECT gateway.test:"+echoPort)
	})
}
