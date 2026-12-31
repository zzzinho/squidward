package server

import (
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func TestDocs(t *testing.T) {
	const (
		html  = "text/html; charset=utf-8"
		js    = "text/javascript; charset=utf-8"
		css   = "text/css; charset=utf-8"
		plain = "text/plain; charset=utf-8"
	)
	tests := []struct {
		name        string
		path        string
		want        int
		contentType string
	}{
		{"화면은 API 키 없이 열림", "/docs", 200, html},
		{"끝에 빗금을 붙여도 같은 화면", "/docs/", 200, html},
		{"초기화 코드", "/docs/init.js", 200, js},
		{"화면의 스타일", "/docs/docs.css", 200, css},
		{"Swagger UI 의 코드", "/docs/swagger-ui/swagger-ui-bundle.js", 200, js},
		{"Swagger UI 의 스타일", "/docs/swagger-ui/swagger-ui.css", 200, css},
		{"Swagger UI 의 라이선스", "/docs/swagger-ui/LICENSE", 200, plain},
		{"없는 파일은 404", "/docs/none.js", 404, plain},
	}
	f := newServer(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			f.h.ServeHTTP(w, httptest.NewRequest("GET", tt.path, nil))
			if got := w.Header().Get("Content-Type"); w.Code != tt.want || got != tt.contentType {
				t.Errorf("got %d %q, want %d %q", w.Code, got, tt.want, tt.contentType)
			}
		})
	}
}

// 화면이 가리키는 파일은 모두 있어야 하고, 브라우저에 외부 접속을 허용하지 않아야 함.
func TestDocsPage(t *testing.T) {
	f := newServer(t)
	page := httptest.NewRecorder()
	f.h.ServeHTTP(page, httptest.NewRequest("GET", "/docs", nil))

	t.Run("HTML 이 가리키는 파일은 모두 제공", func(t *testing.T) {
		refs := regexp.MustCompile(`(?:src|href)="(/[^"]*)"`).FindAllStringSubmatch(page.Body.String(), -1)
		if len(refs) == 0 {
			t.Fatal("no references")
		}
		for _, ref := range refs {
			w := httptest.NewRecorder()
			f.h.ServeHTTP(w, httptest.NewRequest("GET", ref[1], nil))
			if w.Code != 200 {
				t.Errorf("%s: got %d", ref[1], w.Code)
			}
		}
	})

	t.Run("CSP 는 외부 출처를 허용하지 않음", func(t *testing.T) {
		csp := page.Header().Get("Content-Security-Policy")
		if !strings.HasPrefix(csp, "default-src 'none';") {
			t.Errorf("csp = %q", csp)
		}
		allowed := []string{"'none'", "'self'", "'unsafe-inline'", "data:"}
		for _, directive := range strings.Split(csp, ";") {
			for _, source := range strings.Fields(directive)[1:] {
				if !slices.Contains(allowed, source) {
					t.Errorf("source %q in %q", source, directive)
				}
			}
		}
	})
}
