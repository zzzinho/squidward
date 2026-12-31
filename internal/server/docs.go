package server

import (
	"embed"
	"net/http"
)

// docsFiles 는 /docs 의 API 문서 화면.
//
// docs/swagger-ui 는 npm 패키지 swagger-ui-dist 5.36.0 의 파일을 고치지 않고 복사한 것.
// 갱신은 `npm pack swagger-ui-dist@<버전>` 으로 받아 `openssl dgst -sha512 -binary <tgz> | base64` 를
// `npm view swagger-ui-dist@<버전> dist.integrity` 와 비교한 뒤 같은 이름의 파일을 덮어쓰고 이 버전 수정.
//
//go:embed docs
var docsFiles embed.FS

// docsAssets 는 화면과 함께 제공하는 파일. 없는 이름은 404.
var docsAssets = map[string]string{
	"init.js":                         "text/javascript; charset=utf-8",
	"docs.css":                        "text/css; charset=utf-8",
	"swagger-ui/swagger-ui.css":       "text/css; charset=utf-8",
	"swagger-ui/swagger-ui-bundle.js": "text/javascript; charset=utf-8",
	// 바이너리만 받은 사람에게도 라이선스 전달.
	"swagger-ui/swagger-ui-bundle.js.LICENSE.txt": "text/plain; charset=utf-8",
	"swagger-ui/LICENSE":                          "text/plain; charset=utf-8",
	"swagger-ui/NOTICE":                           "text/plain; charset=utf-8",
}

// docsCSP 는 이 서버 밖으로의 접속을 모두 차단. img 의 data: 는 Swagger UI 의 아이콘에 필요. style 의 'unsafe-inline' 은
// 확인한 조작에서는 위반이 없었으며, 열어 보지 않은 화면의 style 속성에 대비.
const docsCSP = "default-src 'none'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; " +
	"connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"

func handleDocs(mux *http.ServeMux) {
	page := serveDocs("index.html", "text/html; charset=utf-8")
	mux.Handle("GET /docs", page)
	mux.Handle("GET /docs/{$}", page)
	for name, contentType := range docsAssets {
		mux.Handle("GET /docs/"+name, serveDocs(name, contentType))
	}
}

func serveDocs(name, contentType string) http.HandlerFunc {
	body, err := docsFiles.ReadFile("docs/" + name)
	if err != nil {
		// 바이너리에 없는 이름은 빌드의 잘못.
		panic(err)
	}
	return func(w http.ResponseWriter, _ *http.Request) {
		h := w.Header()
		h.Set("Content-Type", contentType)
		h.Set("Content-Security-Policy", docsCSP)
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		w.Write(body)
	}
}
