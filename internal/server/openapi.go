package server

import (
	_ "embed"
	"net/http"
)

// openapiSpec 은 손으로 쓴 호출자 API 의 명세. 코드와의 일치는 openapi_test.go 가 확인.
//
//go:embed openapi.json
var openapiSpec []byte

func serveOpenAPI(w http.ResponseWriter, _ *http.Request) {
	// charset 이 없으면 Safari 가 한글을 다른 인코딩으로 읽음.
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Write(openapiSpec)
}
