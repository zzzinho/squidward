// fakeapi 는 scripts/api.sh 가 쓰는 가짜 Claude API. --exhausted 의 파일이 있는 동안 크레딧 소진으로 응답.
package main

import (
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"time"

	fake "github.com/zzzinho/squidward/internal/anthropic/anthropictest"
)

func main() {
	exhausted := flag.String("exhausted", "", "이 파일이 있으면 크레딧 소진")
	flag.Parse()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("listening %s\n", l.Addr())
	http.Serve(l, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		if _, err := os.Stat(*exhausted); err == nil {
			fmt.Println("refused")
			fake.Fail(w, fake.Failure{Status: 400, Type: "invalid_request_error",
				Message: "Your credit balance is too low to access the Anthropic API."})
			return
		}
		fake.Start(w)
		// 첫 조각의 지연 측정용 시각.
		fmt.Printf("chunk %d\n", time.Now().UnixNano())
		fake.Delta(w, "api ")
		time.Sleep(200 * time.Millisecond)
		fake.Delta(w, "answer")
		fake.Stop(w, "end_turn")
	}))
}
