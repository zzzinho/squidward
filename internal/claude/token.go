package claude

import (
	"errors"
	"io/fs"
	"os"
	"slices"
	"strings"
	"time"
)

// claude.env 는 `docker run --env-file` 형식. 한 줄에 NAME=VALUE, "#" 은 주석이고 값의 따옴표는 그대로 전달.
const (
	oauthName = "CLAUDE_CODE_OAUTH_TOKEN"
	// savedMark 는 토큰을 저장한 시각의 주석 줄. 만료 시각은 토큰에서 읽을 수 없음.
	savedMark     = "# squidward:saved="
	tokenLifetime = 365 * 24 * time.Hour
)

// keyNames 는 OAuth 토큰보다 먼저 쓰이는 자격 증명.
var keyNames = []string{"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN"}

// Token 은 claude.env 의 자격 증명 상태. 값은 담지 않음.
type Token struct {
	OAuth  bool
	APIKey bool
	// Expires 는 저장 시각에서 계산한 예상 만료 시각. 빈 값은 알 수 없음.
	Expires time.Time
}

func (t Token) Found() bool { return t.OAuth || t.APIKey }

// envLine 은 docker 가 읽는 방식의 이름과 값. 주석과 빈 줄은 ok 가 거짓.
func envLine(line string) (name, value string, ok bool) {
	line = strings.TrimLeft(line, " \t")
	if line == "" || strings.HasPrefix(line, "#") {
		return "", "", false
	}
	name, value, _ = strings.Cut(strings.TrimSuffix(line, "\r"), "=")
	return name, value, true
}

// ReadToken 은 파일이 없으면 빈 값.
func ReadToken(path string) (Token, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return Token{}, nil
	}
	if err != nil {
		return Token{}, err
	}
	var t Token
	var saved, expires time.Time
	for line := range strings.SplitSeq(string(b), "\n") {
		if at, ok := strings.CutPrefix(line, savedMark); ok {
			saved, _ = time.Parse(time.RFC3339, strings.TrimSpace(at))
			continue
		}
		name, value, ok := envLine(line)
		switch {
		case !ok || value == "":
		case name == oauthName:
			t.OAuth, expires = true, time.Time{}
			if !saved.IsZero() {
				expires = saved.Add(tokenLifetime)
			}
		case slices.Contains(keyNames, name):
			t.APIKey = true
		}
		saved = time.Time{}
	}
	if !t.APIKey {
		t.Expires = expires
	}
	return t, nil
}

// SetToken 은 OAuth 토큰 줄과 그 저장 시각만 바꾸고 나머지 줄은 그대로 둔 새 내용.
func SetToken(old []byte, token string, now time.Time) []byte {
	var b strings.Builder
	for line := range strings.Lines(string(old)) {
		text := strings.TrimSuffix(line, "\n")
		if name, _, ok := envLine(text); (ok && name == oauthName) || strings.HasPrefix(text, savedMark) {
			continue
		}
		b.WriteString(text + "\n")
	}
	b.WriteString(savedMark + now.UTC().Format(time.RFC3339) + "\n" + oauthName + "=" + token + "\n")
	return []byte(b.String())
}

// redact 는 claude.env 의 값을 지운 글. docker 가 해석 오류에 줄 내용을 그대로 담는 경우가 있음.
func redact(path, text string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return text
	}
	for line := range strings.SplitSeq(string(b), "\n") {
		name, value, ok := envLine(line)
		if !ok {
			continue
		}
		// "=" 없는 줄은 값이 잘못 적힌 것일 수 있어 줄 전체를 지움.
		if value == "" {
			value = name
		}
		if len(value) >= 8 {
			text = strings.ReplaceAll(text, value, "[가림]")
		}
	}
	return text
}
