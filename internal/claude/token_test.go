package claude

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestReadToken(t *testing.T) {
	saved := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	mark := savedMark + saved.Format(time.RFC3339) + "\n"
	expires := saved.Add(365 * 24 * time.Hour)
	tests := []struct {
		name string
		file string
		want Token
	}{
		{"빈 파일은 자격 증명 없음", "", Token{}},
		{"저장한 토큰은 365일 뒤가 예상 만료", mark + "CLAUDE_CODE_OAUTH_TOKEN=t\n", Token{OAuth: true, Expires: expires}},
		{"직접 적은 토큰은 만료일 알 수 없음", "CLAUDE_CODE_OAUTH_TOKEN=t\n", Token{OAuth: true}},
		{"저장 주석과 떨어진 토큰에는 그 시각을 쓰지 않음", mark + "OTHER=1\nCLAUDE_CODE_OAUTH_TOKEN=t\n", Token{OAuth: true}},
		{"API 키만 있으면 만료일 없음", "ANTHROPIC_API_KEY=k\n", Token{APIKey: true}},
		{"API 키가 먼저 쓰이므로 만료일 없음", mark + "CLAUDE_CODE_OAUTH_TOKEN=t\nANTHROPIC_API_KEY=k\n", Token{OAuth: true, APIKey: true}},
		{"주석 처리한 줄과 빈 값은 없는 것", "# ANTHROPIC_API_KEY=k\nCLAUDE_CODE_OAUTH_TOKEN=\nANTHROPIC_API_KEY\n", Token{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "claude.env")
			if err := os.WriteFile(path, []byte(tt.file), 0o600); err != nil {
				t.Fatal(err)
			}
			got, err := ReadToken(path)
			if err != nil || got.OAuth != tt.want.OAuth || got.APIKey != tt.want.APIKey || !got.Expires.Equal(tt.want.Expires) {
				t.Errorf("ReadToken = %+v, %v, want %+v", got, err, tt.want)
			}
		})
	}
	t.Run("파일이 없으면 자격 증명 없음", func(t *testing.T) {
		if got, err := ReadToken(filepath.Join(t.TempDir(), "none")); err != nil || got.Found() {
			t.Errorf("ReadToken = %+v, %v", got, err)
		}
	})
}

func TestSetToken(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	lines := "# squidward:saved=2026-01-02T03:04:05Z\nCLAUDE_CODE_OAUTH_TOKEN=new\n"
	tests := []struct {
		name string
		old  string
		want string
	}{
		{"빈 파일에 토큰과 저장 시각", "", lines},
		{"운영자가 적은 줄과 주석은 유지", "# 메모\nANTHROPIC_API_KEY=k\nHTTPS_PROXY=http://p", "# 메모\nANTHROPIC_API_KEY=k\nHTTPS_PROXY=http://p\n" + lines},
		{"옛 토큰과 저장 시각은 교체", "# squidward:saved=2020-01-01T00:00:00Z\n  CLAUDE_CODE_OAUTH_TOKEN=old\nA=1\n", "A=1\n" + lines},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := string(SetToken([]byte(tt.old), "new", now)); got != tt.want {
				t.Errorf("SetToken = %q, want %q", got, tt.want)
			}
		})
	}
}
