package server

import (
	"encoding/json"
	"maps"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/zzzinho/squidward/internal/api"
)

type spec struct {
	Paths      map[string]map[string]json.RawMessage `json:"paths"`
	Components struct {
		Schemas map[string]struct {
			Properties map[string]struct {
				Enum []string `json:"enum"`
			} `json:"properties"`
		} `json:"schemas"`
	} `json:"components"`
}

func loadSpec(t *testing.T) spec {
	t.Helper()
	var s spec
	if err := json.Unmarshal(openapiSpec, &s); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestOpenAPIIsPublic(t *testing.T) {
	f := newServer(t)
	w := httptest.NewRecorder()
	f.h.ServeHTTP(w, httptest.NewRequest("GET", "/openapi.json", nil))
	if w.Code != 200 || w.Header().Get("Content-Type") != "application/json; charset=utf-8" || !json.Valid(w.Body.Bytes()) {
		t.Errorf("got %d %q, valid JSON %v", w.Code, w.Header().Get("Content-Type"), json.Valid(w.Body.Bytes()))
	}
}

func TestOpenAPIOperations(t *testing.T) {
	tests := []struct {
		name   string
		method string
		path   string
	}{
		{"작업 등록은 인증이 필요한 실제 경로", "post", "/v1/jobs"},
		{"작업 조회는 인증이 필요한 실제 경로", "get", "/v1/jobs/{id}"},
		{"작업 스트림은 인증이 필요한 실제 경로", "get", "/v1/jobs/{id}/stream"},
	}
	var documented, expected []string
	for path, item := range loadSpec(t).Paths {
		for method := range item {
			if method != "parameters" {
				documented = append(documented, method+" "+path)
			}
		}
	}
	f := newServer(t)
	for _, tt := range tests {
		expected = append(expected, tt.method+" "+tt.path)
		t.Run(tt.name, func(t *testing.T) {
			path := strings.ReplaceAll(tt.path, "{id}", "none")
			if code, body := f.do(strings.ToUpper(tt.method), path, "", "", ""); code != 401 {
				t.Errorf("got %d %s, want 401", code, body)
			}
		})
	}
	slices.Sort(documented)
	slices.Sort(expected)
	if !slices.Equal(documented, expected) {
		t.Errorf("documented = %q, want %q", documented, expected)
	}
}

func TestOpenAPIFields(t *testing.T) {
	tests := []struct {
		name   string
		schema string
		typ    any
	}{
		{"요청의 필드는 JobRequest 와 같음", "JobRequest", api.JobRequest{}},
		{"등록 응답의 필드는 Created 와 같음", "Created", api.Created{}},
		{"조회 응답의 필드는 Job 과 같음", "Job", api.Job{}},
		{"delta 이벤트의 필드는 Delta 와 같음", "Delta", api.Delta{}},
	}
	s := loadSpec(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var want []string
			for _, field := range reflect.VisibleFields(reflect.TypeOf(tt.typ)) {
				name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
				want = append(want, name)
			}
			slices.Sort(want)
			if got := slices.Sorted(maps.Keys(s.Components.Schemas[tt.schema].Properties)); !slices.Equal(got, want) {
				t.Errorf("properties = %q, want %q", got, want)
			}
		})
	}
}

func TestOpenAPIEnums(t *testing.T) {
	tests := []struct {
		name     string
		property string
		want     []string
	}{
		{"status 의 값은 작업 상태 상수", "status",
			[]string{string(api.Queued), string(api.Running), string(api.Succeeded), string(api.Failed)}},
		{"source 의 값은 처리한 곳 상수", "source", []string{string(api.SourceAPI), string(api.SourceLocal)}},
	}
	job := loadSpec(t).Components.Schemas["Job"]
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := job.Properties[tt.property].Enum; !slices.Equal(got, tt.want) {
				t.Errorf("enum = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestOpenAPIReferencesResolve(t *testing.T) {
	var doc any
	if err := json.Unmarshal(openapiSpec, &doc); err != nil {
		t.Fatal(err)
	}
	var walk func(node any)
	walk = func(node any) {
		switch node := node.(type) {
		case []any:
			for _, v := range node {
				walk(v)
			}
		case map[string]any:
			for k, v := range node {
				if ref, ok := v.(string); k == "$ref" && ok {
					target := doc
					for _, part := range strings.Split(strings.TrimPrefix(ref, "#/"), "/") {
						object, _ := target.(map[string]any)
						target = object[part]
					}
					if target == nil {
						t.Errorf("unresolved $ref %q", ref)
					}
					continue
				}
				walk(v)
			}
		}
	}
	walk(doc)
}
