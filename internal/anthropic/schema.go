package anthropic

import (
	"bytes"
	"encoding/json"
	"slices"
)

type member struct {
	key   string
	value json.RawMessage
}

// closeObjects 는 additionalProperties 를 적지 않은 객체 schema 에 false 를 추가.
// API 는 이 값이 없는 객체를 거절하고 `claude -p` 는 받으므로, 같은 요청을 양쪽에서 처리하기 위한 보정.
// 그 밖의 내용과 키 순서는 그대로. 해석할 수 없는 값은 그대로 보내 API 가 판정.
func closeObjects(schema json.RawMessage) json.RawMessage {
	members, ok := members(schema)
	if !ok {
		return schema
	}
	object, closed := false, false
	for i, m := range members {
		switch m.key {
		case "type":
			var one string
			var many []string
			object = object || json.Unmarshal(m.value, &one) == nil && one == "object" ||
				json.Unmarshal(m.value, &many) == nil && slices.Contains(many, "object")
		case "additionalProperties":
			closed = true
		case "properties":
			object = true
			members[i].value = closeValues(m.value)
		case "$defs", "definitions":
			members[i].value = closeValues(m.value)
		case "items":
			members[i].value = closeList(closeObjects(m.value))
		case "anyOf", "allOf", "oneOf":
			members[i].value = closeList(m.value)
		}
	}
	if object && !closed {
		members = append(members, member{"additionalProperties", json.RawMessage("false")})
	}
	return join(members)
}

// closeValues 는 이름과 schema 의 표.
func closeValues(table json.RawMessage) json.RawMessage {
	members, ok := members(table)
	if !ok {
		return table
	}
	for i := range members {
		members[i].value = closeObjects(members[i].value)
	}
	return join(members)
}

func closeList(list json.RawMessage) json.RawMessage {
	var items []json.RawMessage
	if json.Unmarshal(list, &items) != nil {
		return list
	}
	for i := range items {
		items[i] = closeObjects(items[i])
	}
	out, err := json.Marshal(items)
	if err != nil {
		return list
	}
	return out
}

// members 는 JSON 객체의 항목을 적힌 순서로 반환. 객체가 아니면 false.
func members(object json.RawMessage) ([]member, bool) {
	dec := json.NewDecoder(bytes.NewReader(object))
	if t, err := dec.Token(); err != nil || t != json.Delim('{') {
		return nil, false
	}
	var out []member
	for dec.More() {
		t, err := dec.Token()
		key, ok := t.(string)
		if err != nil || !ok {
			return nil, false
		}
		var value json.RawMessage
		if dec.Decode(&value) != nil {
			return nil, false
		}
		out = append(out, member{key, value})
	}
	return out, true
}

func join(members []member) json.RawMessage {
	var b bytes.Buffer
	b.WriteByte('{')
	for i, m := range members {
		if i > 0 {
			b.WriteByte(',')
		}
		// 문자열의 Marshal 은 실패하지 않음.
		key, _ := json.Marshal(m.key)
		b.Write(key)
		b.WriteByte(':')
		b.Write(m.value)
	}
	b.WriteByte('}')
	return b.Bytes()
}
