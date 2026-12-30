// Copyright 2026 Dolthub, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package types

import (
	"bytes"
	"encoding/json"
	"strings"
)

// Only bypass jsonpath for a single simple identifier or quoted dotted name.
func topLevelMember(path string) (string, bool) {
	key, ok := strings.CutPrefix(path, "$.")
	if !ok || key == "" {
		return "", false
	}
	quoted := key[0] == '"'
	if quoted {
		if len(key) < 3 || key[len(key)-1] != '"' {
			return "", false
		}
		key = key[1 : len(key)-1]
	}
	for i, r := range key {
		if r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' ||
			i > 0 && (r >= '0' && r <= '9' || quoted && r == '.') {
			continue
		}
		return "", false
	}
	return key, true
}

// scanTopLevelMember returns a slice of the last matching value, nil for a
// missing member, or ok=false to use the normal decoder. Validate first so
// even errors after the selected value are reported by JsonUnmarshal.
func scanTopLevelMember(doc []byte, key string) (value []byte, ok bool) {
	doc = bytes.TrimLeft(doc, " \t\r\n")
	if len(doc) == 0 || doc[0] != '{' || !json.Valid(doc) {
		return nil, false
	}

	depth, start := 1, 0
	readingKey, match := true, false
	for i := 1; i < len(doc); i++ {
		switch doc[i] {
		case '"':
			begin := i + 1
			for i++; doc[i] != '"'; i++ {
				if doc[i] == '\\' {
					if readingKey && depth == 1 {
						// An escaped key could be another spelling of key.
						return nil, false
					}
					i++
				}
			}
			if depth == 1 && readingKey {
				match = string(doc[begin:i]) == key
				readingKey = false
			}
		case ':':
			if depth == 1 {
				start = i + 1
			}
		case '{', '[':
			depth++
		case '}', ']', ',':
			if depth == 1 {
				if match {
					value = doc[start:i:i]
				}
				readingKey, match = true, false
			}
			if doc[i] != ',' {
				depth--
			}
		case '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
			// json.Valid accepts numbers outside float64 range. Defer
			// exponents and long numbers to convertJsonNumbers, even
			// when they occur in a member we're skipping.
			begin := i
			for doc[i+1] >= '0' && doc[i+1] <= '9' {
				i++
			}
			if i-begin+1 > 308 || doc[i+1] == 'e' || doc[i+1] == 'E' {
				return nil, false
			}
		}
	}
	return value, true
}
