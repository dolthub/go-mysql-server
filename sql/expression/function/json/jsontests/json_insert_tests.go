// Copyright 2020-2024 Dolthub, Inc.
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

package jsontests

import (
	"fmt"
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression/function/json"
)

func JsonInsertTestCases(t *testing.T, prepare prepareJsonValue) []testCase {

	jsonInput := prepare(t, `{"a": 1, "b": [2, 3], "c": {"d": "foo"}}`)

	f1 := buildGetFieldExpressions(t, json.NewJSONInsert, 3)
	f2 := buildGetFieldExpressions(t, json.NewJSONInsert, 5)

	return []testCase{
		{
			name:     "insert into beginning of top-level object",
			f:        f1,
			row:      sql.Row{jsonInput, "$.A", 10.1},
			expected: `{"A": 10.1, "a": 1, "b": [2, 3], "c": {"d": "foo"}}`,
		},
		{
			name:     "insert at end of top-level object",
			f:        f1,
			row:      sql.Row{jsonInput, "$.z", 10.1},
			expected: `{"a": 1, "b": [2, 3], "c": {"d": "foo"}, "z": 10.1}`,
		},
		{
			name:     "insert in middle of top-level object",
			f:        f1,
			row:      sql.Row{jsonInput, "$.bb", 10.1},
			expected: `{"a": 1, "b": [2, 3], "bb": 10.1, "c": {"d": "foo"}}`,
		},
		{
			name:     "insert to non-existent path is a no-op",
			f:        f1,
			row:      sql.Row{jsonInput, "$.bb.cc", 10.1},
			expected: jsonInput,
		},
		{
			name:     "insert existing does nothing",
			f:        f1,
			row:      sql.Row{jsonInput, "$.a", 10.1},
			expected: jsonInput,
		},
		{
			name:     "insert existing nested does nothing",
			f:        f1,
			row:      sql.Row{jsonInput, "$.c.d", "test"},
			expected: jsonInput,
		},
		{
			name:     "insert multiple, one change",
			f:        f2,
			row:      sql.Row{jsonInput, "$.a", 10.1, "$.e", "new"},
			expected: `{"a": 1, "b": [2, 3], "c": {"d": "foo"},"e":"new"}`,
		},
		{
			name:     "insert nested does nothing",
			f:        f1,
			row:      sql.Row{jsonInput, "$.a.e", "test"},
			expected: jsonInput,
		},
		{
			name:     "insert nested in existing struct",
			f:        f1,
			row:      sql.Row{jsonInput, "$.c.e", "test"},
			expected: `{"a": 1, "b": [2, 3], "c": {"d": "foo","e":"test"}}`,
		},
		{
			name:     "insert struct with indexing out of range",
			f:        f1,
			row:      sql.Row{jsonInput, "$.c[5]", 4.1},
			expected: `{"a": 1, "b": [2, 3], "c": [{"d": "foo"}, 4.1]}`},
		{
			name:     "insert element in array does nothing",
			f:        f1,
			row:      sql.Row{jsonInput, "$.b[0]", 4.1},
			expected: jsonInput,
		},
		{
			name:     "insert element in array out of range",
			f:        f1,
			row:      sql.Row{jsonInput, "$.b[5]", 4.1},
			expected: `{"a": 1, "b": [2, 3, 4.1], "c": {"d": "foo"}}`,
		},
		{
			name:     "insert nested in array does nothing",
			f:        f1,
			row:      sql.Row{jsonInput, "$.b.c", 4},
			expected: jsonInput,
		},
		{
			name:     "struct as array does nothing",
			f:        f1,
			row:      sql.Row{jsonInput, "$.a[0]", 4.1},
			expected: jsonInput,
		},
		{
			name:     "struct does nothing",
			f:        f1,
			row:      sql.Row{jsonInput, "$[0]", 4.1},
			expected: jsonInput,
		},
		{
			name: "improper struct indexing",
			f:    f1,
			row:  sql.Row{jsonInput, "$.[0]", 4.1},
			err:  fmt.Errorf("Invalid JSON path expression. Expected field name after '.' at character 2 of $.[0]"),
		},
		{
			name: "invalid path",
			f:    f1,
			row:  sql.Row{jsonInput, "foo", "test"},
			err:  fmt.Errorf("Invalid JSON path expression. Path must start with '$'"),
		},
		{
			name: "path contains * wildcard",
			f:    f1,
			row:  sql.Row{jsonInput, "$.c.*", "test"},
			err:  fmt.Errorf("Invalid JSON path expression. Expected field name after '.' at character 4 of $.c.*"),
		},
		{
			name: "path contains ** wildcard",
			f:    f1,
			row:  sql.Row{jsonInput, "$.c.**", "test"},
			err:  fmt.Errorf("Invalid JSON path expression. Expected field name after '.' at character 4 of $.c.**"),
		},
		{
			name: "path contains ** wildcard",
			f:    f1,
			row:  sql.Row{1, "$.c.**", "test"},
			err:  sql.ErrInvalidJSONArgument.New(1, "json_insert"),
		},
		{
			name: "path contains ** wildcard",
			f:    f1,
			row:  sql.Row{`()`, "$.c.**", "test"},
			err:  sql.ErrInvalidJSONText.New(1, "json_insert", "()"),
		},
		{
			name:     "whole document no opt",
			f:        f1,
			row:      sql.Row{jsonInput, "$", 10.1},
			expected: jsonInput,
		},
		{
			name:     "sql-null document returns sql-null",
			f:        f1,
			row:      sql.Row{nil, "$", 42.7},
			expected: nil,
		},
		{
			name:     "json-null document returns json-null",
			f:        f1,
			row:      sql.Row{"null", "$", 42.7},
			expected: "null",
		},
		{
			name: "if any path is null, return null",
			f:    f1,
			row:  sql.Row{jsonInput, nil, 10},
		},

		// mysql> select JSON_INSERT(JSON_ARRAY(), "$[2]", 1 , "$[2]", 2 ,"$[2]", 3 ,"$[2]", 4);
		// +------------------------------------------------------------------------+
		// | JSON_INSERT(JSON_ARRAY(), "$[2]", 1 , "$[2]", 2 ,"$[2]", 3 ,"$[2]", 4) |
		// +------------------------------------------------------------------------+
		// | [1, 2, 3]                                                              |
		// +------------------------------------------------------------------------+
		{f: buildGetFieldExpressions(t, json.NewJSONInsert, 9),
			row: sql.Row{`[]`,
				"$[2]", 1.1, // [] -> [1.1]
				"$[2]", 2.2, // [1.1] -> [1.1,2.2]
				"$[2]", 3.3, // [1.1, 2.2] -> [1.1, 2.2, 3.3]
				"$[2]", 4.4}, // [1.1, 2.2, 3.3] -> [1.1, 2.2, 3.3]
			expected: `[1.1, 2.2, 3.3]`},

		// Escaped JSON path member names
		{
			name:     "insert unicode newline escape uppercase hex",
			f:        f1,
			row:      sql.Row{prepare(t, `{}`), `$."b\u000A"`, 1},
			expected: `{"b\n": 1}`,
		},
		{
			name:     "insert unicode newline escape lowercase hex",
			f:        f1,
			row:      sql.Row{prepare(t, `{}`), `$."b\u000a"`, 1},
			expected: `{"b\n": 1}`,
		},
		{
			name:     "insert short escape sequences",
			f:        f1,
			row:      sql.Row{prepare(t, `{}`), `$."a\b\f\n\r\t\/\\\""`, 1},
			expected: `{"a\b\f\n\r\t/\\\"": 1}`,
		},
		{
			name:     "insert escaped backslash followed by escaped quote",
			f:        f1,
			row:      sql.Row{prepare(t, `{}`), `$."a\\\"b"`, 1},
			expected: `{"a\\\"b": 1}`,
		},
		{
			name:     "insert trailing escaped backslash",
			f:        f1,
			row:      sql.Row{prepare(t, `{}`), `$."a\\"`, 1},
			expected: `{"a\\": 1}`,
		},
		{
			name:     "insert printable unicode escapes including quote and backslash",
			f:        f1,
			row:      sql.Row{prepare(t, `{}`), `$."\u0061\u0022\u005C\u00e9"`, 1},
			expected: `{"a\"\\é": 1}`,
		},
		{
			name:     "insert unicode surrogate pair",
			f:        f1,
			row:      sql.Row{prepare(t, `{}`), `$."\uD83D\uDE00"`, 1},
			expected: `{"😀": 1}`,
		},
		{
			name:     "insert non-short control char unicode escape",
			f:        f1,
			row:      sql.Row{prepare(t, `{}`), `$."a\u000Bb"`, 1},
			expected: `{"a\u000bb": 1}`,
		},
		{
			name:     "insert existing key via unicode newline escape is no-op",
			f:        f1,
			row:      sql.Row{prepare(t, `{"b\n": 1}`), `$."b\u000A"`, 2},
			expected: `{"b\n": 1}`,
		},
		{
			name:     "insert existing key via lowercase unicode newline escape is no-op",
			f:        f1,
			row:      sql.Row{prepare(t, `{"b\n": 1}`), `$."b\u000a"`, 2},
			expected: `{"b\n": 1}`,
		},
		{
			name:     "insert existing key via short newline escape is no-op",
			f:        f1,
			row:      sql.Row{prepare(t, `{"b\n": 1}`), `$."b\n"`, 2},
			expected: `{"b\n": 1}`,
		},
		{
			name:     "insert existing key via escaped slash is no-op",
			f:        f1,
			row:      sql.Row{prepare(t, `{"a/b": 1}`), `$."a\/b"`, 2},
			expected: `{"a/b": 1}`,
		},
		{
			name:     "insert existing key via printable unicode escape is no-op",
			f:        f1,
			row:      sql.Row{prepare(t, `{"a": 1}`), `$."\u0061"`, 2},
			expected: `{"a": 1}`,
		},
		{
			name:     "insert existing key via unicode quote escape is no-op",
			f:        f1,
			row:      sql.Row{prepare(t, `{"\"": 1}`), `$."\u0022"`, 2},
			expected: `{"\"": 1}`,
		},
		{
			name:     "insert existing key via unicode backslash escape is no-op",
			f:        f1,
			row:      sql.Row{prepare(t, `{"\\": 1}`), `$."\u005C"`, 2},
			expected: `{"\\": 1}`,
		},
		{
			name:     "insert existing key via uppercase control hex escape is no-op",
			f:        f1,
			row:      sql.Row{prepare(t, `{"a\u000bb": 1}`), `$."a\u000Bb"`, 2},
			expected: `{"a\u000bb": 1}`,
		},
		{
			name:     "insert existing key via surrogate pair escape is no-op",
			f:        f1,
			row:      sql.Row{prepare(t, `{"😀": 1}`), `$."\uD83D\uDE00"`, 2},
			expected: `{"😀": 1}`,
		},
		{
			name: "insert invalid escape sequence",
			f:    f1,
			row:  sql.Row{prepare(t, `{}`), `$."a\q"`, 1},
			err:  fmt.Errorf("Invalid JSON path expression"),
		},
		{
			name: "insert truncated unicode escape",
			f:    f1,
			row:  sql.Row{prepare(t, `{}`), `$."a\u12"`, 1},
			err:  fmt.Errorf("Invalid JSON path expression"),
		},
		{
			name: "insert invalid hex in unicode escape",
			f:    f1,
			row:  sql.Row{prepare(t, `{}`), `$."a\uZZZZ"`, 1},
			err:  fmt.Errorf("Invalid JSON path expression"),
		},
		{
			name: "insert lone surrogate unicode escape",
			f:    f1,
			row:  sql.Row{prepare(t, `{}`), `$."a\uD800"`, 1},
			err:  fmt.Errorf("Invalid JSON path expression"),
		},
		{
			name: "insert unescaped control char in quoted key",
			f:    f1,
			row:  sql.Row{prepare(t, `{}`), "$." + "\"a\nb\"", 1},
			err:  fmt.Errorf("Invalid JSON path expression"),
		},
	}
}
