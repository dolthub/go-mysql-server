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
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPathCannotMatch(t *testing.T) {
	array := JsonArray{1.0, 2.0, 3.0}
	objectWithArray := JsonObject{"a": JsonArray{1.0, 2.0}}
	objectWithScalar := JsonObject{"a": 5.0}
	objectWithObject := JsonObject{"a": JsonObject{"b": 9.0}}
	objectWithNull := JsonObject{"a": nil}

	tests := []struct {
		name     string
		document interface{}
		path     string
		want     bool
	}{
		// A member access lands on a non-object, so the result is certainly empty.
		{"member on array", array, "$.a", true},
		{"member wildcard on array", array, "$.*", true},
		{"nested member on array", objectWithArray, "$.a.b", true},
		{"nested wildcard on array", objectWithArray, "$.a.*", true},
		{"member on scalar", objectWithScalar, "$.a.b", true},
		{"member after index on array", objectWithArray, "$.a[0].b", true},

		// An index other than 0 lands on a non-array, which MySQL auto-wraps as a
		// single-element array, so the result is certainly empty.
		{"index 1 on scalar", objectWithScalar, "$.a[1]", true},
		{"index 1 on null", objectWithNull, "$.a[1]", true},
		{"index after index 0 on null", objectWithNull, "$.a[0][2]", true},

		// The path locates a value, so we must defer to the jsonpath library.
		{"value is array", objectWithArray, "$.a", false},
		{"member on object", objectWithObject, "$.a.b", false},
		{"index into array", array, "$[0]", false},
		{"index auto-wraps non-array", objectWithScalar, "$.a[0]", false},
		{"index 0 auto-wraps null", objectWithNull, "$.a[0]", false},

		// Malformed or unmodelled paths must fall back without panicking.
		{"empty path", array, "", false},
		{"root only", array, "$", false},
		{"trailing dot", array, "$.", false},
		{"trailing dot after member", objectWithArray, "$.a.", false},
		{"unterminated bracket", array, "$[5", false},
		{"empty bracket", array, "$[]", false},
		{"open bracket only", array, "$[", false},
		{"unterminated quote", objectWithObject, `$."a`, false},
		{"array cell wildcard", array, "$[*].a", false},
		{"ellipsis", objectWithObject, "$**.a", false},
		{"index overflows int32", array, "$[99999999999999999999]", false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, pathCannotMatch(test.document, test.path))
		})
	}
}

func TestJsonZero(t *testing.T) {
	v, ok := JSON.Zero().(JSONDocument)
	require.True(t, ok)
	require.Equal(t, JSONDocument{Val: nil}, v)
}

func TestUnescapeJSONMemberName(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
		ok    bool
	}{
		{name: "no escapes", input: "plain", want: "plain", ok: true},
		{name: "quote", input: `a\"b`, want: `a"b`, ok: true},
		{name: "backslash", input: `a\\b`, want: `a\b`, ok: true},
		{name: "solidus", input: `a\/b`, want: `a/b`, ok: true},
		{name: "control escapes", input: `\b\f\n\r\t`, want: "\b\f\n\r\t", ok: true},
		{name: "unicode escape", input: `b\u000A`, want: "b\n", ok: true},
		{name: "unicode escape uppercase hex", input: `\u00E9`, want: "é", ok: true},
		{name: "surrogate pair", input: `\ud83d\ude00`, want: "😀", ok: true},
		{name: "lone high surrogate", input: `\ud83d`, ok: false},
		{name: "lone low surrogate", input: `\ude00`, ok: false},
		{name: "short unicode escape", input: `\u00`, ok: false},
		{name: "non-hex unicode escape", input: `\u00G1`, ok: false},
		{name: "unknown escape", input: `\x`, ok: false},
		{name: "trailing backslash", input: `a\`, ok: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, ok := unescapeJSONMemberName(test.input)
			require.Equal(t, test.ok, ok)
			if test.ok {
				require.Equal(t, test.want, got)
			}
		})
	}
}

func TestEscapedJSONPaths(t *testing.T) {
	ctx := context.Background()
	newDoc := func() JSONDocument {
		return JSONDocument{Val: JsonObject{
			"b\n":  "old",
			`a\b`:  1.0,
			`a"b`:  2.0,
			"A":    3.0,
			"😀":    4.0,
			"nest": JsonObject{"c\t": 5.0},
		}}
	}

	t.Run("lookup decodes member names", func(t *testing.T) {
		tests := []struct {
			path string
			want interface{}
		}{
			{`$."b\u000A"`, "old"},
			{`$."b\n"`, "old"},
			{`$."a\\b"`, 1.0},
			{`$."a\"b"`, 2.0},
			{`$."\u0041"`, 3.0},
			{`$."\ud83d\ude00"`, 4.0},
			{`$."nest"."c\t"`, 5.0},
			{`$."missing\n"`, nil},
		}
		for _, test := range tests {
			t.Run(test.path, func(t *testing.T) {
				res, err := LookupJSONValue(ctx, newDoc(), test.path)
				require.NoError(t, err)
				if test.want == nil {
					require.Nil(t, res)
					return
				}
				require.NotNil(t, res)
				val, err := res.ToInterface(ctx)
				require.NoError(t, err)
				require.Equal(t, test.want, val)
			})
		}
	})

	t.Run("lookup with wildcard and escaped member", func(t *testing.T) {
		doc := JSONDocument{Val: JsonObject{"x": JsonObject{"y\n": 7.0}}}
		res, err := LookupJSONValue(ctx, doc, `$.*."y\u000A"`)
		require.NoError(t, err)
		require.NotNil(t, res)
		val, err := res.ToInterface(ctx)
		require.NoError(t, err)
		// A wildcard may select several values, so MySQL returns them in an array.
		require.Equal(t, []interface{}{7.0}, val)
	})

	t.Run("lookup rejects an invalid escape", func(t *testing.T) {
		_, err := LookupJSONValue(ctx, newDoc(), `$."b\x"`)
		require.Error(t, err)
	})

	t.Run("insert decodes member names", func(t *testing.T) {
		res, changed, err := newDoc().Insert(ctx, `$."a\u0042"`, MustJSON(`7`))
		require.NoError(t, err)
		require.True(t, changed)
		require.Equal(t, 7.0, res.(JSONDocument).Val.(JsonObject)["aB"])
		require.NotContains(t, res.(JSONDocument).Val.(JsonObject), "a\\u0042")
	})

	t.Run("insert of an existing decoded name is a no-op", func(t *testing.T) {
		_, changed, err := newDoc().Insert(ctx, `$."b\u000A"`, MustJSON(`7`))
		require.NoError(t, err)
		require.False(t, changed)
	})

	t.Run("set matches escaped backslash and quote names", func(t *testing.T) {
		res, changed, err := newDoc().Set(ctx, `$."a\\b"`, MustJSON(`9`))
		require.NoError(t, err)
		require.True(t, changed)
		obj := res.(JSONDocument).Val.(JsonObject)
		require.Equal(t, 9.0, obj[`a\b`])
		require.Len(t, obj, 6)

		res, changed, err = newDoc().Set(ctx, `$."a\"b"`, MustJSON(`9`))
		require.NoError(t, err)
		require.True(t, changed)
		require.Equal(t, 9.0, res.(JSONDocument).Val.(JsonObject)[`a"b`])
	})

	t.Run("remove decodes member names", func(t *testing.T) {
		res, changed, err := newDoc().Remove(ctx, `$."b\n"`)
		require.NoError(t, err)
		require.True(t, changed)
		require.NotContains(t, res.(JSONDocument).Val.(JsonObject), "b\n")
	})
}
