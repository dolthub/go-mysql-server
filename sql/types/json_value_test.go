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
	"reflect"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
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

// TestLookupJsonMemberWildcardFollowedByLegs covers paths in which the member
// wildcard .* is followed by more legs. MySQL applies the rest of the path to
// every member, in its member order, and returns the matches as an array.
// See https://github.com/dolthub/dolt/issues/12804.
func TestLookupJsonMemberWildcardFollowedByLegs(t *testing.T) {
	ctx := sql.NewEmptyContext()
	arrays := JsonObject{"a": JsonArray{1.0, 2.0}, "b": JsonArray{3.0}}
	objects := JsonObject{"bb": JsonObject{"x": 2.0}, "a": JsonObject{"x": 1.0}, "c": JsonObject{"y": 3.0}}
	nested := JsonObject{"o": arrays}

	tests := []struct {
		name     string
		document interface{}
		path     string
		want     string
	}{
		{"array-cell wildcard", arrays, "$.*[*]", `[1, 2, 3]`},
		{"index", arrays, "$.*[0]", `[1, 3]`},
		{"index past some members", arrays, "$.*[1]", `[2]`},
		{"member, skipping members without it, in member order", objects, "$.*.x", `[1, 2]`},
		{"after a member", nested, "$.o.*[*]", `[1, 2, 3]`},
		{"no member matches", arrays, "$.*[5]", ``},
		{"on an array", JsonArray{1.0}, "$.*[0]", ``},
		{"two member wildcards", JsonObject{"a": JsonObject{"x": 1.0, "y": 2.0}, "b": JsonObject{"z": 3.0}}, "$.*.*", `[1, 2, 3]`},
		{"member then array-cell wildcard", JsonObject{"a": JsonObject{"x": JsonArray{1.0, 2.0}}, "b": JsonObject{"x": JsonArray{3.0}}}, "$.*.x[*]", `[1, 2, 3]`},
		{"member keeps array matches whole", JsonObject{"a": JsonObject{"x": JsonArray{1.0, 2.0}}, "b": JsonObject{"x": 3.0}}, "$.*.x", `[[1, 2], 3]`},
		{"member skips arrays", JsonObject{"a": JsonArray{JsonObject{"x": 1.0}}, "b": JsonObject{"x": 3.0}}, "$.*.x", `[3]`},
		{"index 0 selects scalars", JsonObject{"a": 1.0, "b": JsonArray{2.0}}, "$.*[0]", `[1, 2]`},
		{"index 0 selects objects", JsonObject{"a": JsonObject{"k": 1.0}, "b": JsonArray{2.0}}, "$.*[0]", `[{"k": 1}, 2]`},
		{"member then index 0", JsonObject{"a": JsonObject{"x": 1.0}, "b": JsonObject{"x": 2.0}}, "$.*.x[0]", `[1, 2]`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result, err := lookupJson(test.document, test.path)
			require.NoError(t, err)
			if test.want == "" {
				require.Nil(t, result)
				return
			}
			require.NotNil(t, result)
			got, err := JsonToMySqlString(ctx, result.(JSONDocument))
			require.NoError(t, err)
			require.Equal(t, test.want, got)
		})
	}
}

func TestJsonZero(t *testing.T) {
	v, ok := JSON.Zero().(JSONDocument)
	require.True(t, ok)
	require.Equal(t, JSONDocument{Val: nil}, v)
}

// TestJSONDocumentUpdatesDoNotWriteValues checks that the MutableJSON methods of JSONDocument leave both the document
// and the value unchanged, including the spare capacity of their arrays.
func TestJSONDocumentUpdatesDoNotWriteValues(t *testing.T) {
	ctx := context.Background()
	newArray := func() JsonArray { return JsonArray{0.0, 1.0, 2.0, 3.0, 4.0, 5.0} }

	tests := []struct {
		name     string
		update   func(arr JsonArray, obj JsonObject) (MutableJSON, error)
		expected string
	}{
		{
			name: "set in a nested object",
			update: func(_ JsonArray, obj JsonObject) (MutableJSON, error) {
				doc, _, err := JSONDocument{Val: obj}.Set(ctx, "$.a.b", JSONDocument{Val: 2.0})
				return doc, err
			},
			expected: `{"a": {"b": 2}, "c": [1, 2]}`,
		},
		{
			name: "set into a value set by an earlier call",
			update: func(arr JsonArray, _ JsonObject) (MutableJSON, error) {
				doc, _, err := JSONDocument{Val: JsonArray{}}.Set(ctx, "$", JSONDocument{Val: arr[:2]})
				if err != nil {
					return nil, err
				}
				doc, _, err = doc.Set(ctx, "$[0]", JSONDocument{Val: 42.0})
				if err != nil {
					return nil, err
				}
				doc, _, err = doc.Set(ctx, "$[2]", JSONDocument{Val: 43.0})
				return doc, err
			},
			expected: `[42, 1, 43]`,
		},
		{
			name: "replace in a nested array",
			update: func(_ JsonArray, obj JsonObject) (MutableJSON, error) {
				doc, _, err := JSONDocument{Val: obj}.Replace(ctx, "$.c[1]", JSONDocument{Val: 7.0})
				return doc, err
			},
			expected: `{"a": {"b": 1}, "c": [1, 7]}`,
		},
		{
			name: "insert past the end of a slice with spare capacity",
			update: func(arr JsonArray, _ JsonObject) (MutableJSON, error) {
				doc, _, err := JSONDocument{Val: arr[:2]}.Insert(ctx, "$[5]", JSONDocument{Val: "x"})
				return doc, err
			},
			expected: `[0, 1, "x"]`,
		},
		{
			name: "insert into a nested object",
			update: func(_ JsonArray, obj JsonObject) (MutableJSON, error) {
				doc, _, err := JSONDocument{Val: obj}.Insert(ctx, "$.a.d", JSONDocument{Val: 3.0})
				return doc, err
			},
			expected: `{"a": {"b": 1, "d": 3}, "c": [1, 2]}`,
		},
		{
			name: "remove from an array",
			update: func(arr JsonArray, _ JsonObject) (MutableJSON, error) {
				doc, _, err := JSONDocument{Val: arr[:3]}.Remove(ctx, "$[0]")
				return doc, err
			},
			expected: `[1, 2]`,
		},
		{
			name: "remove from a nested object",
			update: func(_ JsonArray, obj JsonObject) (MutableJSON, error) {
				doc, _, err := JSONDocument{Val: obj}.Remove(ctx, "$.a.b")
				return doc, err
			},
			expected: `{"a": {}, "c": [1, 2]}`,
		},
		{
			name: "append to a slice with spare capacity",
			update: func(arr JsonArray, _ JsonObject) (MutableJSON, error) {
				doc, _, err := JSONDocument{Val: arr[:2]}.ArrayAppend(ctx, "$", JSONDocument{Val: "x"})
				return doc, err
			},
			expected: `[0, 1, "x"]`,
		},
		{
			name: "append to a nested array",
			update: func(_ JsonArray, obj JsonObject) (MutableJSON, error) {
				doc, _, err := JSONDocument{Val: obj}.ArrayAppend(ctx, "$.c", JSONDocument{Val: 3.0})
				return doc, err
			},
			expected: `{"a": {"b": 1}, "c": [1, 2, 3]}`,
		},
		{
			name: "insert into a slice with spare capacity",
			update: func(arr JsonArray, _ JsonObject) (MutableJSON, error) {
				doc, _, err := JSONDocument{Val: arr[:2]}.ArrayInsert(ctx, "$[1]", JSONDocument{Val: "x"})
				return doc, err
			},
			expected: `[0, "x", 1]`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			arr := newArray()
			obj := JsonObject{"a": JsonObject{"b": 1.0}, "c": JsonArray{1.0, 2.0}}
			result, err := test.update(arr, obj)
			require.NoError(t, err)
			cmp, err := CompareJSON(ctx, MustJSON(test.expected).Val, result)
			require.NoError(t, err)
			require.Equal(t, 0, cmp, "expected %s, got %v", test.expected, result)
			require.Equal(t, newArray(), arr)
			require.Equal(t, JsonObject{"a": JsonObject{"b": 1.0}, "c": JsonArray{1.0, 2.0}}, obj)
		})
	}
}

// TestJSONUpdaterCopiesOnce checks that a JSONUpdater copies a borrowed array or object the first time it writes into
// it, and writes into its copy after that.
func TestJSONUpdaterCopiesOnce(t *testing.T) {
	ctx := context.Background()

	t.Run("array", func(t *testing.T) {
		big := make(JsonArray, 1000)
		var u JSONUpdater
		doc, _, err := u.Set(ctx, JSONDocument{Val: JsonArray{}}, "$", JSONDocument{Val: big})
		require.NoError(t, err)
		require.Equal(t, unsafe.SliceData(big), unsafe.SliceData(doc.(JSONDocument).Val.(JsonArray)), "a value is stored by reference")
		doc, _, err = u.Set(ctx, doc, "$[0]", JSONDocument{Val: 0.0})
		require.NoError(t, err)
		copied := unsafe.SliceData(doc.(JSONDocument).Val.(JsonArray))
		require.NotEqual(t, unsafe.SliceData(big), copied)
		for i := 1; i < 100; i++ {
			doc, _, err = u.Set(ctx, doc, "$[0]", JSONDocument{Val: float64(i)})
			require.NoError(t, err)
			doc, _, err = u.Remove(ctx, doc, "$[last]")
			require.NoError(t, err)
			require.Equal(t, copied, unsafe.SliceData(doc.(JSONDocument).Val.(JsonArray)))
		}
		require.Len(t, doc.(JSONDocument).Val, 901)
		require.Equal(t, make(JsonArray, 1000), big)
	})

	t.Run("object", func(t *testing.T) {
		object := JsonObject{"a": JsonObject{"b": 1.0}}
		var u JSONUpdater
		doc, _, err := u.Set(ctx, JSONDocument{Val: JsonObject{}}, "$.x", JSONDocument{Val: object})
		require.NoError(t, err)
		doc, _, err = u.Set(ctx, doc, "$.x.a.c", JSONDocument{Val: 2.0})
		require.NoError(t, err)
		x := doc.(JSONDocument).Val.(JsonObject)["x"].(JsonObject)
		a := x["a"].(JsonObject)
		doc, _, err = u.Set(ctx, doc, "$.x.a.d", JSONDocument{Val: 3.0})
		require.NoError(t, err)
		require.Equal(t, reflect.ValueOf(x).UnsafePointer(), reflect.ValueOf(doc.(JSONDocument).Val.(JsonObject)["x"]).UnsafePointer())
		require.Equal(t, reflect.ValueOf(a).UnsafePointer(), reflect.ValueOf(x["a"]).UnsafePointer())
		require.Equal(t, JsonObject{"a": JsonObject{"b": 1.0}}, object)
		require.Equal(t, MustJSON(`{"x": {"a": {"b": 1, "c": 2, "d": 3}}}`).Val, doc.(JSONDocument).Val)
	})
}
