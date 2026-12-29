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
)

func TestLookupJSONValue(t *testing.T) {
	ctx := context.Background()
	array := JSONDocument{Val: JsonArray{1.0, 2.0, 3.0}}
	objectWithArray := JSONDocument{Val: JsonObject{"a": JsonArray{1.0, 2.0}}}
	objectWithScalar := JSONDocument{Val: JsonObject{"a": 5.0}}
	objectWithObject := JSONDocument{Val: JsonObject{"a": JsonObject{"b": 9.0}}}
	objectWithNull := JSONDocument{Val: JsonObject{"a": nil}}
	scalar := JSONDocument{Val: 5.0}
	jsonNull := JSONDocument{Val: nil}

	tests := []struct {
		name      string
		document  JSONDocument
		path      string
		want      interface{}
		wantNil   bool
		wantError bool
	}{
		// Member access on non-object matches nothing.
		{"member on array", array, "$.a", nil, true, false},
		{"member wildcard on array", array, "$.*", nil, true, false},
		{"nested member on array", objectWithArray, "$.a.b", nil, true, false},
		{"nested wildcard on array", objectWithArray, "$.a.*", nil, true, false},
		{"member on scalar", objectWithScalar, "$.a.b", nil, true, false},
		{"member after index on array", objectWithArray, "$.a[0].b", nil, true, false},

		// MySQL auto-wraps non-arrays as single-element arrays.
		{"index 0 on scalar value", scalar, "$[0]", 5.0, false, false},
		{"index last on scalar value", scalar, "$[last]", 5.0, false, false},
		{"index 1 on scalar value", scalar, "$[1]", nil, true, false},
		{"index 0 on json null", jsonNull, "$[0]", nil, false, false},
		{"index 1 on json null", jsonNull, "$[1]", nil, true, false},
		{"index 0 auto-wraps nested scalar", objectWithScalar, "$.a[0]", 5.0, false, false},
		{"index 1 on nested scalar", objectWithScalar, "$.a[1]", nil, true, false},
		{"index 0 auto-wraps nested null", objectWithNull, "$.a[0]", nil, false, false},
		{"index 1 on nested null", objectWithNull, "$.a[1]", nil, true, false},
		{"index after index 0 on null", objectWithNull, "$.a[0][2]", nil, true, false},

		// Normal lookups, wildcards, ranges, last, and ellipsis.
		{"root only", array, "$", JsonArray{1.0, 2.0, 3.0}, false, false},
		{"value is array", objectWithArray, "$.a", JsonArray{1.0, 2.0}, false, false},
		{"member on object", objectWithObject, "$.a.b", 9.0, false, false},
		{"index into array", array, "$[0]", 1.0, false, false},
		{"last index into array", array, "$[last]", 3.0, false, false},
		{"last-1 index into array", array, "$[last-1]", 2.0, false, false},
		{"range on array", array, "$[0 to 1]", JsonArray{1.0, 2.0}, false, false},
		{"array cell wildcard miss", array, "$[*].a", nil, true, false},
		{"ellipsis", objectWithObject, "$**.b", JsonArray{9.0}, false, false},

		// Malformed paths return errors.
		{"empty path", array, "", nil, false, true},
		{"trailing dot", array, "$.", nil, false, true},
		{"trailing dot after member", objectWithArray, "$.a.", nil, false, true},
		{"unterminated bracket", array, "$[5", nil, false, true},
		{"empty bracket", array, "$[]", nil, false, true},
		{"open bracket only", array, "$[", nil, false, true},
		{"unterminated quote", objectWithObject, `$."a`, nil, false, true},
		{"index overflows uint32", array, "$[99999999999999999999]", nil, false, true},
		{"invalid path on json null", jsonNull, "invalid", nil, false, true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			res, err := LookupJSONValue(ctx, test.document, test.path)
			if test.wantError {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			if test.wantNil {
				require.Nil(t, res)
				return
			}
			require.NotNil(t, res)
			got, err := res.ToInterface(ctx)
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
