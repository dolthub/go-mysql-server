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
	"strings"
	"testing"
	"unsafe"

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

func TestLazyMemberLookup(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct{ doc, path string }{
		{`{"a":1,"a":2}`, "$.a"},
		{`{"a":1,"\u0061":null}`, "$.a"},
		{`{"a":null}`, "$.a"},
		{`{"b":null}`, "$.a"},
		{`{ "nested": [ {"a":1}, "},\"[" ], "a": [true, {"k":2}] }`, "$.a"},
		{`{"a.b":18446744073709551615}`, `$."a.b"`},
		{`{"a":{"b":1}}`, "$.a.b"},
		{`{"a":[1,2]}`, "$.a[0]"},
		{`{"a":1}`, "$.*"},
		{`[{"a":1}]`, "$.a"},
		{`{"a":"foo"}`, "$.a"},
		{`{"a":1,"b":1e999}`, "$.a"},
		{`{"b":` + strings.Repeat("9", 310) + "}", "$.a"},
		{`{"a":1,"b":]}`, "$.a"},
		{`{"a":1} []`, "$.a"},
	} {
		var doc interface{}
		wantErr := JsonUnmarshal([]byte(tc.doc), &doc)
		got, err := LookupJSONValue(ctx, NewLazyJSONDocument([]byte(tc.doc)), tc.path)
		if wantErr != nil {
			require.EqualError(t, err, wantErr.Error(), tc.doc)
			continue
		}
		require.NoError(t, err)
		want, err := lookupJson(doc, tc.path)
		require.NoError(t, err)
		require.Equal(t, want, got, "%s in %s", tc.path, tc.doc)
	}
}

func TestLazyMemberUsesDecoderOnReuse(t *testing.T) {
	ctx := context.Background()
	doc := NewLazyJSONDocument([]byte(`{"a":1,"b":2}`)).(*LazyJSONDocument)
	decode := doc.interfaceFunc
	called := false
	doc.interfaceFunc = func() (interface{}, error) {
		called = true
		return decode()
	}

	got, err := LookupJSONValue(ctx, doc, "$.a")
	require.NoError(t, err)
	require.Equal(t, JSONDocument{Val: 1.0}, got)
	require.False(t, called)

	got, err = LookupJSONValue(ctx, doc, "$.b")
	require.NoError(t, err)
	require.Equal(t, JSONDocument{Val: 2.0}, got)
	require.True(t, called)
}

func BenchmarkLazyMember(b *testing.B) {
	ctx := context.Background()
	for _, size := range []struct {
		name string
		n    int
	}{{"small", 1}, {"large", 96}} {
		item := `{"sku":"blue \"linen\"","qty":2,"tags":["café",true]}`
		data := []byte(`{"id":42,"items":[` + strings.Repeat(item+",", size.n-1) + item + `],"shipping.zone":"west","paid":true}`)
		for _, tc := range []struct {
			name, path string
			want       interface{}
		}{
			{"early", "$.id", JSONDocument{Val: 42.0}},
			{"late", "$.paid", JSONDocument{Val: true}},
			{"quoted", `$."shipping.zone"`, JSONDocument{Val: "west"}},
			{"miss", "$.absent", nil},
			{"nested", "$.items[0].qty", JSONDocument{Val: 2.0}},
		} {
			b.Run(size.name+"/"+tc.name, func(b *testing.B) {
				got, err := LookupJSONValue(ctx, NewLazyJSONDocument(data), tc.path)
				require.NoError(b, err)
				require.Equal(b, tc.want, got)
				for b.Loop() {
					if _, err := LookupJSONValue(ctx, NewLazyJSONDocument(data), tc.path); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
		b.Run(size.name+"/reused", func(b *testing.B) {
			doc := NewLazyJSONDocument(data)
			for b.Loop() {
				if _, err := LookupJSONValue(ctx, doc, "$.id"); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
