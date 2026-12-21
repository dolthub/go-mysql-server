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

package jsontests

import (
	"fmt"
	"runtime"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/expression/function/json"
	"github.com/dolthub/go-mysql-server/sql/types"
)

type jsonConstructor func(*sql.Context, ...sql.Expression) (sql.Expression, error)

// evalJSONFunction evaluates |construct| over |args|, passing each argument through a GetField so that the function
// sees the argument values themselves, as it does for values read from a derived table, a user variable or a cache.
func evalJSONFunction(t testing.TB, construct jsonConstructor, args ...interface{}) interface{} {
	exprs := make([]sql.Expression, len(args))
	for i := range args {
		exprs[i] = expression.NewGetField(i, types.LongText, fmt.Sprintf("arg%d", i), true)
	}
	f, err := construct(sql.NewEmptyContext(), exprs...)
	require.NoError(t, err)
	result, err := f.Eval(sql.NewEmptyContext(), args)
	require.NoError(t, err)
	return result
}

func doc(v interface{}) types.JSONDocument {
	return types.JSONDocument{Val: v}
}

// newBacking returns an array whose spare capacity is visible to its slices, as with JSON_EXTRACT(doc, '$[0:2]').
func newBacking() types.JsonArray {
	backing := make(types.JsonArray, 10)
	for i := range backing {
		backing[i] = float64(i)
	}
	return backing
}

// TestJSONFunctionsDoNotWriteArguments checks that the JSON update and merge functions leave every argument
// unchanged, including the spare capacity of argument arrays, when later paths or later arguments write into values
// taken from earlier ones.
func TestJSONFunctionsDoNotWriteArguments(t *testing.T) {
	tests := []struct {
		name      string
		construct jsonConstructor
		args      func(backing types.JsonArray) []interface{}
		expected  string
	}{
		{
			name:      "json_set root replacement then indexed write",
			construct: json.NewJSONSet,
			args: func(types.JsonArray) []interface{} {
				return []interface{}{"[]", "$", doc(types.JsonArray{1.0, 2.0, 3.0}), "$[0]", 42}
			},
			expected: "[42, 2, 3]",
		},
		{
			name:      "json_set root replacement then nested object writes",
			construct: json.NewJSONSet,
			args: func(types.JsonArray) []interface{} {
				return []interface{}{"{}", "$", doc(types.JsonObject{"a": types.JsonObject{"b": 1.0}}), "$.a.b", 2, "$.a.c", 3}
			},
			expected: `{"a": {"b": 2, "c": 3}}`,
		},
		{
			name:      "json_set appends past the end of a slice with spare capacity",
			construct: json.NewJSONSet,
			args: func(backing types.JsonArray) []interface{} {
				return []interface{}{"[]", "$", doc(backing[0:3]), "$[3]", "x", "$[4]", "y"}
			},
			expected: `[0, 1, 2, "x", "y"]`,
		},
		{
			name:      "json_set writes into the target document",
			construct: json.NewJSONSet,
			args: func(types.JsonArray) []interface{} {
				return []interface{}{doc(types.JsonObject{"a": 1.0, "b": types.JsonArray{1.0, 2.0}}), "$.a", 2, "$.b[0]", 5, "$.c", 6}
			},
			expected: `{"a": 2, "b": [5, 2], "c": 6}`,
		},
		{
			name:      "json_set the same argument at two paths",
			construct: json.NewJSONSet,
			args: func(types.JsonArray) []interface{} {
				shared := doc(types.JsonArray{1.0, 2.0})
				return []interface{}{"{}", "$.a", shared, "$.b", shared, "$.a[0]", 7, "$.b[1]", 8}
			},
			expected: `{"a": [7, 2], "b": [1, 8]}`,
		},
		{
			name:      "json_replace root replacement then repeated writes",
			construct: json.NewJSONReplace,
			args: func(backing types.JsonArray) []interface{} {
				return []interface{}{"[]", "$", doc(backing[0:3]), "$[0]", 42, "$[0]", 43}
			},
			expected: "[43, 1, 2]",
		},
		{
			name:      "json_insert into a scalar inside an inserted array",
			construct: json.NewJSONInsert,
			args: func(types.JsonArray) []interface{} {
				return []interface{}{"1", "$[1]", doc(types.JsonArray{0.0, 1.0, 2.0, 0.0}), "$[1][3][1]", 7}
			},
			expected: "[1, [0, 1, 2, [0, 7]]]",
		},
		{
			name:      "json_insert appends past the end of a slice with spare capacity",
			construct: json.NewJSONInsert,
			args: func(backing types.JsonArray) []interface{} {
				return []interface{}{"[]", "$[0]", doc(backing[0:2]), "$[0][2]", "x"}
			},
			expected: `[[0, 1, "x"]]`,
		},
		{
			name:      "json_array_append into a slice with spare capacity",
			construct: json.NewJSONArrayAppend,
			args: func(backing types.JsonArray) []interface{} {
				return []interface{}{"[]", "$", doc(backing[0:2]), "$[0]", doc(types.JsonArray{1.0})}
			},
			expected: "[[0, 1, [1]]]",
		},
		{
			name:      "json_array_append into a scalar inside an appended array",
			construct: json.NewJSONArrayAppend,
			args: func(types.JsonArray) []interface{} {
				return []interface{}{"[]", "$", doc(types.JsonArray{1.0, 2.0, 3.0}), "$[0][0]", 7}
			},
			expected: "[[[1, 7], 2, 3]]",
		},
		{
			name:      "json_array_insert past the end of a slice with spare capacity",
			construct: json.NewJSONArrayInsert,
			args: func(backing types.JsonArray) []interface{} {
				return []interface{}{"[42]", "$[0]", doc(backing[0:2]), "$[0][3]", 9}
			},
			expected: "[[0, 1, 9], 42]",
		},
		{
			name:      "json_array_insert into a nested inserted array",
			construct: json.NewJSONArrayInsert,
			args: func(types.JsonArray) []interface{} {
				return []interface{}{"[42]", "$[0]", doc(types.JsonArray{types.JsonArray{1.0}, 2.0}), "$[0][0][0]", 7}
			},
			expected: "[[[7, 1], 2], 42]",
		},
		{
			name:      "json_remove from the target document",
			construct: json.NewJSONRemove,
			args: func(backing types.JsonArray) []interface{} {
				return []interface{}{doc(types.JsonObject{"a": backing[0:3], "b": 2.0}), "$.a[1]", "$.b"}
			},
			expected: `{"a": [0, 2]}`,
		},
		{
			name:      "json_merge_patch merges into a nested object from an argument",
			construct: json.NewJSONMergePatch,
			args: func(types.JsonArray) []interface{} {
				return []interface{}{"{}", doc(types.JsonObject{"a": types.JsonObject{"b": 1.0}}), `{"a": {"c": 2}}`}
			},
			expected: `{"a": {"b": 1, "c": 2}}`,
		},
		{
			name:      "json_merge_patch deletes from the target document",
			construct: json.NewJSONMergePatch,
			args: func(types.JsonArray) []interface{} {
				return []interface{}{doc(types.JsonObject{"a": types.JsonObject{"b": 1.0, "c": 2.0}}), `{"a": {"b": null}}`}
			},
			expected: `{"a": {"c": 2}}`,
		},
		{
			name:      "json_merge_preserve merges into a nested object from an argument",
			construct: json.NewJSONMergePreserve,
			args: func(types.JsonArray) []interface{} {
				return []interface{}{"{}", doc(types.JsonObject{"a": types.JsonObject{"b": 1.0}}), `{"a": {"c": 2}}`}
			},
			expected: `{"a": {"b": 1, "c": 2}}`,
		},
		{
			name:      "json_merge_preserve appends into a slice with spare capacity",
			construct: json.NewJSONMergePreserve,
			args: func(backing types.JsonArray) []interface{} {
				return []interface{}{"{}", doc(types.JsonObject{"a": backing[0:2]}), doc(types.JsonObject{"a": types.JsonArray{types.JsonArray{1.0}}})}
			},
			expected: `{"a": [0, 1, [1]]}`,
		},
		{
			name:      "json_merge_preserve appends into the target document",
			construct: json.NewJSONMergePreserve,
			args: func(backing types.JsonArray) []interface{} {
				return []interface{}{doc(backing[0:2]), "[7]", "[8]"}
			},
			expected: "[0, 1, 7, 8]",
		},
		{
			name:      "json_merge_preserve the same argument twice",
			construct: json.NewJSONMergePreserve,
			args: func(backing types.JsonArray) []interface{} {
				shared := doc(types.JsonObject{"a": backing[0:2], "b": types.JsonObject{"c": 1.0}})
				return []interface{}{"{}", shared, shared}
			},
			expected: `{"a": [0, 1, 0, 1], "b": {"c": [1, 1]}}`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			backing := newBacking()
			args := test.args(backing)

			// Snapshot every argument, and the whole backing array, including the part beyond each slice's length.
			snapshots := make([]interface{}, len(args))
			for i, arg := range args {
				if d, ok := arg.(types.JSONDocument); ok {
					snapshots[i] = types.DeepCopyJson(d.Val)
				}
			}
			backingSnapshot := types.DeepCopyJson(backing)

			result := evalJSONFunction(t, test.construct, args...)
			expected, _, err := types.JSON.Convert(sqlCtx, test.expected)
			require.NoError(t, err)
			cmp, err := types.JSON.Compare(sqlCtx, expected, result)
			require.NoError(t, err)
			require.Equal(t, 0, cmp, "expected %v, got %v", expected, result)

			for i, arg := range args {
				if d, ok := arg.(types.JSONDocument); ok {
					require.Equal(t, snapshots[i], d.Val, "argument %d changed", i)
				}
			}
			require.Equal(t, backingSnapshot, types.DeepCopyJson(backing), "array behind a slice argument changed")
		})
	}
}

// TestJSONFunctionsConcurrentArgumentReads evaluates the JSON update and merge functions over shared argument values
// on one goroutine while another goroutine reads those values. Run with -race.
func TestJSONFunctionsConcurrentArgumentReads(t *testing.T) {
	sharedArray := doc(types.JsonArray{1.0, types.JsonObject{"a": 1.0}, "x"})
	sharedObject := doc(types.JsonObject{"a": types.JsonObject{"b": 1.0}})
	backing := newBacking()
	sharedSlice := doc(types.JsonObject{"a": backing[0:2]})

	exprs := func(n int) []sql.Expression {
		exprs := make([]sql.Expression, n)
		for i := range exprs {
			exprs[i] = expression.NewGetField(i, types.LongText, fmt.Sprintf("arg%d", i), true)
		}
		return exprs
	}
	set, err := json.NewJSONSet(sql.NewEmptyContext(), exprs(5)...)
	require.NoError(t, err)
	appendExpr, err := json.NewJSONArrayAppend(sql.NewEmptyContext(), exprs(5)...)
	require.NoError(t, err)
	patch, err := json.NewJSONMergePatch(sql.NewEmptyContext(), exprs(3)...)
	require.NoError(t, err)
	preserve, err := json.NewJSONMergePreserve(sql.NewEmptyContext(), exprs(3)...)
	require.NoError(t, err)

	const iterations = 2000
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		ctx := sql.NewEmptyContext()
		for i := 0; i < iterations; i++ {
			_, err := set.Eval(ctx, sql.Row{"[]", "$", sharedArray, "$[0]", i})
			require.NoError(t, err)
			_, err = appendExpr.Eval(ctx, sql.Row{"[]", "$", sharedArray, "$[1].a", i})
			require.NoError(t, err)
			_, err = patch.Eval(ctx, sql.Row{"{}", sharedObject, fmt.Sprintf(`{"a": {"c": %d}}`, i)})
			require.NoError(t, err)
			_, err = preserve.Eval(ctx, sql.Row{"{}", sharedSlice, `{"a": [9]}`})
			require.NoError(t, err)
		}
	}()
	go func() {
		defer wg.Done()
		ctx := sql.NewEmptyContext()
		for i := 0; i < iterations; i++ {
			for _, d := range []types.JSONDocument{sharedArray, sharedObject, sharedSlice, doc(backing)} {
				_, err := types.JsonToMySqlString(ctx, d)
				require.NoError(t, err)
			}
		}
	}()
	wg.Wait()

	require.Equal(t, types.JsonArray{1.0, types.JsonObject{"a": 1.0}, "x"}, sharedArray.Val)
	require.Equal(t, types.JsonObject{"a": types.JsonObject{"b": 1.0}}, sharedObject.Val)
	require.Equal(t, newBacking(), backing)
}

// bytesAllocated returns the number of bytes |f| allocates.
func bytesAllocated(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

const (
	largeArrayLen = 100_000
	updateCount   = 1_000
	elementSize   = 16 // the size of an interface{} element in a JsonArray
)

func largeArray() types.JsonArray {
	arr := make(types.JsonArray, largeArrayLen)
	for i := range arr {
		arr[i] = float64(i)
	}
	return arr
}

// TestJSONFunctionsCopyArgumentsOncePerCall checks that repeated and overlapping updates of a large argument array
// allocate in proportion to the data written, not to the array size times the number of updates.
func TestJSONFunctionsCopyArgumentsOncePerCall(t *testing.T) {
	big := largeArray()
	bigBytes := uint64(largeArrayLen * elementSize)

	t.Run("json_set repeated writes into one large array", func(t *testing.T) {
		args := []interface{}{"[]", "$", doc(big)}
		for i := 0; i < updateCount; i++ {
			args = append(args, fmt.Sprintf("$[%d]", i*37%largeArrayLen), i)
		}
		var result interface{}
		allocated := bytesAllocated(func() {
			result = evalJSONFunction(t, json.NewJSONSet, args...)
		})
		require.Equal(t, 999, result.(types.JSONDocument).Val.(types.JsonArray)[999*37])
		require.Equal(t, largeArray(), big)
		t.Logf("allocated %d bytes; the array is %d bytes", allocated, bigBytes)
		require.Less(t, allocated, 3*bigBytes, "allocated %d bytes", allocated)
	})

	t.Run("json_set writes into overlapping slices of one large array", func(t *testing.T) {
		const slices, window, stride = 100, 1_000, 100
		args := []interface{}{"[]"}
		for i := 0; i < slices; i++ {
			args = append(args, fmt.Sprintf("$[%d]", i), doc(big[i*stride:i*stride+window]))
		}
		for i := 0; i < slices; i++ {
			for j := 0; j < 10; j++ {
				args = append(args, fmt.Sprintf("$[%d][%d]", i, j*50), -1)
			}
		}
		allocated := bytesAllocated(func() {
			evalJSONFunction(t, json.NewJSONSet, args...)
		})
		require.Equal(t, largeArray(), big)
		written := uint64(slices * window * elementSize)
		t.Logf("allocated %d bytes; the slices written are %d bytes", allocated, written)
		require.Less(t, allocated, 3*written, "allocated %d bytes", allocated)
	})

	t.Run("json_array_append repeated appends to one large array", func(t *testing.T) {
		args := []interface{}{"[]", "$", doc(big[:largeArrayLen/2])}
		for i := 0; i < updateCount; i++ {
			args = append(args, "$[0]", i)
		}
		allocated := bytesAllocated(func() {
			evalJSONFunction(t, json.NewJSONArrayAppend, args...)
		})
		require.Equal(t, largeArray(), big)
		t.Logf("allocated %d bytes; the array is %d bytes", allocated, bigBytes)
		require.Less(t, allocated, 3*bigBytes, "allocated %d bytes", allocated)
	})

	t.Run("json_merge_preserve repeated merges into one large array", func(t *testing.T) {
		// The first two arguments are overlapping halves of the large array; the first has spare capacity.
		args := []interface{}{"{}", doc(types.JsonObject{"a": big[:largeArrayLen/2]}), doc(types.JsonObject{"a": big[1 : largeArrayLen/2+1]})}
		for i := 0; i < updateCount; i++ {
			args = append(args, doc(types.JsonObject{"a": types.JsonArray{float64(i)}}))
		}
		allocated := bytesAllocated(func() {
			evalJSONFunction(t, json.NewJSONMergePreserve, args...)
		})
		require.Equal(t, largeArray(), big)
		t.Logf("allocated %d bytes; the array is %d bytes", allocated, bigBytes)
		require.Less(t, allocated, 3*bigBytes, "allocated %d bytes", allocated)
	})

	t.Run("json_merge_patch repeated merges of one large object", func(t *testing.T) {
		obj := types.JsonObject{}
		for i := 0; i < largeArrayLen/10; i++ {
			obj[fmt.Sprintf("k%d", i)] = types.JsonObject{"v": float64(i)}
		}
		args := []interface{}{"{}"}
		for i := 0; i < 100; i++ {
			args = append(args, doc(types.JsonObject{"a": obj}), doc(types.JsonObject{"a": types.JsonObject{fmt.Sprintf("k%d", i): types.JsonObject{"w": 1.0}}}))
		}
		allocated := bytesAllocated(func() {
			evalJSONFunction(t, json.NewJSONMergePatch, args...)
		})
		require.Len(t, obj, largeArrayLen/10)
		require.Equal(t, types.JsonObject{"v": 0.0}, obj["k0"])
		// Merging obj into the result copies obj and the objects in it at most once per call.
		deepCopy := bytesAllocated(func() { types.DeepCopyJson(obj) })
		t.Logf("allocated %d bytes; a deep copy of the object is %d bytes", allocated, deepCopy)
		require.Less(t, allocated, 3*deepCopy, "allocated %d bytes, a deep copy is %d", allocated, deepCopy)
	})
}

func BenchmarkJSONFunctions(b *testing.B) {
	smallDoc := func() interface{} { return `{"a": 1, "b": [1, 2, 3], "c": {"d": "e"}}` }
	largeObject := types.JsonObject{}
	for i := 0; i < 10_000; i++ {
		largeObject[fmt.Sprintf("k%d", i)] = types.JsonArray{float64(i), "x"}
	}
	largeArr := largeArray()

	benchmarks := []struct {
		name      string
		construct jsonConstructor
		args      []interface{}
	}{
		{"json_set/small", json.NewJSONSet, []interface{}{smallDoc(), "$.b[1]", 7, "$.e", 8}},
		{"json_set/large object", json.NewJSONSet, []interface{}{doc(largeObject), "$.k5[1]", 7, "$.e", 8}},
		{"json_set/large array argument", json.NewJSONSet, []interface{}{"[]", "$", doc(largeArr), "$[5]", 7}},
		{"json_merge_patch/small", json.NewJSONMergePatch, []interface{}{smallDoc(), `{"c": {"f": 1}, "a": null}`}},
		{"json_merge_patch/large object", json.NewJSONMergePatch, []interface{}{doc(largeObject), `{"k5": {"f": 1}, "k6": null}`}},
		{"json_merge_preserve/large array", json.NewJSONMergePreserve, []interface{}{doc(largeArr), "[1]"}},
	}
	for _, bm := range benchmarks {
		b.Run(bm.name, func(b *testing.B) {
			exprs := make([]sql.Expression, len(bm.args))
			for i := range exprs {
				exprs[i] = expression.NewGetField(i, types.LongText, fmt.Sprintf("arg%d", i), true)
			}
			f, err := bm.construct(sql.NewEmptyContext(), exprs...)
			require.NoError(b, err)
			ctx := sql.NewEmptyContext()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, err := f.Eval(ctx, bm.args)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
