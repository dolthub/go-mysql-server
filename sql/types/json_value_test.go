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
	"testing"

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
