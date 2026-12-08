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

package sql

import (
	"testing"

	"github.com/stretchr/testify/require"
)

type dummyCoercibleExpr struct {
	Expression
	collation    CollationID
	coercibility byte
}

func (d dummyCoercibleExpr) CollationCoercibility(ctx *Context) (CollationID, byte) {
	return d.collation, d.coercibility
}

func TestResolveCoercibility(t *testing.T) {
	ctx := NewEmptyContext()

	t.Run("empty expressions", func(t *testing.T) {
		col, coer := ResolveCoercibilityExpressions(ctx, CollationFlagsNone)
		require.Equal(t, Collation_binary, col)
		require.Equal(t, CoercibilityIgnorable, coer)
	})

	t.Run("single expression", func(t *testing.T) {
		e := dummyCoercibleExpr{collation: Collation_latin1_swedish_ci, coercibility: CoercibilityCoercible}
		col, coer := ResolveCoercibilityExpressions(ctx, CollationFlagsNone, e)
		require.Equal(t, Collation_latin1_swedish_ci, col)
		require.Equal(t, CoercibilityCoercible, coer)
	})

	t.Run("multiple expressions", func(t *testing.T) {
		e1 := dummyCoercibleExpr{collation: Collation_latin1_swedish_ci, coercibility: CoercibilityCoercible}
		e2 := dummyCoercibleExpr{collation: Collation_utf8mb4_0900_ai_ci, coercibility: CoercibilityNumeric}
		col, coer := ResolveCoercibilityExpressions(ctx, CollationFlagsNone, e1, e2)
		require.Equal(t, Collation_latin1_swedish_ci, col)
		require.Equal(t, CoercibilityCoercible, coer)
	})

	t.Run("numeric conversion uses connection collation", func(t *testing.T) {
		numExpr := dummyCoercibleExpr{collation: Collation_binary, coercibility: CoercibilityNumeric}
		nullExpr := dummyCoercibleExpr{collation: Collation_binary, coercibility: CoercibilityIgnorable}

		col, coer := ResolveCoercibilityExpressions(ctx, CollationAllowNumericConv, numExpr, nullExpr)
		require.Equal(t, ctx.GetCollation(), col)
		require.Equal(t, CoercibilityCoercible, coer)

		col, coer = ResolveCoercibilityExpressions(ctx, CollationAllowNumericConv, nullExpr)
		require.Equal(t, Collation_binary, col)
		require.Equal(t, CoercibilityIgnorable, coer)
	})

	t.Run("binary precedence at equal coercibility", func(t *testing.T) {
		col, coer := ResolveCoercibility(Collation_binary, CoercibilityImplicit, Collation_utf8mb4_0900_ai_ci, CoercibilityImplicit)
		require.Equal(t, Collation_binary, col)
		require.Equal(t, CoercibilityImplicit, coer)

		col2, coer2 := ResolveCoercibility(Collation_utf8mb4_0900_ai_ci, CoercibilityImplicit, Collation_binary, CoercibilityImplicit)
		require.Equal(t, Collation_binary, col2)
		require.Equal(t, CoercibilityImplicit, coer2)
	})

	t.Run("superset conversion at equal coercibility", func(t *testing.T) {
		col, coer := ResolveCoercibility(Collation_latin1_swedish_ci, CoercibilityImplicit, Collation_utf8mb4_0900_ai_ci, CoercibilityImplicit)
		require.Equal(t, Collation_utf8mb4_0900_ai_ci, col)
		require.Equal(t, CoercibilityImplicit, coer)

		col2, coer2 := ResolveCoercibility(Collation_utf8mb4_0900_ai_ci, CoercibilityImplicit, Collation_latin1_swedish_ci, CoercibilityImplicit)
		require.Equal(t, Collation_utf8mb4_0900_ai_ci, col2)
		require.Equal(t, CoercibilityImplicit, coer2)
	})

	t.Run("explicit conflict returns none", func(t *testing.T) {
		col, coer := ResolveCoercibility(Collation_latin1_swedish_ci, CoercibilityExplicit, Collation_utf8mb4_0900_ai_ci, CoercibilityExplicit)
		require.Equal(t, Collation_binary, col)
		require.Equal(t, CoercibilityNone, coer)
	})

	t.Run("same charset binary beats non-binary", func(t *testing.T) {
		col, coer := ResolveCoercibility(Collation_utf8mb4_bin, CoercibilityImplicit, Collation_utf8mb4_0900_ai_ci, CoercibilityImplicit)
		require.Equal(t, Collation_utf8mb4_bin, col)
		require.Equal(t, CoercibilityImplicit, coer)

		col2, coer2 := ResolveCoercibility(Collation_utf8mb4_0900_ai_ci, CoercibilityImplicit, Collation_utf8mb4_bin, CoercibilityImplicit)
		require.Equal(t, Collation_utf8mb4_bin, col2)
		require.Equal(t, CoercibilityImplicit, coer2)
	})

	t.Run("same charset two different binary collations conflict", func(t *testing.T) {
		col, coer := ResolveCoercibility(Collation_utf8mb4_bin, CoercibilityImplicit, Collation_utf8mb4_0900_bin, CoercibilityImplicit)
		require.Equal(t, Collation_utf8mb4_bin, col)
		require.Equal(t, CoercibilityNone, coer)
	})

	t.Run("same charset two different non-binary collations conflict", func(t *testing.T) {
		col, coer := ResolveCoercibility(Collation_utf8mb4_0900_ai_ci, CoercibilityImplicit, Collation_utf8mb4_general_ci, CoercibilityImplicit)
		require.Equal(t, Collation_utf8mb4_bin, col)
		require.Equal(t, CoercibilityNone, coer)
	})

	t.Run("collation IsBinary", func(t *testing.T) {
		require.True(t, Collation_binary.IsBinary())
		require.True(t, Collation_utf8mb4_bin.IsBinary())
		require.True(t, Collation_utf8mb4_0900_bin.IsBinary())
		require.True(t, Collation_latin1_bin.IsBinary())
		require.False(t, Collation_utf8mb4_0900_ai_ci.IsBinary())
		require.False(t, Collation_latin1_swedish_ci.IsBinary())
	})
}

func TestResolveCoercibilityForOperation(t *testing.T) {
	t.Run("matching collations do not conflict", func(t *testing.T) {
		col, coer, err := ResolveCoercibilityForOperation("=",
			Collation_utf8mb4_bin, CoercibilityExplicit,
			Collation_utf8mb4_bin, CoercibilityCoercible,
		)
		require.NoError(t, err)
		require.Equal(t, Collation_utf8mb4_bin, col)
		require.Equal(t, CoercibilityExplicit, coer)
	})

	t.Run("different coercibilities do not conflict", func(t *testing.T) {
		col, coer, err := ResolveCoercibilityForOperation("=",
			Collation_latin1_swedish_ci, CoercibilityImplicit,
			Collation_utf8mb4_0900_ai_ci, CoercibilityNumeric,
		)
		require.NoError(t, err)
		require.Equal(t, Collation_latin1_swedish_ci, col)
		require.Equal(t, CoercibilityImplicit, coer)
	})

	t.Run("conflicting explicit collations", func(t *testing.T) {
		col, coer, err := ResolveCoercibilityForOperation("=",
			Collation_utf8mb4_bin, CoercibilityExplicit,
			Collation_utf8mb4_general_ci, CoercibilityExplicit,
		)
		require.Error(t, err)
		require.True(t, ErrCollationIllegalMix.Is(err))
		require.Equal(t, Collation_binary, col)
		require.Equal(t, CoercibilityNone, coer)
		require.Equal(t,
			"Illegal mix of collations (utf8mb4_bin,EXPLICIT) and (utf8mb4_general_ci,EXPLICIT) for operation '='",
			err.Error(),
		)
	})

	t.Run("conflicting explicit collations for different character sets", func(t *testing.T) {
		_, _, err := ResolveCoercibilityForOperation("=",
			Collation_latin1_bin, CoercibilityExplicit,
			Collation_utf8mb4_bin, CoercibilityExplicit,
		)
		require.Error(t, err)
		require.True(t, ErrCollationIllegalMix.Is(err))
	})

	t.Run("conflicting implicit collations for the same character set", func(t *testing.T) {
		_, _, err := ResolveCoercibilityForOperation("=",
			Collation_utf8mb4_0900_ai_ci, CoercibilityImplicit,
			Collation_utf8mb4_general_ci, CoercibilityImplicit,
		)
		require.Error(t, err)
		require.True(t, ErrCollationIllegalMix.Is(err))
	})

	t.Run("binary collation wins over non-binary collation", func(t *testing.T) {
		col, coer, err := ResolveCoercibilityForOperation("=",
			Collation_utf8mb4_bin, CoercibilityImplicit,
			Collation_utf8mb4_0900_ai_ci, CoercibilityImplicit,
		)
		require.NoError(t, err)
		require.Equal(t, Collation_utf8mb4_bin, col)
		require.Equal(t, CoercibilityImplicit, coer)
	})

	t.Run("error is reported with MySQL error code 1267", func(t *testing.T) {
		_, _, err := ResolveCoercibilityForOperation("=",
			Collation_utf8mb4_bin, CoercibilityExplicit,
			Collation_utf8mb4_general_ci, CoercibilityExplicit,
		)
		require.Error(t, err)

		sqlErr := CastSQLError(err)
		require.NotNil(t, sqlErr)
		require.Equal(t, 1267, sqlErr.Num)
	})

	t.Run("expressions report the conflicting pair", func(t *testing.T) {
		ctx := NewEmptyContext()
		left := dummyCoercibleExpr{collation: Collation_utf8mb4_bin, coercibility: CoercibilityExplicit}
		right := dummyCoercibleExpr{collation: Collation_utf8mb4_general_ci, coercibility: CoercibilityExplicit}

		_, _, err := ResolveCoercibilityExpressionsForOperation("concat", ctx, CollationAllowNumericConv, left, right)
		require.Error(t, err)
		require.True(t, ErrCollationIllegalMix.Is(err))
	})

	t.Run("expressions without conflicts do not error", func(t *testing.T) {
		ctx := NewEmptyContext()
		left := dummyCoercibleExpr{collation: Collation_utf8mb4_bin, coercibility: CoercibilityExplicit}
		right := dummyCoercibleExpr{collation: Collation_utf8mb4_0900_ai_ci, coercibility: CoercibilityCoercible}

		col, coer, err := ResolveCoercibilityExpressionsForOperation("concat", ctx, CollationAllowNumericConv, left, right)
		require.NoError(t, err)
		require.Equal(t, Collation_utf8mb4_bin, col)
		require.Equal(t, CoercibilityExplicit, coer)
	})
}

func TestCoercibilityName(t *testing.T) {
	require.Equal(t, "EXPLICIT", CoercibilityName(CoercibilityExplicit))
	require.Equal(t, "NONE", CoercibilityName(CoercibilityNone))
	require.Equal(t, "IMPLICIT", CoercibilityName(CoercibilityImplicit))
	require.Equal(t, "SYSTEM CONST", CoercibilityName(CoercibilitySysConst))
	require.Equal(t, "COERCIBLE", CoercibilityName(CoercibilityCoercible))
	require.Equal(t, "NUMERIC", CoercibilityName(CoercibilityNumeric))
	require.Equal(t, "IGNORABLE", CoercibilityName(CoercibilityIgnorable))
	require.Equal(t, "UNKNOWN", CoercibilityName(CoercibilityUnknown))
}
