// Copyright 2023-2026 Dolthub, Inc.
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

// Coercibility values define the precedence order for character set
// and collation resolution. Lower values have higher precedence.
//
// See [coercibility-docs].
//
// [coercibility-docs]: https://dev.mysql.com/doc/refman/8.4/en/charset-collation-coercibility.html
const (
	// CoercibilityExplicit indicates an explicit COLLATE clause.
	CoercibilityExplicit byte = 0
	// CoercibilityNone indicates conflicting collations of
	// equal strength.
	CoercibilityNone byte = 1
	// CoercibilityImplicit indicates a table column or stored variable.
	CoercibilityImplicit byte = 2
	// CoercibilitySysConst indicates a system constant or function.
	CoercibilitySysConst byte = 3
	// CoercibilityCoercible indicates a string literal.
	CoercibilityCoercible byte = 4
	// CoercibilityNumeric indicates numeric or temporal value converted
	// to string.
	CoercibilityNumeric byte = 5
	// CoercibilityIgnorable indicates a NULL literal.
	CoercibilityIgnorable byte = 6
	// CoercibilityUnknown indicates an uninitialized or fallback
	// coercibility.
	CoercibilityUnknown byte = 7
)

// CollationFlags is a bitmask of conversion rules applied after resolving
// coercibility precedence across expressions. Combine flags with bitwise OR,
// or pass CollationFlagsNone for no conversion rules.
type CollationFlags uint8

const (
	// CollationAllowNumericConv promotes a combined CoercibilityNumeric result
	// to the session's connection collation with CoercibilityCoercible instead
	// of returning binary.
	CollationAllowNumericConv CollationFlags = 1 << iota
	// CollationFlagsNone applies no conversion rules, leaving a combined
	// CoercibilityNumeric result unchanged.
	CollationFlagsNone CollationFlags = 0
)

// CollationCoercible represents the coercibility of an expression or node. Although the resulting value from the node
// or expression may be NULL, this interface returns the coercibility as though a NULL would not be returned.
type CollationCoercible interface {
	// CollationCoercibility returns the collation and coercibility of the expression or node.
	CollationCoercibility(ctx *Context) (collation CollationID, coercibility byte)
}

// ResolveCoercibility returns the dominant collation and coercibility
// between two operands according to coercibility rules.
//
// When coercibilities differ, the operand with lower coercibility
// (higher precedence) wins. When coercibilities match, binary
// character sets take precedent over non-binary character sets.
// Two explicit collations that differ produce CoercibilityNone.
func ResolveCoercibility(leftCollation CollationID, leftCoercibility byte, rightCollation CollationID, rightCoercibility byte) (CollationID, byte) {
	if leftCollation == Collation_Unspecified {
		return rightCollation, rightCoercibility
	} else if rightCollation == Collation_Unspecified {
		return leftCollation, leftCoercibility
	}

	// No aggregation needed, return the stronger derivation.
	if leftCollation == rightCollation {
		if leftCoercibility <= rightCoercibility {
			return leftCollation, leftCoercibility
		}
		return rightCollation, rightCoercibility
	}

	// With two EXPLICIT derivations, collations must be equal.
	// TODO(#3826): Support bubbling up collation errors when both
	// operands are explicit.
	if leftCoercibility == CoercibilityExplicit && rightCoercibility == CoercibilityExplicit {
		return Collation_binary, CoercibilityNone
	}

	leftCharset := leftCollation.CharacterSet()
	rightCharset := rightCollation.CharacterSet()

	if leftCharset != rightCharset {
		// With same or stronger strength, binary strings take precedence.
		if leftCharset == CharacterSet_binary && leftCoercibility <= rightCoercibility {
			return leftCollation, leftCoercibility
		} else if rightCharset == CharacterSet_binary && rightCoercibility <= leftCoercibility {
			return rightCollation, rightCoercibility
		}

		// TODO(#3828): Implement constant string charset conversion
		// (MY_COLL_ALLOW_COERCIBLE_CONV) during analyzer planning to
		// transcode literals into the target column charset once for
		// index lookups, rather than re-converting per row in Eval.
		if leftCoercibility < rightCoercibility && rightCoercibility >= CoercibilityCoercible {
			return leftCollation, leftCoercibility
		} else if rightCoercibility < leftCoercibility && leftCoercibility >= CoercibilityCoercible {
			return rightCollation, rightCoercibility
		}

		// TODO(#3827): Implement full charset superset conversion
		// (MY_COLL_ALLOW_SUPERSET_CONV). The current MaxLength check
		// is a heuristic.
		if leftCoercibility == rightCoercibility {
			if leftCharset.MaxLength() > 1 && rightCharset.MaxLength() == 1 {
				return leftCollation, leftCoercibility
			} else if rightCharset.MaxLength() > 1 && leftCharset.MaxLength() == 1 {
				return rightCollation, rightCoercibility
			}
		}

		// TODO(#3826): Incompatible character sets should error
		// (ER_CANT_AGGREGATE_2COLLATIONS) instead of defaulting to
		// Collation_binary with CoercibilityNone.
		return Collation_binary, CoercibilityNone
	}

	// Same character sets, use collation with highest derivation strength
	if leftCoercibility < rightCoercibility {
		return leftCollation, leftCoercibility
	} else if rightCoercibility < leftCoercibility {
		return rightCollation, rightCoercibility
	}

	// Same character set and same derivation strength, different collations
	if leftCollation.IsBinary() != rightCollation.IsBinary() {
		if leftCollation.IsBinary() {
			return leftCollation, leftCoercibility
		}
		return rightCollation, rightCoercibility
	}

	binCol := leftCharset.BinaryCollation()
	if binCol == Collation_Unspecified {
		binCol = Collation_binary
	}
	// TODO(#3826): For comparisons (MY_COLL_CMP_CONV), conflicting
	// collations within the same charset must error rather than
	// producing CoercibilityNone.
	return binCol, CoercibilityNone
}

// GetCoercibility returns the coercibility of the given node or expression.
//
// TODO(#3830): Analyzer should lock and assign collations to
// nodes during planning rather than inferring them dynamically from
// children.
func GetCoercibility(ctx *Context, nodeOrExpr interface{}) (collation CollationID, coercibility byte) {
	if nodeOrExpr == nil {
		return Collation_binary, CoercibilityIgnorable
	}
	if cc, ok := nodeOrExpr.(CollationCoercible); ok {
		return cc.CollationCoercibility(ctx)
	}
	collation = Collation_binary
	coercibility = CoercibilityUnknown
	if n, ok := nodeOrExpr.(Node); ok {
		for _, child := range n.Children() {
			nextCollation, nextCoercibility := GetCoercibility(ctx, child)
			collation, coercibility = ResolveCoercibility(collation, coercibility, nextCollation, nextCoercibility)
		}
	}
	if e, ok := nodeOrExpr.(Expressioner); ok {
		for _, child := range e.Expressions() {
			nextCollation, nextCoercibility := GetCoercibility(ctx, child)
			collation, coercibility = ResolveCoercibility(collation, coercibility, nextCollation, nextCoercibility)
		}
	}
	if e, ok := nodeOrExpr.(Expression); ok {
		for _, child := range e.Children() {
			nextCollation, nextCoercibility := GetCoercibility(ctx, child)
			collation, coercibility = ResolveCoercibility(collation, coercibility, nextCollation, nextCoercibility)
		}
	}
	return collation, coercibility
}

// ResolveCoercibilityExpressions returns the combined collation and
// coercibility across a slice of expressions |exprs|.
//
// It evaluates each expression in order and reduces them using
// ResolveCoercibility, then applies any CollationFlags in |flags| using
// |ctx| for the session connection collation. Empty slices return
// Collation_binary with CoercibilityIgnorable.
func ResolveCoercibilityExpressions(ctx *Context, flags CollationFlags, exprs ...Expression) (CollationID, byte) {
	if len(exprs) == 0 {
		return Collation_binary, CoercibilityIgnorable
	}
	collation, coercibility := GetCoercibility(ctx, exprs[0])
	for i := 1; i < len(exprs); i++ {
		nextCollation, nextCoercibility := GetCoercibility(ctx, exprs[i])
		collation, coercibility = ResolveCoercibility(
			collation, coercibility, nextCollation, nextCoercibility,
		)
	}
	if flags&CollationAllowNumericConv != 0 && coercibility == CoercibilityNumeric {
		return ctx.GetCollation(), CoercibilityCoercible
	}
	return collation, coercibility
}
