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

// CoercibilityName returns the name MySQL uses for |coercibility| in error
// messages, such as the operands listed by ER_CANT_AGGREGATE_2COLLATIONS.
func CoercibilityName(coercibility byte) string {
	switch coercibility {
	case CoercibilityExplicit:
		return "EXPLICIT"
	case CoercibilityNone:
		return "NONE"
	case CoercibilityImplicit:
		return "IMPLICIT"
	case CoercibilitySysConst:
		return "SYSTEM CONST"
	case CoercibilityCoercible:
		return "COERCIBLE"
	case CoercibilityNumeric:
		return "NUMERIC"
	case CoercibilityIgnorable:
		return "IGNORABLE"
	default:
		return "UNKNOWN"
	}
}

// ResolveCoercibility returns the dominant collation and coercibility
// between two operands according to coercibility rules.
//
// When coercibilities differ, the operand with lower coercibility
// (higher precedence) wins. When coercibilities match, binary
// character sets take precedent over non-binary character sets.
// A result of CoercibilityNone indicates that the operands have
// conflicting collations that cannot be aggregated. Callers that use the
// result to evaluate an operation should use
// ResolveCoercibilityForOperation, which reports the conflict as
// ErrCollationIllegalMix.
func ResolveCoercibility(leftCollation CollationID, leftCoercibility byte, rightCollation CollationID, rightCoercibility byte) (CollationID, byte) {
	collation, coercibility, _ := resolveCoercibility(leftCollation, leftCoercibility, rightCollation, rightCoercibility)
	return collation, coercibility
}

// ResolveCoercibilityForOperation returns the dominant collation and
// coercibility between two operands of the operation named |op|. When the
// operands have conflicting collations, it returns ErrCollationIllegalMix
// (MySQL error 1267, ER_CANT_AGGREGATE_2COLLATIONS) instead.
func ResolveCoercibilityForOperation(op string, leftCollation CollationID, leftCoercibility byte, rightCollation CollationID, rightCoercibility byte) (CollationID, byte, error) {
	collation, coercibility, conflict := resolveCoercibility(leftCollation, leftCoercibility, rightCollation, rightCoercibility)
	if conflict {
		return Collation_binary, CoercibilityNone, ErrCollationIllegalMix.New(
			leftCollation.Name(), CoercibilityName(leftCoercibility),
			rightCollation.Name(), CoercibilityName(rightCoercibility),
			op,
		)
	}
	return collation, coercibility, nil
}

// resolveCoercibility implements ResolveCoercibility and additionally reports
// whether the operands have conflicting collations.
func resolveCoercibility(leftCollation CollationID, leftCoercibility byte, rightCollation CollationID, rightCoercibility byte) (CollationID, byte, bool) {
	if leftCollation == Collation_Unspecified {
		return rightCollation, rightCoercibility, false
	} else if rightCollation == Collation_Unspecified {
		return leftCollation, leftCoercibility, false
	}

	// No aggregation needed, return the stronger derivation.
	if leftCollation == rightCollation {
		if leftCoercibility <= rightCoercibility {
			return leftCollation, leftCoercibility, false
		}
		return rightCollation, rightCoercibility, false
	}

	// With two EXPLICIT derivations, collations must be equal.
	if leftCoercibility == CoercibilityExplicit && rightCoercibility == CoercibilityExplicit {
		return Collation_binary, CoercibilityNone, true
	}

	leftCharset := leftCollation.CharacterSet()
	rightCharset := rightCollation.CharacterSet()

	if leftCharset != rightCharset {
		// With same or stronger strength, binary strings take precedence.
		if leftCharset == CharacterSet_binary && leftCoercibility <= rightCoercibility {
			return leftCollation, leftCoercibility, false
		} else if rightCharset == CharacterSet_binary && rightCoercibility <= leftCoercibility {
			return rightCollation, rightCoercibility, false
		}

		// TODO(#3828): Implement constant string charset conversion
		// (MY_COLL_ALLOW_COERCIBLE_CONV) during analyzer planning to
		// transcode literals into the target column charset once for
		// index lookups, rather than re-converting per row in Eval.
		if leftCoercibility < rightCoercibility && rightCoercibility >= CoercibilityCoercible {
			return leftCollation, leftCoercibility, false
		} else if rightCoercibility < leftCoercibility && leftCoercibility >= CoercibilityCoercible {
			return rightCollation, rightCoercibility, false
		}

		// TODO(#3827): Implement full charset superset conversion
		// (MY_COLL_ALLOW_SUPERSET_CONV). The current MaxLength check
		// is a heuristic.
		if leftCoercibility == rightCoercibility {
			if leftCharset.MaxLength() > 1 && rightCharset.MaxLength() == 1 {
				return leftCollation, leftCoercibility, false
			} else if rightCharset.MaxLength() > 1 && leftCharset.MaxLength() == 1 {
				return rightCollation, rightCoercibility, false
			}
		}

		// TODO(#3827): Once superset conversion is implemented, character
		// sets that remain incompatible here must raise
		// ER_CANT_AGGREGATE_2COLLATIONS instead of defaulting to
		// Collation_binary with CoercibilityNone.
		return Collation_binary, CoercibilityNone, false
	}

	// Same character sets, use collation with highest derivation strength
	if leftCoercibility < rightCoercibility {
		return leftCollation, leftCoercibility, false
	} else if rightCoercibility < leftCoercibility {
		return rightCollation, rightCoercibility, false
	}

	// Same character set and same derivation strength, different collations
	if leftCollation.IsBinary() != rightCollation.IsBinary() {
		if leftCollation.IsBinary() {
			return leftCollation, leftCoercibility, false
		}
		return rightCollation, rightCoercibility, false
	}

	binCol := leftCharset.BinaryCollation()
	if binCol == Collation_Unspecified {
		binCol = Collation_binary
	}
	// Both collations are binary or both are non-binary, so neither takes
	// precedence over the other.
	return binCol, CoercibilityNone, true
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
//
// A result of CoercibilityNone indicates that the expressions have
// conflicting collations that cannot be aggregated. Callers that use the
// result to evaluate an operation should use
// ResolveCoercibilityExpressionsForOperation, which reports the conflict as
// ErrCollationIllegalMix.
func ResolveCoercibilityExpressions(ctx *Context, flags CollationFlags, exprs ...Expression) (CollationID, byte) {
	collation, coercibility, _ := resolveCoercibilityExpressions(ctx, flags, "", exprs...)
	return collation, coercibility
}

// ResolveCoercibilityExpressionsForOperation returns the combined collation
// and coercibility across a slice of expressions |exprs| for the operation
// named |op|. When two of the expressions have conflicting collations, it
// returns ErrCollationIllegalMix (MySQL error 1267,
// ER_CANT_AGGREGATE_2COLLATIONS) instead.
func ResolveCoercibilityExpressionsForOperation(op string, ctx *Context, flags CollationFlags, exprs ...Expression) (CollationID, byte, error) {
	return resolveCoercibilityExpressions(ctx, flags, op, exprs...)
}

// resolveCoercibilityExpressions implements ResolveCoercibilityExpressions,
// reporting conflicts as errors when |op| is not empty.
func resolveCoercibilityExpressions(ctx *Context, flags CollationFlags, op string, exprs ...Expression) (CollationID, byte, error) {
	if len(exprs) == 0 {
		return Collation_binary, CoercibilityIgnorable, nil
	}
	collation, coercibility := GetCoercibility(ctx, exprs[0])
	for i := 1; i < len(exprs); i++ {
		nextCollation, nextCoercibility := GetCoercibility(ctx, exprs[i])
		if op == "" {
			collation, coercibility = ResolveCoercibility(
				collation, coercibility, nextCollation, nextCoercibility,
			)
		} else {
			var err error
			collation, coercibility, err = ResolveCoercibilityForOperation(
				op, collation, coercibility, nextCollation, nextCoercibility,
			)
			if err != nil {
				return Collation_binary, CoercibilityNone, err
			}
		}
	}
	if flags&CollationAllowNumericConv != 0 && coercibility == CoercibilityNumeric {
		return ctx.GetCollation(), CoercibilityCoercible, nil
	}
	return collation, coercibility, nil
}
