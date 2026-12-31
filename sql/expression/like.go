// Copyright 2020-2021 Dolthub, Inc.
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

package expression

import (
	"bytes"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/dolthub/vitess/go/mysql"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

const (
	likeWildcardMany     = '%'
	likeWildcardOne      = '_'
	likeDefaultEscape    = '\\'
	likePatternMetaChars = `\%_`
)

// LikePatternKind is the kind of pattern in a LIKE comparison, as [Like.LiteralPrefix] reports it.
type LikePatternKind int

const (
	// LikeOther is an unclassified pattern, such as a nonliteral or empty string,
	// or wildcards before the end such as %a or a_b.
	LikeOther LikePatternKind = iota
	// LikeLiteral is a pattern without wildcard characters, such as abc or the escaped a\%c.
	LikeLiteral
	// LikePrefix is a literal prefix followed by a single %, such as abc%.
	LikePrefix
	// LikeAny is a pattern of only % wildcards, such as %%, which matches any string.
	LikeAny
)

// Like performs pattern matching against two strings.
type Like struct {
	BinaryExpressionStub
	Escape sql.Expression
	pool   *sync.Pool
	once   sync.Once
	cached bool
}

var _ sql.Expression = (*Like)(nil)
var _ sql.CollationCoercible = (*Like)(nil)

type likeMatcherErrTuple struct {
	err     error
	matcher LikeMatcher
}

// NewLike creates a new LIKE expression.
func NewLike(left, right, escape sql.Expression) sql.Expression {
	var cached = true
	sql.Inspect(nil /*ctx isn't used here*/, right, func(_ *sql.Context, e sql.Expression) bool {
		if _, ok := e.(*GetField); ok {
			cached = false
		}
		return true
	})

	return &Like{
		BinaryExpressionStub: BinaryExpressionStub{left, right},
		Escape:               escape,
		pool:                 nil,
		once:                 sync.Once{},
		cached:               cached,
	}
}

// Type implements the sql.Expression interface.
func (l *Like) Type(ctx *sql.Context) sql.Type { return types.Boolean }

// CollationCoercibility implements the interface sql.CollationCoercible.
func (l *Like) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	leftCollation, leftCoercibility := sql.GetCoercibility(ctx, l.LeftChild)
	rightCollation, rightCoercibility := sql.GetCoercibility(ctx, l.RightChild)
	return sql.ResolveCoercibility(leftCollation, leftCoercibility, rightCollation, rightCoercibility)
}

// Eval implements the sql.Expression interface.
func (l *Like) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	span, ctx := ctx.Span("expression.Like")
	defer span.End()

	left, err := l.LeftChild.Eval(ctx, row)
	if err != nil || left == nil {
		return nil, err
	}
	left, err = sql.UnwrapAny(ctx, left)
	if err != nil {
		return nil, err
	}
	if _, ok := left.(string); !ok {
		// Use type-aware conversion for enum types
		leftStr, _, err := types.ConvertToCollatedString(ctx, left, l.Left().Type(ctx))
		if err != nil {
			return nil, err
		}
		left = leftStr
	}

	var lm LikeMatcher
	right, escape, err := l.evalRight(ctx, row)
	if err != nil {
		return nil, err
	}
	if right == nil {
		return nil, nil
	}
	var tpl likeMatcherErrTuple
	if !l.cached {
		// for non-cached regex every time create a new matcher
		collation, _ := l.CollationCoercibility(ctx)
		lm, err = ConstructLikeMatcher(collation, *right, escape)
	} else {
		l.once.Do(func() {
			l.pool = &sync.Pool{
				New: func() interface{} {
					collation, _ := l.CollationCoercibility(ctx)
					m, e := ConstructLikeMatcher(collation, *right, escape)
					return likeMatcherErrTuple{matcher: m, err: e}
				},
			}
		})
		tpl = l.pool.Get().(likeMatcherErrTuple)
		lm, err = tpl.matcher, tpl.err
	}
	if err != nil {
		if sql.ErrCharSetInvalidString.Is(err) {
			// MySQL returns no match and issues warning 1300 instead of an error.
			if l.cached {
				l.pool.Put(tpl)
			}
			ctx.Warn(mysql.ERInvalidCharacterString, "%s", err.Error())
			return nil, nil
		}
		return nil, err
	}

	ok := lm.Match(left.(string))
	if l.cached {
		l.pool.Put(likeMatcherErrTuple{matcher: lm})
	}
	return ok, nil
}

func (l *Like) evalRight(ctx *sql.Context, row sql.Row) (right *string, escape rune, err error) {
	rightVal, err := l.RightChild.Eval(ctx, row)
	if err != nil || rightVal == nil {
		return nil, 0, err
	}
	rightVal, err = sql.UnwrapAny(ctx, rightVal)
	if err != nil {
		return nil, 0, err
	}
	var rightStr string
	var ok bool
	if rightStr, ok = rightVal.(string); !ok {
		// Use type-aware conversion for enum types
		rightStr, _, err = types.ConvertToCollatedString(ctx, rightVal, l.Right().Type(ctx))
		if err != nil {
			return nil, 0, err
		}
	}
	right = &rightStr

	escape = likeDefaultEscape
	if l.Escape != nil {
		var escapeVal any
		escapeVal, err = l.Escape.Eval(ctx, row)
		if err != nil {
			return nil, 0, err
		}
		if escapeVal != nil {
			var escapeStr string
			if escapeStr, ok = escapeVal.(string); !ok {
				escapeVal, _, err = types.LongText.Convert(ctx, escapeVal)
				if err != nil {
					return nil, 0, err
				}
				escapeStr = escapeVal.(string)
			}
			switch utf8.RuneCountInString(escapeStr) {
			case 0:
				// an empty string escape character means escape the NUL character (\0)
				escape = 0
			case 1:
				escape = []rune(escapeStr)[0]
			default:
				return nil, 0, sql.ErrInvalidArgument.New("ESCAPE")
			}
		}
	}

	return right, escape, nil
}

func (l *Like) String() string {
	if l.Escape != nil {
		return fmt.Sprintf("%s LIKE %s ESCAPE %s", l.LeftChild, l.RightChild, l.Escape)
	}
	return fmt.Sprintf("%s LIKE %s", l.LeftChild, l.RightChild)
}

// LiteralPrefix returns the pattern's literal prefix and kind. For LikeLiteral,
// prefix is the whole literal; for LikePrefix, it is the literal part before %.
// Other kinds return an empty prefix. A custom ESCAPE clause is honored: the
// escape character is the one rune of the ESCAPE expression, or NUL when that
// expression evaluates to the empty string, matching evalRight. A pattern whose
// ESCAPE expression cannot be resolved to a single character is LikeOther.
func (l *Like) LiteralPrefix(
	ctx *sql.Context,
) (prefix string, kind LikePatternKind) {
	r, isLit := l.RightChild.(*Literal)
	if !isLit || r.Value() == nil {
		return "", LikeOther
	}
	pattern, isStr := r.Value().(string)
	if !isStr || len(pattern) == 0 {
		return "", LikeOther
	}
	escape := likeDefaultEscape
	if l.Escape != nil {
		var ok bool
		escape, ok = literalEscape(l.Escape)
		if !ok {
			return "", LikeOther
		}
	}
	// A custom escape replaces the default backslash, so the fast paths below are
	// only sound when the pattern contains no custom escape character.
	usesCustomEscape := escape != likeDefaultEscape && strings.ContainsRune(pattern, escape)
	if !usesCustomEscape {
		if strings.Trim(pattern, "%") == "" {
			return "", LikeAny
		}
		idx := strings.IndexAny(pattern, likePatternMetaChars)
		if idx == -1 {
			return pattern, LikeLiteral
		}
		if idx == len(pattern)-1 && pattern[idx] == likeWildcardMany {
			return pattern[:idx], LikePrefix
		}
	}
	var b strings.Builder
	b.Grow(len(pattern))
	escaped := false
	for i := 0; i < len(pattern); {
		r, size := utf8.DecodeRuneInString(pattern[i:])
		i += size

		switch {
		case escaped:
			escaped = false
			b.WriteRune(r)
		case r == escape:
			escaped = true
		case r == likeWildcardOne:
			return "", LikeOther
		case r == likeWildcardMany:
			if i == len(pattern) && b.Len() > 0 {
				return b.String(), LikePrefix
			}
			return "", LikeOther
		default:
			b.WriteRune(r)
		}
	}
	if escaped {
		b.WriteRune(escape)
	}
	return b.String(), LikeLiteral
}

// literalEscape returns the escape rune an ESCAPE expression stands for. It mirrors
// evalRight: a literal string of one rune, or of zero runes for the NUL escape. It
// reports false when the expression is not a literal or has an invalid length, in
// which case the pattern cannot be classified.
func literalEscape(e sql.Expression) (rune, bool) {
	lit, isLit := e.(*Literal)
	if !isLit || lit.Value() == nil {
		return 0, false
	}
	switch v := lit.Value().(type) {
	case string:
		switch utf8.RuneCountInString(v) {
		case 0:
			return 0, true
		case 1:
			r, _ := utf8.DecodeRuneInString(v)
			return r, true
		}
		return 0, false
	default:
		// Non-string escapes are converted as text during evaluation; leave such
		// patterns unclassified rather than reimplementing the conversion here.
		return 0, false
	}
}

// WithChildren implements the Expression interface.
func (l *Like) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 2 {
		return nil, sql.ErrInvalidChildrenNumber.New(l, len(children), 2)
	}
	return NewLike(children[0], children[1], l.Escape), nil
}

func patternToGoRegex(pattern string) string {
	var buf bytes.Buffer
	buf.WriteString("(?s)")
	buf.WriteRune('^')
	var escaped bool
	for _, r := range strings.Replace(regexp.QuoteMeta(pattern), `\\`, `\`, -1) {
		switch r {
		case '_':
			if escaped {
				buf.WriteRune(r)
			} else {
				buf.WriteRune('.')
			}
		case '%':
			if escaped {
				buf.WriteRune(r)
			} else {
				buf.WriteString(".*")
			}
		case '\\':
			if escaped {
				buf.WriteString(`\\`)
			} else {
				escaped = true
				continue
			}
		default:
			if escaped {
				buf.WriteString(`\`)
			}
			buf.WriteRune(r)
		}

		if escaped {
			escaped = false
		}
	}

	buf.WriteRune('$')
	return buf.String()
}

func patternToGoRegexWithEscape(pattern, escape string) string {
	var buf bytes.Buffer
	buf.WriteString("(?s)")
	buf.WriteRune('^')
	var escaped bool

	for _, r := range strings.Replace(strings.Replace(regexp.QuoteMeta(pattern), `\\`, `\`, -1), regexp.QuoteMeta(escape), escape, -1) {
		switch r {
		case rune(escape[0]):
			if escaped {
				buf.WriteString(regexp.QuoteMeta(escape))
			} else {
				escaped = true
				continue
			}
		case '_':
			if escaped {
				buf.WriteRune(r)
			} else {
				buf.WriteRune('.')
			}
		case '%':
			if escaped {
				buf.WriteRune(r)
			} else {
				buf.WriteString(".*")
			}
		case '\\':
			if escaped {
				buf.WriteString(`\\`)
			} else {
				escaped = true
				continue
			}
		default:
			if escaped {
				buf.WriteString(`\`)
			}
			buf.WriteRune(r)
		}

		if escaped {
			escaped = false
		}
	}

	buf.WriteRune('$')
	return buf.String()
}

// LikeMatcher is a collation-supported matcher for LIKE expressions.
type LikeMatcher struct {
	nodes     []likeMatcherNode
	collation sql.CollationID
	escape    rune
}

// ConstructLikeMatcher returns a new LikeMatcher.
func ConstructLikeMatcher(collation sql.CollationID, pattern string, escape rune) (LikeMatcher, error) {
	charsetEncoder := collation.CharacterSet().Encoder()
	sorter := collation.Sorter()
	matcher := LikeMatcher{nil, collation, escape}
	for i := 0; i < len(pattern); {
		nextRune, advance := charsetEncoder.NextRune(pattern[i:])
		// NextRune only pairs utf8.RuneError with an advance of one byte or fewer for a
		// genuinely malformed sequence. The replacement character U+FFFD is valid and
		// decodes to three bytes, so it must not be rejected here.
		if nextRune == utf8.RuneError && advance <= 1 {
			return LikeMatcher{}, sql.ErrCharSetInvalidString.New(collation.CharacterSet().Name(), pattern)
		}
		i += advance

		switch nextRune {
		case '_': // Matches any single character
			matcher.nodes = append(matcher.nodes, likeMatcherRune{'_', -1})
		case '%': // Matches any sequence of characters, including the empty sequence
			matcher.nodes = append(matcher.nodes, likeMatcherAny{})
		case escape: // States that the next character should be taken literally
			if i >= len(pattern) {
				// A trailing escape character is matched literally.
				matcher.nodes = append(matcher.nodes, likeMatcherRune{escape, sorter(escape)})
				break
			}
			nextRune, advance = charsetEncoder.NextRune(pattern[i:])
			if nextRune == utf8.RuneError && advance <= 1 {
				return LikeMatcher{}, sql.ErrCharSetInvalidString.New(collation.CharacterSet().Name(), pattern)
			}
			i += advance
			matcher.nodes = append(matcher.nodes, likeMatcherRune{nextRune, sorter(nextRune)})
		default: // A regular character that we'll match against
			matcher.nodes = append(matcher.nodes, likeMatcherRune{nextRune, sorter(nextRune)})
		}
	}
	return matcher, nil
}

// Match returns whether the given string conforms to the nodes contained in this matcher.
func (l LikeMatcher) Match(s string) bool {
	if len(l.nodes) == 0 {
		if len(s) == 0 {
			return true
		}
		return false
	}

	charsetEncoder := l.collation.CharacterSet().Encoder()
	stringIndex := 0
	nodeIndex := 0
	nodeNextIndex := make([]int, 0, len(l.nodes))
	for {
		// If both indexes equal their lengths, we've fully matched the string with all nodes
		if stringIndex == len(s) && nodeIndex == len(l.nodes) {
			return true
		}
		// If all nodes have found a match but we still have runes left in the string, we backtrack to allow earlier
		// nodes to match more runes. If we're unable to backtrack, then the string does not match.
		if stringIndex < len(s) && nodeIndex == len(l.nodes) {
			var matched bool
			matched, nodeIndex = l.backtrack(s, nodeIndex-1, nodeNextIndex)
			if !matched {
				return false
			}
			nodeNextIndex = nodeNextIndex[:nodeIndex]
			stringIndex = nodeNextIndex[nodeIndex-1]
			continue
		}
		// If all runes have found a match but we still have nodes left in the matcher, we check if the remaining nodes
		// are all "any sequence" nodes. If they're not, then the string is too short and does not match.
		if stringIndex == len(s) && nodeIndex < len(l.nodes) {
			for ; nodeIndex < len(l.nodes); nodeIndex++ {
				if _, ok := l.nodes[nodeIndex].(likeMatcherAny); !ok {
					return false
				}
			}
			return true
		}

		nextRune, advance := charsetEncoder.NextRune(s[stringIndex:])
		if nextRune == utf8.RuneError && advance <= 1 {
			return false
		}
		matched, consumed := l.nodes[nodeIndex].Match(l.collation, nextRune)
		if consumed {
			stringIndex += advance
		}
		if matched {
			nodeNextIndex = append(nodeNextIndex, stringIndex)
			nodeIndex++
		} else {
			// If we didn't match on this rune, we backtrack to allow earlier nodes to match more runes
			matched, nodeIndex = l.backtrack(s, nodeIndex, nodeNextIndex)
			if !matched {
				return false
			}
			nodeNextIndex = nodeNextIndex[:nodeIndex]
			stringIndex = nodeNextIndex[nodeIndex-1]
			continue
		}
	}
}

// String returns the string form of this LIKE expression. If an Escape character was provided, it is used instead of
// the default.
func (l LikeMatcher) String() string {
	sb := strings.Builder{}
	for _, node := range l.nodes {
		switch node := node.(type) {
		case likeMatcherRune:
			if node.original == '%' {
				sb.WriteRune(l.escape)
				sb.WriteRune('%')
			} else if node.original == '_' {
				if node.sortOrder != -1 {
					sb.WriteRune(l.escape)
				}
				sb.WriteRune('_')
			} else {
				sb.WriteRune(node.original)
			}
		case likeMatcherAny:
			sb.WriteRune('%')
		}
	}
	return sb.String()
}

// backtrack unwinds the stack until we can find a node that can match the next rune compared to the rune that it last
// matched against. The returned node index is the index to use for the next match.
func (l LikeMatcher) backtrack(s string, nodeIndex int, nodeNextIndex []int) (matched bool, newNodeIndex int) {
	charsetEncoder := l.collation.CharacterSet().Encoder()
	// If the slice doesn't contain an entry for the node, then that node was never matched (and therefore we can't
	// backtrack over it).
	if nodeIndex >= len(nodeNextIndex) {
		nodeIndex = len(nodeNextIndex) - 1
	}
	for ; nodeIndex >= 0; nodeIndex-- {
		stringIndex := nodeNextIndex[nodeIndex]
		nextRune, advance := charsetEncoder.NextRune(s[stringIndex:])
		if nextRune == utf8.RuneError && advance <= 1 {
			return false, 0
		}
		if l.nodes[nodeIndex].MatchNext(l.collation, nextRune) {
			nodeNextIndex[nodeIndex] = stringIndex + advance
			return true, nodeIndex + 1
		}
	}
	// We exhausted all nodes, no nodes may match further
	return false, 0
}

// likeMatcherNode handles the match characteristics for a particular character from the pattern.
type likeMatcherNode interface {
	// Match returns whether the given rune is matched on the initial match, and also whether this rune is consumed. If
	// not consumed, the same rune will be given to the next node. It is assumed that consuming a rune always matches
	// the rune.
	Match(collation sql.CollationID, r rune) (matched bool, consumed bool)
	// MatchNext returns whether the given rune is matched on a subsequent match. Only the first match may optionally
	// consume a rune, all subsequent matches will consume the rune.
	MatchNext(collation sql.CollationID, r rune) bool
}

// likeMatcherRune matches exactly one rune. If the sort order is negative, then this matches any rune (but still only
// a single rune).
type likeMatcherRune struct {
	original  rune
	sortOrder int32
}

var _ likeMatcherNode = likeMatcherRune{}

// Match implements the interface likeMatcherNode.
func (l likeMatcherRune) Match(collation sql.CollationID, r rune) (matched bool, consumed bool) {
	if l.sortOrder < 0 || collation.Sorter()(r) == l.sortOrder {
		return true, true
	}
	return false, false
}

// MatchNext implements the interface likeMatcherNode. As this only matches a single rune, all subsequent matches will
// fail.
func (l likeMatcherRune) MatchNext(collation sql.CollationID, r rune) bool {
	return false
}

// likeMatcherAny matches any sequence of characters, including the empty sequence.
type likeMatcherAny struct{}

var _ likeMatcherNode = likeMatcherAny{}

// Match implements the interface likeMatcherNode. This node is a reluctant matcher, meaning it attempts to match as few
// runes as possible. As this will always match the empty sequence first, we'll return true on the match, but will not
// consume the given rune.
func (l likeMatcherAny) Match(collation sql.CollationID, r rune) (matched bool, consumed bool) {
	return true, false
}

// MatchNext implements the interface likeMatcherNode.
func (l likeMatcherAny) MatchNext(collation sql.CollationID, r rune) bool {
	return true
}
