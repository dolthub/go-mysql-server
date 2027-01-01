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
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

func TestPatternToRegex(t *testing.T) {
	testCases := []struct {
		in, out string
	}{
		{`__`, `(?s)^..$`},
		{`_%_`, `(?s)^..*.$`},
		{`%_`, `(?s)^.*.$`},
		{`_%`, `(?s)^..*$`},
		{`a_b`, `(?s)^a.b$`},
		{`a%b`, `(?s)^a.*b$`},
		{`a.%b`, `(?s)^a\..*b$`},
		{`a\%b`, `(?s)^a%b$`},
		{`a\_b`, `(?s)^a_b$`},
		{`a\\b`, `(?s)^a\\b$`},
		{`a\\\_b`, `(?s)^a\\_b$`},
		{`(ab)`, `(?s)^\(ab\)$`},
		{`$`, `(?s)^\$$`},
		{`$$`, `(?s)^\$\$$`},
	}

	for _, tt := range testCases {
		t.Run(tt.in, func(t *testing.T) {
			require.Equal(t, tt.out, patternToGoRegex(tt.in))
		})
	}
}

func TestCustomPatternToRegex(t *testing.T) {
	testCases := []struct {
		in, out, escape string
	}{
		{`a%`, `(?s)^%$`, `a`},
		{`a_`, `(?s)^_$`, `a`},
		{`\_`, `(?s)^_$`, `a`},
		{`\_`, `(?s)^_$`, `\`},
		{`a%a%`, `(?s)^%%$`, `a`},
		{`a%a_`, `(?s)^%_$`, `a`},
		{`$%`, `(?s)^%$`, `$`},
		{`$%$%`, `(?s)^%%$`, `$`},
		{`$$`, `(?s)^\$$`, `$`},
		{`$\`, `(?s)^\\$`, `$`},
		{`\$`, `(?s)^\$$`, `$`},
	}

	for _, tt := range testCases {
		t.Run(tt.in, func(t *testing.T) {
			require.Equal(t, tt.out, patternToGoRegexWithEscape(tt.in, tt.escape))
		})
	}
}

func TestLike(t *testing.T) {
	testCases := []struct {
		pattern, value string
		escape         any
		ok             bool
		collation      sql.CollationID
	}{
		{"a__", "abc", "", true, sql.Collation_Default},
		{"a__", "abcd", "", false, sql.Collation_Default},
		{"ab\\_", "ab_", "", false, sql.Collation_Default},
		{"a%b", "acdkeflskjfdklb", "", true, sql.Collation_Default},
		{"a%b", "ab", "", true, sql.Collation_Default},
		{"a%b", "a", "", false, sql.Collation_Default},
		{"a_b", "ab", "", false, sql.Collation_Default},
		{"aa:%", "aa:bb:cc:dd:ee:ff", "", true, sql.Collation_Default},
		{"aa:%", "AA:BB:CC:DD:EE:FF", "", false, sql.Collation_Default},
		{"aa:%", "AA:BB:CC:DD:EE:FF", "", true, sql.Collation_utf8mb4_0900_ai_ci},
		{"a_%_b%_%c", "AaAbCc", "", true, sql.Collation_utf8mb4_0900_ai_ci},
		{"a_%_b%_%c", "AaAbBcCbCc", "", true, sql.Collation_utf8mb4_0900_ai_ci},
		{"a_%_b%_%c", "AbbbbC", "", true, sql.Collation_utf8mb4_0900_ai_ci},
		{"a_%_n%_%z", "aBcDeFgHiJkLmNoPqRsTuVwXyZ", "", true, sql.Collation_utf8mb4_0900_ai_ci},
		{`a\%b`, "acb", nil, false, sql.Collation_Default},
		{`a\%b`, "a%b", nil, true, sql.Collation_Default},
		{`a\%b`, "A%B", nil, false, sql.Collation_Default},
		{`a\%b`, "A%B", nil, true, sql.Collation_utf8mb4_0900_ai_ci},
		{"a$%b", "acb", "$", false, sql.Collation_Default},
		{"a$%b", "a%b", "$", true, sql.Collation_Default},
		{"a$%b", "A%B", "$", false, sql.Collation_Default},
		{"a$%b", "A%B", "$", true, sql.Collation_utf8mb4_0900_ai_ci},
		{`a`, "a", "", true, sql.Collation_Default},
		{`ab`, "a", "", false, sql.Collation_Default},
		{`a\b`, "a", "", false, sql.Collation_Default},
		{`a\\b`, "a", "", false, sql.Collation_Default},
		{`a\\\b`, "a", "", false, sql.Collation_Default},
		{`a`, "a", "", true, sql.Collation_utf8mb4_0900_ai_ci},
		{`ab`, "a", "", false, sql.Collation_utf8mb4_0900_ai_ci},
		{`a\b`, "a", "", false, sql.Collation_utf8mb4_0900_ai_ci},
		{`a\\b`, "a", "", false, sql.Collation_utf8mb4_0900_ai_ci},
		{`a\\\b`, "a", "", false, sql.Collation_utf8mb4_0900_ai_ci},
		{`A%%%%`, "abc", "", true, sql.Collation_utf8mb4_0900_ai_ci},
		{`A%%%%bc`, "abc", "", true, sql.Collation_utf8mb4_0900_ai_ci},
		// See https://github.com/dolthub/dolt/issues/11088
		{string(utf8.RuneError), string(utf8.RuneError), "", true, sql.Collation_utf8mb4_0900_ai_ci}, // U+FFFD, 0xEFBFBD
		{"%", string(utf8.RuneError), "", true, sql.Collation_utf8mb4_0900_ai_ci},
		{"_", string(utf8.RuneError), "", true, sql.Collation_utf8mb4_0900_ai_ci},
	}

	for _, tt := range testCases {
		t.Run(fmt.Sprintf("%q LIKE %q", tt.value, tt.pattern), func(t *testing.T) {
			var escape sql.Expression
			if tt.escape != nil {
				escape = NewLiteral(tt.escape.(string), types.LongText)
			}
			f := NewLike(
				NewGetField(0, types.CreateText(tt.collation), "", false),
				NewGetField(1, types.CreateText(tt.collation), "", false),
				escape,
			)
			value, err := f.Eval(sql.NewEmptyContext(), sql.NewRow(
				tt.value,
				tt.pattern,
			))
			require.NoError(t, err)
			require.Equal(t, tt.ok, value)
		})
	}
}

func TestLikeLiteralPrefix(t *testing.T) {
	// See https://github.com/dolthub/go-mysql-server/issues/3943
	tests := []struct {
		name           string
		pattern        string
		escape         string
		expectedPrefix string
		kind           LikePatternKind
	}{
		{name: "literal", pattern: "abc", expectedPrefix: "abc", kind: LikeLiteral},
		{name: "literal prefix", pattern: "abc%", expectedPrefix: "abc", kind: LikePrefix},
		{name: "single wildcard", pattern: "%", kind: LikeAny},
		{name: "repeated wildcards", pattern: "%%%", kind: LikeAny},
		{name: "escaped wildcard", pattern: `\%`, expectedPrefix: "%", kind: LikeLiteral},
		{name: "escaped wildcard with trailing wildcard", pattern: `\%%`, expectedPrefix: "%", kind: LikePrefix},
		{name: "wildcard before literal", pattern: "%abc"},
		{name: "wildcards around literal", pattern: "%a%"},
		{name: "single character wildcard", pattern: "_"},
		{name: "mixed wildcards", pattern: "%_"},
		{name: "explicit escape", pattern: "%%%", escape: "$"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var escape sql.Expression
			if tt.escape != "" {
				escape = NewLiteral(tt.escape, types.LongText)
			}
			like := NewLike(
				NewGetField(0, types.Text, "s", true),
				NewLiteral(tt.pattern, types.LongText),
				escape,
			).(*Like)

			prefix, kind := like.LiteralPrefix(sql.NewEmptyContext())
			require.Equal(t, tt.expectedPrefix, prefix)
			require.Equal(t, tt.kind, kind)
		})
	}
}

func TestBinaryLike(t *testing.T) {
	for _, c := range []sql.CollationID{sql.Collation_utf8mb4_bin, sql.Collation_utf8mb4_0900_bin} {
		for _, tc := range []struct {
			pattern, input string
			want           bool
		}{
			{"ab%bc", "abc", false},
			{"ab%bc", "abbc", true},
			{"%ab%ab%", "aba", false},
			{"%ab%ab%", "abab", true},
			{"%a%%b%c", "abbbc", true},
			{"a%b", "ab ", false},
			{"%é%", "café", true},
			{"%é%", "CAFE", false},
			{"%�%", "a�b", true},
			{"%a%", "a\xff", false},
			{"%a%", "\xffa", false},
			{"%_b", "日b", true},
			{"%_b", "b", false},
			{"%!%%!_", "a%b_", true},
			{"%!", "end!", true},
			{"%%", "", true},
		} {
			m, err := ConstructLikeMatcher(c, tc.pattern, '!')
			require.NoError(t, err)
			require.Equal(t, tc.want, m.Match(tc.input), "%q LIKE %q (%v)", tc.input, tc.pattern, c)
		}
	}
	m, err := ConstructLikeMatcher(sql.Collation_utf8mb4_0900_ai_ci, "%e%", '!')
	require.NoError(t, err)
	require.True(t, m.Match("É"))
}

func BenchmarkLikeSearch(b *testing.B) {
	for _, size := range []struct {
		name string
		n    int
	}{{"short", 2}, {"long", 192}} {
		text := strings.Repeat("café blue cotton shirt ", size.n)
		rows := []string{"new linen " + text + "sale", "new " + text + "linen sale", "new " + text + "sold"}
		for _, tc := range []struct {
			name, pattern string
			collation     sql.CollationID
		}{
			{"contains", "%linen%", sql.Collation_utf8mb4_0900_bin},
			{"ordered", "%linen%sale%", sql.Collation_utf8mb4_0900_bin},
			{"anchored", "new%sale", sql.Collation_utf8mb4_bin},
			{"singleRune", "%lin_n%", sql.Collation_utf8mb4_bin},
			{"folded", "%LINEN%", sql.Collation_utf8mb4_0900_ai_ci},
		} {
			b.Run(size.name+"/"+tc.name, func(b *testing.B) {
				m, err := ConstructLikeMatcher(tc.collation, tc.pattern, '\\')
				require.NoError(b, err)
				for i, row := range rows {
					require.Equal(b, i != 2, m.Match(row))
				}
				i := 0
				for b.Loop() {
					m.Match(rows[i%len(rows)])
					i++
				}
			})
		}
		b.Run(size.name+"/changing", func(b *testing.B) {
			patterns := []string{"%linen%", "new%sale", "%linen%sale%"}
			i := 0
			for b.Loop() {
				m, err := ConstructLikeMatcher(sql.Collation_utf8mb4_bin, patterns[i%len(patterns)], '\\')
				if err != nil {
					b.Fatal(err)
				}
				m.Match(rows[i%len(rows)])
				i++
			}
		})
	}
}
