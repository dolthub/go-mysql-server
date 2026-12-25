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

package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"

	_ "github.com/go-sql-driver/mysql"
)

const (
	// extractChunkSize is the number of Unicode code points queried per
	// recursive CTE batch (one 65,536-code-point Unicode plane).
	//
	// Batching bounds cte_max_recursion_depth and per-query memory when
	// scanning all Unicode planes up to [unicode.MaxRune].
	extractChunkSize = 1 << 16

	// UTF-16 surrogate code points are not valid Unicode scalar values.
	surrogateLo = 0xD800
	surrogateHi = 0xDFFF

	// weightStringQuery scans a contiguous range of Unicode code points,
	// excluding UTF-16 surrogates, and returns each rune's collation weight
	// string. Charset and collation identifiers are interpolated with
	// fmt.Sprintf from hardcoded WeightMaps keys; range bounds are bound as
	// query parameters.
	weightStringQuery = `
WITH RECURSIVE seq(n) AS (
	SELECT ?
	UNION ALL
	SELECT n + 1 FROM seq WHERE n < ?
)
SELECT n, WEIGHT_STRING(CONVERT(CAST(UNHEX(LPAD(HEX(n), 8, '0')) AS CHAR CHARACTER SET utf32) USING %s) COLLATE %s)
FROM seq
WHERE n < ? OR n > ?`
)

var fallbackRangePattern = regexp.MustCompile(`(\} else if r >= (\d+) && r <= (\d+) \{\n\t\treturn )([^\n]+)`)

type fileUpdate struct {
	path    string
	content []byte
}

// extractUCAWeightTables connects to |dsn| with |ctx| and writes the binary
// weight tables in |tables| along with their *_ci.go fallback offsets from
// [WEIGHT_STRING] queries.
//
// [WEIGHT_STRING]: https://dev.mysql.com/doc/refman/8.4/en/string-functions.html#function_weight-string
func extractUCAWeightTables(ctx context.Context, dsn string, tables []string) error {
	conn, closeConn, err := openConn(ctx, dsn)
	if err != nil {
		return err
	}
	defer closeConn()

	if _, err := conn.ExecContext(ctx, fmt.Sprintf("SET cte_max_recursion_depth = %d", extractChunkSize)); err != nil {
		return fmt.Errorf("set cte_max_recursion_depth: %w", err)
	}

	for _, table := range tables {
		c := referenceCollation(table)
		tableWeights, allWeights, err := extractUCAWeights(ctx, conn, c, WeightMaps[table])
		if err != nil {
			return fmt.Errorf("extract %s: %w", c, err)
		}
		// Validate all *_ci.go fallback rewrites before writing the .bin file
		// so a failure never leaves .bin and *_ci.go out of sync on disk.
		updates, err := planFallbackOffsetUpdates("..", table, allWeights)
		if err != nil {
			return fmt.Errorf("plan fallback offsets for %s: %w", table, err)
		}
		OutputWeights(table, tableWeights)
		for _, u := range updates {
			if err := os.WriteFile(u.path, u.content, 0644); err != nil {
				return fmt.Errorf("write %s: %w", u.path, err)
			}
		}
		fmt.Printf("extracted %s (%d entries)\n", table, len(tableWeights))
	}
	return nil
}

// extractUCAWeights queries |conn| with |ctx| for UCA |collation| and returns
// the dense sort weights for runes in |keys| alongside the full code-point map.
//
// In UCA collations, ignorable runes have an empty weight string and receive
// weight 0, while distinct non-empty weight strings receive sequential positive
// weights.
func extractUCAWeights(ctx context.Context, conn *sql.Conn, collation string, keys map[rune]int32) (map[rune]int32, map[rune]int32, error) {
	charset, _ := GetCharacterSet(collation)
	rawByRune := make(map[rune]string, unicode.MaxRune)
	// Pre-seed "" so empty weight strings (ignorable runes) sort to rank 0.
	weightSet := map[string]struct{}{"": {}}

	query := fmt.Sprintf(weightStringQuery, charset, collation)

	for start := rune(0); start <= unicode.MaxRune; start += extractChunkSize {
		end := min(start+extractChunkSize-1, unicode.MaxRune)
		rows, err := conn.QueryContext(ctx, query, int(start), int(end), surrogateLo, surrogateHi)
		if err != nil {
			return nil, nil, fmt.Errorf("query range [%d, %d]: %w", start, end, err)
		}
		for rows.Next() {
			var cp int32
			var ws []byte
			if err := rows.Scan(&cp, &ws); err != nil {
				rows.Close()
				return nil, nil, fmt.Errorf("scan row: %w", err)
			}
			r := rune(cp)
			s := string(ws)
			weightSet[s] = struct{}{}
			rawByRune[r] = s
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, nil, fmt.Errorf("iterate range [%d, %d]: %w", start, end, err)
		}
		if err := rows.Close(); err != nil {
			return nil, nil, fmt.Errorf("close rows: %w", err)
		}
	}

	ranked := SortedMapKeys(weightSet)
	rankByRaw := make(map[string]int32, len(ranked))
	for i, raw := range ranked {
		rankByRaw[raw] = int32(i)
	}

	allWeights := make(map[rune]int32, len(rawByRune))
	for r, raw := range rawByRune {
		allWeights[r] = rankByRaw[raw]
	}

	tableWeights := make(map[rune]int32, len(keys))
	for r := range keys {
		w, ok := allWeights[r]
		if !ok {
			return nil, nil, fmt.Errorf("missing extracted weight for rune U+%04X", r)
		}
		tableWeights[r] = w
	}
	return tableWeights, allWeights, nil
}

// planFallbackOffsetUpdates computes updated contents for every *_ci.go file
// under |dir| that references |table| so its fallback range expressions match
// |allWeights|.
func planFallbackOffsetUpdates(dir, table string, allWeights map[rune]int32) ([]fileUpdate, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*_ci.go"))
	if err != nil {
		return nil, err
	}
	slices.Sort(paths)
	ref := table + "()"

	matched := 0
	var updates []fileUpdate
	for _, path := range paths {
		srcBytes, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		src := string(srcBytes)
		if !strings.Contains(src, ref) {
			continue
		}
		matched++

		var matchErr error
		updated := fallbackRangePattern.ReplaceAllStringFunc(src, func(match string) string {
			if matchErr != nil {
				return match
			}
			parts := fallbackRangePattern.FindStringSubmatch(match)
			lo, err := strconv.Atoi(parts[2])
			if err != nil {
				matchErr = err
				return match
			}
			hi, err := strconv.Atoi(parts[3])
			if err != nil {
				matchErr = err
				return match
			}
			expr, err := fallbackRangeExpr(rune(lo), rune(hi), allWeights)
			if err != nil {
				matchErr = fmt.Errorf("%s: %w", filepath.Base(path), err)
				return match
			}
			return parts[1] + expr
		})
		if matchErr != nil {
			return nil, matchErr
		}
		if updated != src {
			updates = append(updates, fileUpdate{path: path, content: []byte(updated)})
		}
	}
	if matched == 0 {
		return nil, fmt.Errorf("no *_ci.go files reference %s", table)
	}
	return updates, nil
}

// fallbackRangeExpr returns the constant or linear Go return expression for
// every valid rune in [|lo|, |hi|] according to |allWeights|.
func fallbackRangeExpr(lo, hi rune, allWeights map[rune]int32) (string, error) {
	firstWeight, ok := allWeights[lo]
	if !ok {
		return "", fmt.Errorf("missing weight for range start U+%04X", lo)
	}
	delta := firstWeight - lo
	isConst := true
	isLinear := true
	for r := lo + 1; r <= hi; r++ {
		if r >= surrogateLo && r <= surrogateHi {
			continue
		}
		w, ok := allWeights[r]
		if !ok {
			return "", fmt.Errorf("missing weight for U+%04X in range [%d, %d]", r, lo, hi)
		}
		if w != firstWeight {
			isConst = false
		}
		if w-r != delta {
			isLinear = false
		}
		if !isConst && !isLinear {
			return "", fmt.Errorf("range [%d, %d] is neither constant nor linear at U+%04X", lo, hi, r)
		}
	}
	if isConst {
		return strconv.FormatInt(int64(firstWeight), 10), nil
	}
	switch {
	case delta > 0:
		return fmt.Sprintf("r + %d", delta), nil
	case delta < 0:
		return fmt.Sprintf("r - %d", -delta), nil
	default:
		return "r", nil
	}
}

// referenceCollation returns the reference collation for binary |table|, or ""
// for UCA 9.0.0 tables.
//
// Checked-in UCA 9.0.0 maps already assign weight 0 to ignorable code points,
// so only UCA 4.0.0 and 5.2.0 tables are extracted from a reference server.
func referenceCollation(table string) string {
	if strings.Contains(table, "_0900_") {
		return ""
	}
	return strings.Replace(strings.TrimSuffix(table, "_Weights"), "common_utf_", "utf8mb4_", 1)
}

// openConn opens |dsn|, verifies connectivity with |ctx|, and returns a single
// dedicated connection alongside a cleanup function.
func openConn(ctx context.Context, dsn string) (*sql.Conn, func() error, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, nil, fmt.Errorf("open database: %w", err)
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, nil, fmt.Errorf("ping database: %w", err)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return nil, nil, fmt.Errorf("acquire connection: %w", err)
	}
	cleanup := func() error {
		connErr := conn.Close()
		dbErr := db.Close()
		if connErr != nil {
			return connErr
		}
		return dbErr
	}
	return conn, cleanup, nil
}
