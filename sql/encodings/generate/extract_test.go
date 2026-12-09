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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPlanFallbackOffsetUpdates(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/12342
	t.Parallel()

	const targetOrig = `package encodings

func Utf8mb4_test_ci_RuneWeight(r rune) int32 {
	weight, ok := common_utf_test_ci_Weights()[r]
	if ok {
		return weight
	} else if r >= 10 && r <= 12 {
		return r + 5
	} else if r >= 20 && r <= 22 {
		return r - 5
	} else if r >= 30 && r <= 32 {
		return r + 1
	} else if r >= 40 && r <= 42 {
		return 99
	} else {
		return 2147483647
	}
}
`
	const otherOrig = `package encodings

func Utf8mb4_other_ci_RuneWeight(r rune) int32 {
	weight, ok := common_utf_other_ci_Weights()[r]
	if ok {
		return weight
	} else if r >= 10 && r <= 12 {
		return r + 5
	} else {
		return 2147483647
	}
}
`
	baseWeights := func() map[rune]int32 {
		return map[rune]int32{
			10: 16, 11: 17, 12: 18,
			20: 16, 21: 17, 22: 18,
			30: 30, 31: 31, 32: 32,
			40: 100, 41: 100, 42: 100,
		}
	}

	t.Run("rewrites linear and constant ranges", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		targetPath := filepath.Join(dir, "utf8mb4_test_ci.go")
		require.NoError(t, os.WriteFile(targetPath, []byte(targetOrig), 0644))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "utf8mb4_other_ci.go"), []byte(otherOrig), 0644))

		updates, err := planFallbackOffsetUpdates(dir, "common_utf_test_ci_Weights", baseWeights())
		require.NoError(t, err)
		require.Len(t, updates, 1)
		require.Equal(t, targetPath, updates[0].path)

		const want = `package encodings

func Utf8mb4_test_ci_RuneWeight(r rune) int32 {
	weight, ok := common_utf_test_ci_Weights()[r]
	if ok {
		return weight
	} else if r >= 10 && r <= 12 {
		return r + 6
	} else if r >= 20 && r <= 22 {
		return r - 4
	} else if r >= 30 && r <= 32 {
		return r
	} else if r >= 40 && r <= 42 {
		return 100
	} else {
		return 2147483647
	}
}
`
		require.Equal(t, want, string(updates[0].content))
	})

	t.Run("errors on unmatched table", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, "utf8mb4_test_ci.go"), []byte(targetOrig), 0644))

		_, err := planFallbackOffsetUpdates(dir, "common_utf_missing_ci_Weights", baseWeights())
		require.Error(t, err)
	})

	t.Run("errors on non-linear range", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, "utf8mb4_test_ci.go"), []byte(targetOrig), 0644))

		weights := baseWeights()
		weights[11] = 999
		_, err := planFallbackOffsetUpdates(dir, "common_utf_test_ci_Weights", weights)
		require.Error(t, err)
	})
}
