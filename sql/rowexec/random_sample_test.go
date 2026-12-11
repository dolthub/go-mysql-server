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

package rowexec

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSampleOrdinalsDistribution(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/11900
	const (
		count  = uint64(20)
		size   = uint64(5)
		trials = 100000
	)

	var marginal [count]int
	var firstPos [count]int
	var lastPos [count]int

	for range trials {
		got := sampleOrdinals(count, size)
		require.Len(t, got, int(size))

		var seen uint64
		for i, ord := range got {
			require.Less(t, ord, count)
			bit := uint64(1) << ord
			require.Zero(t, seen&bit, "duplicate ordinal %d in %v", ord, got)
			seen |= bit
			marginal[ord]++
			if i == 0 {
				firstPos[ord]++
			}
			if i == int(size)-1 {
				lastPos[ord]++
			}
		}
	}

	// Pearson chi-squared goodness-of-fit test with df = 19. The critical
	// value at p = 0.001 is 43.82.
	const chi2Crit = 43.82

	chi2Marginal := chi2(marginal[:], float64(trials*size)/float64(count))
	chi2First := chi2(firstPos[:], float64(trials)/float64(count))
	chi2Last := chi2(lastPos[:], float64(trials)/float64(count))

	t.Logf("chi2 (df=19, crit@0.001=%.2f): marginal=%.2f firstPos=%.2f lastPos=%.2f",
		chi2Crit, chi2Marginal, chi2First, chi2Last)
	require.Less(t, chi2Marginal, chi2Crit)
	require.Less(t, chi2First, chi2Crit)
	require.Less(t, chi2Last, chi2Crit)
}

// chi2 computes Pearson's chi-squared statistic for observed counts |obs|
// against uniform expected count |exp|.
func chi2(obs []int, exp float64) float64 {
	var sum float64
	for _, o := range obs {
		d := float64(o) - exp
		sum += (d * d) / exp
	}
	return sum
}
