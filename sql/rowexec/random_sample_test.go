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

	// Upper critical value for count - 1 = 19 degrees of freedom at 0.999 from
	// the NIST table linked in chiSquared.
	const criticalValue19DF = 43.82

	require.Less(t, chiSquared(marginal[:], float64(trials*size)/float64(count)), criticalValue19DF)
	require.Less(t, chiSquared(firstPos[:], float64(trials)/float64(count)), criticalValue19DF)
	require.Less(t, chiSquared(lastPos[:], float64(trials)/float64(count)), criticalValue19DF)
}

// chiSquared measures how far the counts for each row ordinal deviate from
// what we expect if all rows are equally likely. Larger values mean a worse
// fit.
//
// It returns Pearson's chi-squared test statistic. Following the NIST
// [formula], it sums (actual - expected)^2 / expected over all ordinals.
//
// For example, in 100,000 trials we expect each of 20 rows to appear first
// 5,000 times. If 19 rows account for 94,950 first picks, the last row must
// account for 5,050. It adds 50^2 / 5,000 = 0.5 to the sum.
//
// Because the total is fixed, len(counts) - 1 counts are free to vary (the
// degrees of freedom). Upper critical values for a chosen false-alarm rate
// come from the NIST chi-squared [table].
//
// [formula]: https://www.itl.nist.gov/div898/handbook/eda/section3/eda35f.htm
// [table]: https://www.itl.nist.gov/div898/handbook/eda/section3/eda3674.htm
func chiSquared(counts []int, expected float64) float64 {
	var sum float64
	for _, actual := range counts {
		diff := float64(actual) - expected
		sum += (diff * diff) / expected
	}
	return sum
}
