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

package aggregation

import (
	"github.com/cockroachdb/apd/v3"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// sumType returns the type of SUM(|e|): DECIMAL with 22 more digits of precision for exact
// arguments, as in MySQL, and DOUBLE otherwise.
func sumType(ctx *sql.Context, e sql.Expression) sql.Type {
	return widenedDecimalType(ctx, e, 22, 0)
}

// avgType returns the type of AVG(|e|): DECIMAL with 4 more digits of precision and scale for
// exact arguments, as in MySQL, and DOUBLE otherwise.
func avgType(ctx *sql.Context, e sql.Expression) sql.Type {
	return widenedDecimalType(ctx, e, 4, 4)
}

func isExactAggType(t sql.Type) bool {
	return types.IsExactNumber(t) || types.IsTime(t) || types.IsTimespan(t)
}

func widenedDecimalType(ctx *sql.Context, e sql.Expression, extraPrecision, extraScale int) sql.Type {
	t := e.Type(ctx)
	if !isExactAggType(t) {
		return types.Float64
	}
	dt, err := types.WidenDecimalType(ctx, t, extraPrecision, extraScale)
	if err != nil {
		return types.Float64
	}
	return dt
}

// decimalAverage divides |sum| by |count|. Like MySQL, it keeps the 4 extra digits of scale of
// AVG(|e|) rounded up to a multiple of 9 digits, and leaves rounding to the scale of the result
// type to whatever consumes the value. Like MySQL, it truncates the extra digits.
func decimalAverage(ctx *sql.Context, e sql.Expression, sum *apd.Decimal, count int64) *apd.Decimal {
	argScale := int32(-sum.Exponent)
	switch dt := e.Type(ctx).(type) {
	case sql.DecimalType:
		argScale = int32(dt.Scale())
	case sql.DatetimeType:
		if types.IsDateType(dt) {
			argScale = 0
		} else {
			argScale = int32(dt.Precision())
		}
	case types.TimeType:
		argScale = int32(dt.Precision())
	}
	const digitsPerWord = 9
	scale := (argScale + 4 + digitsPerWord - 1) / digitsPerWord * digitsPerWord
	return types.DecimalPadToScale(types.DecimalDiv(sum, types.DecimalFromInt64(count), scale, true), scale)
}

// sumScale returns the scale of SUM(|e|), which is 0 when SUM(|e|) is not DECIMAL.
func sumScale(ctx *sql.Context, e sql.Expression) int32 {
	if dt, ok := sumType(ctx, e).(sql.DecimalType); ok {
		return int32(dt.Scale())
	}
	return 0
}
