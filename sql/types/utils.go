// Copyright 2025 Dolthub, Inc.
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

package types

import (
	"github.com/dolthub/go-mysql-server/sql"
)

// GetCompareType returns the type to use when comparing values of types left and right.
func GetCompareType(left, right sql.Type) sql.Type {
	// TODO: much of this logic is very similar to castLeftAndRight() from sql/expression/comparison.go
	//  consider consolidating
	if left.Equals(right) {
		return left
	}
	if IsTuple(left) && IsTuple(right) {
		return left
	}
	leftIsTemporal := IsTime(left) || IsTimespan(left)
	rightIsTemporal := IsTime(right) || IsTimespan(right)
	if (leftIsTemporal && IsNumber(right)) || (rightIsTemporal && IsNumber(left)) {
		if IsFloat(left) || IsFloat(right) {
			return Float64
		}
		if IsDecimal(left) || IsDecimal(right) || IsUnsigned(left) || IsUnsigned(right) ||
			temporalHasPrecision(left) || temporalHasPrecision(right) {
			return InternalDecimalType
		}
		return Int64
	}
	if IsTime(left) || IsTime(right) {
		return DatetimeMaxPrecision
	}
	if IsTimespan(left) || IsTimespan(right) {
		return TimeMaxPrecision
	}
	if IsJSON(left) || IsJSON(right) {
		return JSON
	}
	if IsBinaryType(left) || IsBinaryType(right) {
		return LongBlob
	}
	if IsNumber(left) || IsNumber(right) {
		if IsDecimal(left) || IsDecimal(right) {
			return InternalDecimalType
		}
		if IsFloat(left) || IsFloat(right) {
			return Float64
		}
		if IsSigned(left) && IsSigned(right) {
			return Int64
		}
		if IsUnsigned(left) && IsUnsigned(right) {
			return Uint64
		}
		// Mixed signed and unsigned integers can't necessarily be represented as float64,
		// but can be represented as decimals.
		if IsInteger(left) && IsInteger(right) {
			return InternalDecimalType
		}
		return Float64
	}
	return LongText
}

func temporalHasPrecision(t sql.Type) bool {
	switch tt := t.(type) {
	case sql.DatetimeType:
		return tt.Precision() > 0
	case TimeType:
		return tt.Precision() > 0
	default:
		return false
	}
}
