// Copyright 2022 Dolthub, Inc.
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
	"reflect"
	"slices"

	"github.com/dolthub/vitess/go/sqltypes"

	"github.com/dolthub/go-mysql-server/sql"
)

// extendedTypeKindIn reports whether t is a GMS sql.ExtendedType (an integrator's own type, e.g. a
// Doltgres type) whose zero Go value's kind is one of kinds. Integrator types aren't comparable to this
// package's sentinel sql.Type values (Float64, Int32, etc.), so IsFloat/IsSigned/IsUnsigned fall back to
// this to recognize them by their underlying Go representation instead.
func extendedTypeKindIn(t sql.Type, kinds ...reflect.Kind) bool {
	et, ok := t.(sql.ExtendedType)
	if !ok {
		return false
	}
	zero := et.Zero()
	if zero == nil {
		return false
	}
	return slices.Contains(kinds, reflect.TypeOf(zero).Kind())
}

// IsBoolean checks if t is a boolean type.
func IsBoolean(t sql.Type) bool {
	return t == Boolean
}

// IsBlobType checks if t is BLOB
func IsBlobType(t sql.Type) bool {
	if t == nil {
		return false
	}
	switch t.Type() {
	case sqltypes.Blob:
		return true
	default:
		return false
	}
}

// IsBinaryType checks if t is BINARY, VARBINARY, or BLOB
func IsBinaryType(t sql.Type) bool {
	if t == nil {
		return false
	}
	switch t.Type() {
	case sqltypes.Binary, sqltypes.VarBinary, sqltypes.Blob, sqltypes.TypeJSON, sqltypes.Geometry, sqltypes.Vector:
		return true
	default:
		return false
	}
}

// IsComparableValueType returns whether we support comparing two sql.Value
// values of this type. This will evolve as we support more types.
func IsComparableValueType(t sql.Type) bool {
	return IsNumber(t)
}

// IsDecimal checks if t is a DECIMAL type.
func IsDecimal(t sql.Type) bool {
	// TODO: We can likely get rid of this function and replace calls to it with sql.IsDecimalType. But we need to make
	//  sure the sql.DecimalType interface is correctly implemented for all decimal types
	_, ok := t.(DecimalType_)
	return ok
}

// IsBit checks if t is a BIT type.
func IsBit(t sql.Type) bool {
	_, ok := t.(BitType_)
	return ok
}

// IsFloat checks if t is float type.
func IsFloat(t sql.Type) bool {
	t = WithoutNumericAttributes(t)
	return t == Float32 || t == Float64 || extendedTypeKindIn(t, reflect.Float32, reflect.Float64)
}

// IsInteger checks if t is an integer type.
func IsInteger(t sql.Type) bool {
	return IsSigned(t) || IsUnsigned(t)
}

// IsJSON returns true if the specified type is a JSON type.
func IsJSON(t sql.Type) bool {
	_, ok := t.(JsonType)
	return ok
}

// IsGeometry returns true if the specified type is a Geometry type.
func IsGeometry(t sql.Type) bool {
	switch t.(type) {
	case GeometryType, PointType, LineStringType, PolygonType:
		return true
	default:
		return false
	}
}

// IsNull returns true if expression is nil or is Null Type, otherwise false.
func IsNull(ctx *sql.Context, ex sql.Expression) bool {
	return ex == nil || ex.Type(ctx) == Null
}

// IsNumber checks if t is a number type
func IsNumber(t sql.Type) bool {
	// TODO: We can likely get rid of this function and replace calls to it with sql.IsNumberType. But we need to make
	//  sure the sql.NumberType interface is correctly implemented for all number types
	switch typ := t.(type) {
	case sql.SystemVariableType:
		return IsNumber(typ.UnderlyingType())
	case NumberTypeImpl_, DecimalType_, BitType_, YearType_:
		return true
	default:
		return false
	}
}

// IsColumnDecimal returns whether |t| is a DECIMAL type whose values are rounded to its scale, as a column's are.
func IsColumnDecimal(t sql.Type) bool {
	dt, ok := t.(DecimalType_)
	return ok && dt.definesColumn
}

// IsExactNumber returns whether |t| is a number type whose values are stored exactly: an integer, DECIMAL, BIT or
// YEAR type, but not FLOAT or DOUBLE.
func IsExactNumber(t sql.Type) bool {
	return IsNumber(t) && !IsFloat(t)
}

func IsNullType(t sql.Type) bool {
	nt, ok := t.(sql.NullType)
	if !ok {
		return false
	}
	return nt.IsNullType()
}

// IsSigned checks if t is a signed type.
func IsSigned(t sql.Type) bool {
	if svt, ok := t.(sql.SystemVariableType); ok {
		t = svt.UnderlyingType()
	}
	return t == Int8 || t == Int16 || t == Int24 || t == Int32 || t == Int64 || t == Boolean ||
		extendedTypeKindIn(t, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64, reflect.Bool)
}

// IsText checks if t is a CHAR, VARCHAR, TEXT, BINARY, VARBINARY, or BLOB (including TEXT and BLOB variants).
func IsText(t sql.Type) bool {
	// TODO: We can likely get rid of this function and replace calls to it with sql.IsStringType. But we need to make
	//  sure the sql.StringType interface is correctly implemented for all string types
	switch typ := t.(type) {
	case sql.SystemVariableType:
		return IsText(typ.UnderlyingType())
	case StringType:
		return true
	case sql.ExtendedType:
		_, isString := typ.Zero().(string)
		return isString
	default:
		return false
	}
}

// IsTextBlob checks if t is one of the TEXTs or BLOBs.
func IsTextBlob(t sql.Type) bool {
	if t == nil {
		return false
	}
	switch t.Type() {
	case sqltypes.Text, sqltypes.Blob:
		return true
	default:
		return false
	}
}

// IsTextOnly checks if t is CHAR, VARCHAR, or one of the TEXTs.
func IsTextOnly(t sql.Type) bool {
	if t == nil {
		return false
	}
	switch t.Type() {
	case sqltypes.Char, sqltypes.VarChar, sqltypes.Text:
		return true
	default:
		return false
	}
}

// IsChar reports whether t is a CHAR type.
func IsChar(t sql.Type) bool {
	if t == nil {
		return false
	}
	return t.Type() == sqltypes.Char
}

// IsTimespan checks if t is a time (timespan)
func IsTimespan(t sql.Type) bool {
	_, ok := t.(TimespanType_)
	return ok
}

// IsTime checks if t is a timestamp, date or datetime
func IsTime(t sql.Type) bool {
	_, ok := t.(datetimeType)
	return ok
}

// IsDateType checks if t is a date
func IsDateType(t sql.Type) bool {
	dt, ok := t.(datetimeType)
	return ok && dt.baseType == sqltypes.Date
}

// IsDatetimeType checks if t is a datetime
func IsDatetimeType(t sql.Type) bool {
	dt, ok := t.(datetimeType)
	return ok && dt.baseType == sqltypes.Datetime
}

// IsTimestampType checks if t is a timestamp
func IsTimestampType(t sql.Type) bool {
	dt, ok := t.(datetimeType)
	return ok && dt.baseType == sqltypes.Timestamp
}

// IsEnum checks if t is a enum
func IsEnum(t sql.Type) bool {
	// TODO: We can likely get rid of this function and replace calls to it with sql.IsEnumType. But we need to make
	//  sure the sql.EnumType interface is correctly implemented for all enum types
	switch typ := t.(type) {
	case sql.SystemVariableType:
		return IsEnum(typ.UnderlyingType())
	case EnumType:
		return true
	default:
		return false
	}
}

// IsSet checks if t is a set
func IsSet(t sql.Type) bool {
	switch typ := t.(type) {
	case sql.SystemVariableType:
		return IsSet(typ.UnderlyingType())
	case SetType:
		return true
	default:
		return false
	}
}

// IsTuple checks if t is a tuple type.
// Note that TupleType instances with just 1 value are not considered
// as a tuple, but a parenthesized value.
func IsTuple(t sql.Type) bool {
	v, ok := t.(TupleType)
	return ok && len(v) > 1
}

// IsUnsigned checks if t is an unsigned type.
func IsUnsigned(t sql.Type) bool {
	if svt, ok := t.(sql.SystemVariableType); ok {
		t = svt.UnderlyingType()
	}
	t = WithoutNumericAttributes(t)
	return t == Uint8 || t == Uint16 || t == Uint24 || t == Uint32 || t == Uint64 ||
		extendedTypeKindIn(t, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64)
}

// IsYear checks if t is a year type.
func IsYear(t sql.Type) bool {
	_, ok := t.(YearType_)
	return ok
}

// VectorIndexableType is implemented by integrator types whose deserialized values sql.ConvertToVector accepts, making
// them valid vector index column types.
type VectorIndexableType interface {
	// VectorIndexable returns whether values of this type can be used in a vector index.
	VectorIndexable() bool
}

// IsVectorConvertable checks if t can be implicitly converted to a vector of floats.
func IsVectorConvertable(t sql.Type) bool {
	if t == nil {
		return false
	}
	if vectorIndexable, ok := t.(VectorIndexableType); ok {
		return vectorIndexable.VectorIndexable()
	}
	switch t.Type() {
	case sqltypes.TypeJSON, sqltypes.Vector, sqltypes.Binary:
		return true
	default:
		return false
	}
}
