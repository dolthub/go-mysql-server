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
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/cockroachdb/apd/v3"
	"github.com/dolthub/vitess/go/mysql"
	"github.com/dolthub/vitess/go/sqltypes"
	"github.com/dolthub/vitess/go/vt/proto/query"
	"github.com/dolthub/vitess/go/vt/sqlparser"
	"gopkg.in/src-d/go-errors.v1"

	"github.com/dolthub/go-mysql-server/sql"
)

// ApproximateTypeFromValue returns the closest matching type to the given value. For example, an int16 will return SMALLINT.
func ApproximateTypeFromValue(val interface{}) sql.Type {
	switch v := val.(type) {
	case bool:
		return Boolean
	case int:
		if strconv.IntSize == 32 {
			return Int32
		}
		return Int64
	case int64:
		return Int64
	case int32:
		return Int32
	case int16:
		return Int16
	case int8:
		return Int8
	case uint:
		if strconv.IntSize == 32 {
			return Uint32
		}
		return Uint64
	case uint64:
		return Uint64
	case uint32:
		return Uint32
	case uint16:
		return Uint16
	case uint8:
		return Uint8
	case Timespan, time.Duration:
		return Time
	case time.Time:
		return DatetimeMaxPrecision
	case float32:
		return Float32
	case float64:
		return Float64
	case string:
		typ, err := CreateString(sqltypes.VarChar, int64(len(v)), sql.Collation_Default)
		if err != nil {
			typ, err = CreateString(sqltypes.Text, int64(len(v)), sql.Collation_Default)
			if err != nil {
				typ = LongText
			}
		}
		return typ
	case []byte:
		typ, err := CreateBinary(sqltypes.VarBinary, int64(len(v)))
		if err != nil {
			typ, err = CreateBinary(sqltypes.Blob, int64(len(v)))
			if err != nil {
				typ = LongBlob
			}
		}
		return typ
	case *apd.Decimal:
		str := v.Text('f')
		dotIdx := strings.Index(str, ".")
		if len(str) > 66 {
			return Float64
		} else if dotIdx == -1 {
			typ, err := CreateDecimalType(uint8(len(str)), 0)
			if err != nil {
				return Float64
			}
			return typ
		} else {
			precision := uint8(len(str) - 1)
			scale := uint8(len(str) - dotIdx - 1)
			typ, err := CreateDecimalType(precision, scale)
			if err != nil {
				return Float64
			}
			return typ
		}
	case nil:
		return Null
	default:
		return LongText
	}
}

// IsBinary returns whether the type represents binary data.
func IsBinary(sqlType query.Type) bool {
	switch sqlType {
	case sqltypes.Binary,
		sqltypes.VarBinary,
		sqltypes.Blob,
		sqltypes.TypeJSON,
		sqltypes.Geometry:
		return true
	}
	return false
}

func allowsCharSet(sqlType query.Type) bool {
	switch sqlType {
	case sqltypes.VarChar,
		sqltypes.Char,
		sqltypes.Text,
		sqltypes.Enum,
		sqltypes.Set:
		return true
	}
	return false
}

var ErrCharacterSetOnInvalidType = errors.NewKind("Only character columns, enums, and sets can have a CHARACTER SET option")

// unsignedIntegerTypeNames maps the name of each integer type in a column definition to its unsigned base type.
var unsignedIntegerTypeNames = map[string]query.Type{
	"tinyint":   sqltypes.Uint8,
	"smallint":  sqltypes.Uint16,
	"mediumint": sqltypes.Uint24,
	"int":       sqltypes.Uint32,
	"integer":   sqltypes.Uint32,
	"bigint":    sqltypes.Uint64,
}

// IsIntegerTypeName returns whether |name|, the type in a column definition, is an integer type.
func IsIntegerTypeName(name string) bool {
	_, ok := unsignedIntegerTypeNames[strings.ToLower(name)]
	return ok
}

// zerofillIntegerType returns the type of an integer column declared ZEROFILL, which is unsigned and keeps its display
// width. It returns false if |ct| is not an integer type.
func zerofillIntegerType(ct *sqlparser.ColumnType) (sql.Type, bool, error) {
	baseType, ok := unsignedIntegerTypeNames[strings.ToLower(ct.Type)]
	if !ok {
		return nil, false, nil
	}

	displayWidth := 0
	if ct.Length != nil {
		var err error
		displayWidth, err = strconv.Atoi(string(ct.Length.Val))
		if err != nil {
			return nil, true, fmt.Errorf("unable to parse display width value: %w", err)
		}
	}
	t, err := CreateZerofillNumberType(baseType, displayWidth)
	return t, true, err
}

// floatTypeWithAttributes returns the FLOAT or DOUBLE |baseType|, made unsigned and ZEROFILL as |ct| declares it.
// ZEROFILL makes a column unsigned.
func floatTypeWithAttributes(ct *sqlparser.ColumnType, baseType query.Type) (sql.Type, error) {
	if ct.Zerofill {
		return CreateZerofillNumberType(baseType, 0)
	}
	if ct.Unsigned {
		return CreateUnsignedFloatType(baseType)
	}
	if baseType == sqltypes.Float64 {
		return Float64, nil
	}
	return Float32, nil
}

// ColumnTypeToType gets the column type using the column definition.
func ColumnTypeToType(ct *sqlparser.ColumnType) (sql.Type, error) {
	if resolvedType, ok := ct.ResolvedType.(sql.Type); ok {
		return resolvedType, nil
	}
	sqlType := ct.SQLType()

	if !allowsCharSet(sqlType) && len(ct.Charset) != 0 {
		return nil, ErrCharacterSetOnInvalidType.New()
	}

	collate := ct.Collate
	if IsBinary(sqlType) && collate == "" {
		collate = sql.Collation_binary.Name()
	}

	if ct.Zerofill {
		if t, ok, err := zerofillIntegerType(ct); ok || err != nil {
			return t, err
		}
	}

	switch strings.ToLower(ct.Type) {
	case "boolean", "bool":
		return Boolean, nil
	case "tinyint":
		if ct.Length != nil {
			displayWidth, err := strconv.Atoi(string(ct.Length.Val))
			if err != nil {
				return nil, fmt.Errorf("unable to parse display width value: %w", err)
			}

			// As of MySQL 8.1.0, TINYINT is the only integer type for which MySQL will retain a display width,
			// and ONLY if it's 1. All other types and display width values are dropped. TINYINT(1) seems to be
			// left for backwards compatibility with ORM tools like ActiveRecord that rely on it for mapping to
			// a boolean type.
			if !ct.Unsigned && displayWidth == 1 {
				return Boolean, nil
			}
		}

		if ct.Unsigned {
			return Uint8, nil
		}
		return Int8, nil
	case "smallint":
		if ct.Unsigned {
			return Uint16, nil
		}
		return Int16, nil
	case "mediumint":
		if ct.Unsigned {
			return Uint24, nil
		}
		return Int24, nil
	case "int", "integer":
		if ct.Unsigned {
			return Uint32, nil
		}
		return Int32, nil
	case "bigint":
		if ct.Unsigned {
			return Uint64, nil
		}
		return Int64, nil
	case "float":
		if ct.Length != nil {
			precision, err := strconv.ParseInt(string(ct.Length.Val), 10, 8)
			if err != nil {
				return nil, err
			}
			if precision > 53 || precision < 0 {
				return nil, sql.ErrInvalidColTypeDefinition.New(ct.String(), "Valid range for precision is 0-24 or 25-53")
			} else if precision > 24 {
				return floatTypeWithAttributes(ct, sqltypes.Float64)
			} else {
				return floatTypeWithAttributes(ct, sqltypes.Float32)
			}
		}
		return floatTypeWithAttributes(ct, sqltypes.Float32)
	case "double", "real", "double precision":
		return floatTypeWithAttributes(ct, sqltypes.Float64)
	case "decimal", "fixed", "dec", "numeric":
		precision := int64(0)
		scale := int64(0)
		if ct.Length != nil {
			var err error
			precision, err = strconv.ParseInt(string(ct.Length.Val), 10, 8)
			if err != nil {
				return nil, err
			}
		}
		if ct.Scale != nil {
			var err error
			scale, err = strconv.ParseInt(string(ct.Scale.Val), 10, 8)
			if err != nil {
				return nil, err
			}
		}
		if ct.Unsigned || ct.Zerofill {
			return CreateUnsignedColumnDecimalType(uint8(precision), uint8(scale), bool(ct.Zerofill))
		}
		return CreateColumnDecimalType(uint8(precision), uint8(scale))
	case "bit":
		length := int64(1)
		if ct.Length != nil {
			var err error
			length, err = strconv.ParseInt(string(ct.Length.Val), 10, 8)
			if err != nil {
				return nil, err
			}
		}
		return CreateBitType(uint8(length))
	case "tinytext", "tinyblob":
		collation, err := sql.ParseCollation(ct.Charset, collate, ct.BinaryCollate)
		if err != nil {
			return nil, err
		}
		return CreateString(sqltypes.Text, TinyTextBlobMax/collation.CharacterSet().MaxLength(), collation)
	case "text", "blob":
		collation, err := sql.ParseCollation(ct.Charset, collate, ct.BinaryCollate)
		if err != nil {
			return nil, err
		}
		if ct.Length == nil {
			return CreateString(sqltypes.Text, TextBlobMax/collation.CharacterSet().MaxLength(), collation)
		}
		length, err := strconv.ParseInt(string(ct.Length.Val), 10, 64)
		if err != nil {
			return nil, err
		}
		return CreateString(sqltypes.Text, length, collation)
	case "mediumtext", "mediumblob", "long", "long varchar":
		collation, err := sql.ParseCollation(ct.Charset, collate, ct.BinaryCollate)
		if err != nil {
			return nil, err
		}
		return CreateString(sqltypes.Text, MediumTextBlobMax/collation.CharacterSet().MaxLength(), collation)
	case "longtext", "longblob":
		collation, err := sql.ParseCollation(ct.Charset, collate, ct.BinaryCollate)
		if err != nil {
			return nil, err
		}
		return CreateString(sqltypes.Text, LongTextBlobMax/collation.CharacterSet().MaxLength(), collation)
	case "char", "character", "binary":
		collation, err := sql.ParseCollation(ct.Charset, collate, ct.BinaryCollate)
		if err != nil {
			return nil, err
		}
		length := int64(1)
		if ct.Length != nil {
			var err error
			length, err = strconv.ParseInt(string(ct.Length.Val), 10, 64)
			if err != nil {
				return nil, err
			}
		}
		return CreateString(sqltypes.Char, length, collation)
	case "nchar", "national char", "national character":
		length := int64(1)
		if ct.Length != nil {
			var err error
			length, err = strconv.ParseInt(string(ct.Length.Val), 10, 64)
			if err != nil {
				return nil, err
			}
		}
		return CreateString(sqltypes.Char, length, sql.Collation_utf8mb3_general_ci)
	case "varchar", "char varying", "character varying":
		collation, err := sql.ParseCollation(ct.Charset, collate, ct.BinaryCollate)
		if err != nil {
			return nil, err
		}
		if ct.Length == nil {
			return nil, fmt.Errorf("VARCHAR requires a length")
		}

		var strLen = string(ct.Length.Val)
		var length int64
		if strings.ToLower(strLen) == "max" {
			length = 16383
		} else {
			length, err = strconv.ParseInt(strLen, 10, 64)
			if err != nil {
				return nil, err
			}
		}
		return CreateString(sqltypes.VarChar, length, collation)
	case "nchar varchar", "nchar varying", "nvarchar", "national varchar", "national char varying", "national character varying":
		if ct.Length == nil {
			return nil, fmt.Errorf("VARCHAR requires a length")
		}
		length, err := strconv.ParseInt(string(ct.Length.Val), 10, 64)
		if err != nil {
			return nil, err
		}
		return CreateString(sqltypes.VarChar, length, sql.Collation_utf8mb3_general_ci)
	case "varbinary":
		collation, err := sql.ParseCollation(ct.Charset, collate, ct.BinaryCollate)
		if err != nil {
			return nil, err
		}
		if ct.Length == nil {
			return nil, fmt.Errorf("VARBINARY requires a length")
		}
		length, err := strconv.ParseInt(string(ct.Length.Val), 10, 64)
		if err != nil {
			return nil, err
		}
		// we need to have a separate check for varbinary, as CreateString checks varbinary against json limit
		if length > varcharVarbinaryMax {
			return nil, ErrLengthTooLarge.New(length, varcharVarbinaryMax)
		}
		return CreateString(sqltypes.VarBinary, length, collation)
	case "year":
		return Year, nil
	case "date":
		return CreateDatetimeType(sqltypes.Date, 0)
	case "time":
		if ct.Length != nil {
			length, err := strconv.ParseInt(string(ct.Length.Val), 10, 64)
			if err != nil {
				return nil, err
			}
			return CreateTimespanType(int(length))
		}
		return Time, nil
	case "timestamp":
		precision := int64(0)
		if ct.Length != nil {
			var err error
			precision, err = strconv.ParseInt(string(ct.Length.Val), 10, 64)
			if err != nil {
				return nil, err
			}

			if precision > 6 || precision < 0 {
				return nil, fmt.Errorf("TIMESTAMP supports precision from 0 to 6")
			}
		}

		return CreateDatetimeType(sqltypes.Timestamp, int(precision))
	case "datetime":
		precision := int64(0)
		if ct.Length != nil {
			var err error
			precision, err = strconv.ParseInt(string(ct.Length.Val), 10, 64)
			if err != nil {
				return nil, err
			}

			if precision > 6 || precision < 0 {
				return nil, fmt.Errorf("DATETIME supports precision from 0 to 6")
			}
		}

		return CreateDatetimeType(sqltypes.Datetime, int(precision))
	case "enum":
		collation, err := sql.ParseCollation(ct.Charset, collate, ct.BinaryCollate)
		if err != nil {
			return nil, err
		}
		if collation.Sorter() == nil {
			return nil, sql.ErrCollationNotYetImplementedTemp.New(collation.Name())
		}
		return CreateEnumType(ct.EnumValues, collation)
	case "set":
		collation, err := sql.ParseCollation(ct.Charset, collate, ct.BinaryCollate)
		if err != nil {
			return nil, err
		}
		if collation.Sorter() == nil {
			return nil, sql.ErrCollationNotYetImplementedTemp.New(collation.Name())
		}
		return CreateSetType(ct.EnumValues, collation)
	case "json":
		return JSON, nil
	case "geometry":
		return GeometryType{}, nil
	case "geometrycollection":
		return GeomCollType{}, nil
	case "linestring":
		return LineStringType{}, nil
	case "multilinestring":
		return MultiLineStringType{}, nil
	case "point":
		return PointType{}, nil
	case "multipoint":
		return MultiPointType{}, nil
	case "polygon":
		return PolygonType{}, nil
	case "multipolygon":
		return MultiPolygonType{}, nil
	case "vector":
		dimensions := int64(DefaultVectorDimensions)
		if ct.Length != nil {
			var err error
			dimensions, err = strconv.ParseInt(string(ct.Length.Val), 10, 64)
			if err != nil {
				return nil, fmt.Errorf("invalid VECTOR dimension: %v", err)
			}
		}
		if dimensions < 1 || dimensions > MaxVectorDimensions {
			return nil, sql.ErrInvalidColTypeDefinition.New(ct.String(), fmt.Sprintf("VECTOR dimension must be between 1 and %d", MaxVectorDimensions))
		}
		return CreateVectorType(int(dimensions))
	default:
		return nil, fmt.Errorf("unknown type: %v", ct.Type)
	}
}

// CompareNulls compares two values, and returns true if either is null.
// The returned integer represents the ordering, with a rule that states nulls
// as being ordered before non-nulls.
func CompareNulls(a, b any) (bool, int) {
	aIsNull := a == nil
	bIsNull := b == nil
	if aIsNull && bIsNull {
		return true, 0
	} else if aIsNull && !bIsNull {
		return true, 1
	} else if !aIsNull && bIsNull {
		return true, -1
	}
	return false, 0
}

// CompareNullValues compares two sql.Values, and returns true if either is null.
// The returned integer represents the ordering, with a rule that states nulls
// as being ordered before non-nulls.
func CompareNullValues(a, b sql.Value) (bool, int) {
	aIsNull := a.IsNull()
	bIsNull := b.IsNull()
	switch {
	case aIsNull && bIsNull:
		return true, 0
	case aIsNull && !bIsNull:
		return false, 1
	case !aIsNull && bIsNull:
		return false, -1
	default:
		return false, 0
	}
}

// NumColumns returns the number of columns in a type. This is one for all
// types, except tuples.
func NumColumns(t sql.Type) int {
	v, ok := t.(TupleType)
	if !ok {
		return 1
	}
	return len(v)
}

// ErrIfMismatchedColumns returns an operand error if the number of columns in
// t1 is not equal to the number of columns in t2. If the number of columns is
// equal, and both types are tuple types, it recurses into each subtype,
// asserting that those subtypes are structurally identical as well.
func ErrIfMismatchedColumns(t1, t2 sql.Type) error {
	if NumColumns(t1) != NumColumns(t2) {
		return sql.ErrInvalidOperandColumns.New(NumColumns(t1), NumColumns(t2))
	}
	v1, ok1 := t1.(TupleType)
	v2, ok2 := t2.(TupleType)
	if ok1 && ok2 {
		for i := range v1 {
			if err := ErrIfMismatchedColumns(v1[i], v2[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

// ErrIfMismatchedColumnsInTuple returns an operand error is t2 is not a tuple
// type whose subtypes are structurally identical to t1.
func ErrIfMismatchedColumnsInTuple(t1, t2 sql.Type) error {
	v2, ok2 := t2.(TupleType)
	if !ok2 {
		return sql.ErrInvalidOperandColumns.New(NumColumns(t1), NumColumns(t2))
	}
	for _, v := range v2 {
		if err := ErrIfMismatchedColumns(t1, v); err != nil {
			return err
		}
	}
	return nil
}

// TypesEqual compares two Types and returns whether they are equivalent.
func TypesEqual(a, b sql.Type) bool {
	// TODO: replace all of the Type() == Type() calls with TypesEqual

	// We can assume they have the same implementing type if this passes, so we have to check the parameters
	if a == nil || b == nil || a.Type() != b.Type() {
		return false
	}
	// Some types cannot be compared structurally as they contain non-comparable types (such as slices), so we handle
	// those separately.
	switch a.(type) {
	case TupleType:
		if tupA, ok := a.(TupleType); ok {
			if tupB, ok := b.(TupleType); ok && len(tupA) == len(tupB) {
				for i := range tupA {
					if !TypesEqual(tupA[i], tupB[i]) {
						return false
					}
				}
				return true
			}
		}
		return false
	default:
		return a.Equals(b)
	}
}

// generalizeNumberTypes assumes both inputs return true for IsNumber
func generalizeNumberTypes(a, b sql.Type) sql.Type {
	if IsFloat(a) || IsFloat(b) {
		// TODO: handle cases where MySQL returns Float32
		return Float64
	}

	if IsDecimal(a) || IsDecimal(b) {
		// IsNumber admits only GMS number types, whose digit counts ignore the context. The joined type
		// already passed the same limits, so recreating it as a non-column type cannot panic.
		if dt, err := JoinDecimal(nil, a, b); err == nil {
			return MustCreateDecimalType(dt.Precision(), dt.Scale())
		}
		return MustCreateDecimalType(DecimalTypeMaxPrecision, DecimalTypeMaxScale)
	}

	aIsSigned := IsSigned(a)
	bIsSigned := IsSigned(b)

	if a == Uint64 || b == Uint64 {
		if aIsSigned || bIsSigned {
			return MustCreateDecimalType(DecimalTypeMaxPrecision, 0)
		}
		return Uint64
	}

	if a == Int64 || b == Int64 {
		return Int64
	}

	if a == Uint32 || b == Uint32 {
		if aIsSigned || bIsSigned {
			return Int64
		}
		return Uint32
	}

	if a == Int32 || b == Int32 {
		return Int32
	}

	if a == Uint24 || b == Uint24 {
		if aIsSigned || bIsSigned {
			return Int32
		}
		return Uint24
	}

	if a == Int24 || b == Int24 {
		return Int24
	}

	if a == Uint16 || b == Uint16 {
		if aIsSigned || bIsSigned {
			return Int24
		}
		return Uint16
	}

	if a == Int16 || b == Int16 {
		return Int16
	}

	if a == Uint8 || b == Uint8 {
		if aIsSigned || bIsSigned {
			return Int16
		}
		return Uint8
	}

	if a == Int8 || b == Int8 {
		return Int8
	}

	if IsBoolean(a) && IsBoolean(b) {
		return Boolean
	}

	return Int64
}

// GeneralizeTypes returns the more "general" of two types as defined by
// https://dev.mysql.com/doc/refman/8.4/en/flow-control-functions.html
// TODO: Create and handle "Illegal mix of collations" error
// TODO: Handle extended types, like DoltgresType
func GeneralizeTypes(a, b sql.Type) sql.Type {
	// MySQL doesn't keep ZEROFILL or UNSIGNED FLOAT, DOUBLE or DECIMAL in the result of an expression that combines
	// types, even of two such columns.
	a, b = WithoutNumericAttributes(a), WithoutNumericAttributes(b)
	if a != nil && b != nil && a.Equals(b) {
		return a
	}

	if IsNullType(a) {
		return b
	}
	if IsNullType(b) {
		return a
	}

	if svt, ok := a.(sql.SystemVariableType); ok {
		a = svt.UnderlyingType()
	}
	if svt, ok := b.(sql.SystemVariableType); ok {
		b = svt.UnderlyingType()
	}

	if IsJSON(a) && IsJSON(b) {
		return JSON
	}

	if IsGeometry(a) && IsGeometry(b) {
		return a
	}

	if IsEnum(a) && IsEnum(b) {
		return a
	}

	if IsSet(a) && IsSet(b) {
		return a
	}

	aIsTimespan := IsTimespan(a)
	bIsTimespan := IsTimespan(b)
	if aIsTimespan && bIsTimespan {
		return MustCreateTimespanType(max(temporalPrecision(a), temporalPrecision(b)))
	}
	if (IsTime(a) || aIsTimespan) && (IsTime(b) || bIsTimespan) {
		if IsDateType(a) && IsDateType(b) {
			return Date
		}
		prec := max(temporalPrecision(a), temporalPrecision(b))
		if IsTimestampType(a) && IsTimestampType(b) {
			return MustCreateDatetimeType(sqltypes.Timestamp, prec)
		}
		return MustCreateDatetimeType(sqltypes.Datetime, prec)
	}

	if IsBlobType(a) || IsBlobType(b) {
		// TODO: match blob length to max of the blob lengths
		return LongBlob
	}
	aIsBit := IsBit(a)
	bIsBit := IsBit(b)
	if aIsBit && bIsBit {
		// TODO: match max bits to max of max bits between a and b
		return a.Promote()
	}
	if aIsBit {
		a = Int64
	}
	if bIsBit {
		b = Int64
	}
	aIsYear := IsYear(a)
	bIsYear := IsYear(b)
	if aIsYear && bIsYear {
		return a
	}
	if aIsYear {
		a = Int32
	}
	if bIsYear {
		b = Int32
	}

	if IsNumber(a) && IsNumber(b) {
		return generalizeNumberTypes(a, b)
	}

	if IsText(a) && IsText(b) {
		sta := a.(sql.StringType)
		stb := b.(sql.StringType)
		if sta.Length() > stb.Length() {
			return a
		}
		return b
	}

	// TODO: decide if we want to make this VarChar to match MySQL, match VarChar length to max of two types
	return LongText
}

// JoinDecimal returns the narrowest column [sql.DecimalType] that can represent
// values from both |a| and |b|, capped at DecimalTypeMaxPrecision and
// DecimalTypeMaxScale.
func JoinDecimal(ctx *sql.Context, a, b sql.Type) (sql.DecimalType, error) {
	aInt, aFrac := decimalDigits(ctx, a)
	bInt, bFrac := decimalDigits(ctx, b)
	scale := min(max(aFrac, bFrac), DecimalTypeMaxScale)
	precision := min(max(aInt, bInt)+scale, DecimalTypeMaxPrecision)
	return CreateColumnDecimalType(precision, scale)
}

// WidenDecimalType returns the column [sql.DecimalType] for values of number type |t| with |extraPrecision| and
// |extraScale| more digits, capped at DecimalTypeMaxPrecision and DecimalTypeMaxScale.
func WidenDecimalType(ctx *sql.Context, t sql.Type, extraPrecision, extraScale int) (sql.DecimalType, error) {
	dt, err := JoinDecimal(ctx, t, t)
	if err != nil {
		return nil, err
	}
	scale := min(int(dt.Scale())+extraScale, DecimalTypeMaxScale)
	precision := min(max(int(dt.Precision())+extraPrecision, scale), DecimalTypeMaxPrecision)
	return CreateColumnDecimalType(uint8(precision), uint8(scale))
}

// decimalDigits returns the integral and fractional digit counts for numeric or
// NULL type |t|, using MaxTextResponseByteLength for integer, BIT, and YEAR.
func decimalDigits(ctx *sql.Context, t sql.Type) (intDigits, fracDigits uint8) {
	if sysVar, ok := t.(sql.SystemVariableType); ok {
		t = sysVar.UnderlyingType()
	}
	switch dt := t.(type) {
	case sql.NullType:
		return 0, 0
	case sql.DecimalType:
		return dt.Precision() - dt.Scale(), dt.Scale()
	case sql.DatetimeType:
		if IsDateType(dt) {
			return MaxDateWholeScale, 0
		}
		return MaxDatetimeWholeScale, uint8(dt.Precision())
	case TimeType:
		return MaxTimeWholeScale, uint8(dt.Precision())
	default:
		digits := int(t.MaxTextResponseByteLength(ctx))
		if IsSigned(t) && digits > 0 {
			// Subtract one byte for the sign character.
			digits--
		}
		return uint8(min(digits, DecimalTypeMaxPrecision)), 0
	}
}

// TypeAwareConversion converts a value to a specified type, with awareness of the value's original type. This is
// necessary because some types, such as EnumType, SetType, and temporal types, share Go runtime representations
// and require information from the original type to properly convert.
func TypeAwareConversion(ctx *sql.Context, val any, origType, convType sql.Type) (any, sql.ConvertInRange, error) {
	return typeAwareConversion(ctx, val, origType, convType, false)
}

// TypeAwareConversionRound behaves like TypeAwareConversion, using ConvertRound when convType implements
// sql.RoundingNumberType.
func TypeAwareConversionRound(ctx *sql.Context, val any, origType, convType sql.Type) (any, sql.ConvertInRange, error) {
	return typeAwareConversion(ctx, val, origType, convType, true)
}

func typeAwareConversion(ctx *sql.Context, val any, origType, convType sql.Type, round bool) (any, sql.ConvertInRange, error) {
	if val == nil {
		return nil, sql.InRange, nil
	}
	// Extended types encode a value's shape (precision/scale, category, etc.) in the type itself,
	// so converting between two of them requires the source type's identity.
	// Type.Convert only checks whether a value already matches the target type's own native Go
	// representation, so it can't perform this kind of cross-type conversion.
	if oet, ok := origType.(sql.ExtendedType); ok {
		if cet, ok := convType.(sql.ExtendedType); ok {
			if oet.Equals(cet) {
				return val, sql.InRange, nil
			}
			return cet.ConvertToType(ctx, oet, val, 'a')
		}
	}

	var err error
	switch {
	// Binary string blobs represent hexadecimal values when converting to a numeric type
	case IsBlobType(origType) && IsNumber(convType):
		if bin, isBinary := val.([]byte); isBinary {
			strVal := hex.EncodeToString(bin)
			val, err = strconv.ParseUint(strVal, 16, 64)
			if err != nil {
				return nil, sql.InRange, err
			}
		}
	case (IsEnum(origType) || IsSet(origType)) && IsText(convType):
		val, _, err = ConvertToCollatedString(ctx, val, origType)
		if err != nil {
			return nil, sql.InRange, err
		}
	case IsTime(origType):
		if dtType, ok := origType.(sql.DatetimeType); ok {
			if timeVal, ok := val.(time.Time); ok {
				switch {
				case IsInteger(convType):
					if dt, ok := origType.(datetimeType); ok {
						val, err = dt.toNumericInt64(timeVal)
					} else {
						val, err = dtType.ToFloat64(timeVal)
					}
				case IsFloat(convType):
					val, err = dtType.ToFloat64(timeVal)
				case IsDecimal(convType):
					val, err = dtType.ToDecimal(timeVal)
				case IsText(convType), IsEnum(convType), IsSet(convType):
					val, err = dtType.ToString(timeVal)
				}
				if err != nil {
					return nil, sql.InRange, err
				}
			}
		}
	case IsTimespan(origType):
		if timeType, ok := origType.(TimeType); ok {
			if timeVal, ok := val.(Timespan); ok {
				switch {
				case IsInteger(convType):
					if tt, ok := origType.(TimespanType_); ok {
						val = tt.toNumericInt64(timeVal)
					} else {
						val, err = timeType.ToFloat64(timeVal)
					}
				case IsFloat(convType):
					val, err = timeType.ToFloat64(timeVal)
				case IsDecimal(convType):
					val, err = timeType.ToDecimal(timeVal)
				case IsText(convType), IsEnum(convType), IsSet(convType):
					val, err = timeType.ToString(timeVal)
				}
				if err != nil {
					return nil, sql.InRange, err
				}
			}
		}
	}

	if round {
		if typ, ok := convType.(sql.RoundingNumberType); ok {
			return typ.ConvertRound(ctx, val)
		}
	}
	return convType.Convert(ctx, val)
}

func temporalPrecision(t sql.Type) int {
	switch tt := t.(type) {
	case sql.DatetimeType:
		if IsDateType(tt) {
			return 0
		}
		return tt.Precision()
	case TimeType:
		return tt.Precision()
	}
	return 0
}

// ConvertToUserVar converts a value and its source type into the value and type
// stored by a MySQL user variable. Temporal values are converted to strings;
// other values pass through with fallbackType.
func ConvertToUserVar(ctx *sql.Context, val any, srcType, fallbackType sql.Type) (any, sql.Type, error) {
	switch v := val.(type) {
	case time.Time:
		typ := srcType
		if !IsTime(typ) {
			if v.Nanosecond() == 0 {
				typ = Datetime
			} else {
				typ = DatetimeMaxPrecision
			}
		}
		strType := CreateLongText(ctx.GetCollation())
		converted, _, err := TypeAwareConversion(ctx, v, typ, strType)
		if err != nil {
			return nil, nil, err
		}
		return converted, strType, nil
	case Timespan:
		typ := srcType
		if !IsTimespan(typ) {
			if int64(v)%MicrosPerSec == 0 {
				typ = Time
			} else {
				typ = TimeMaxPrecision
			}
		}
		strType := CreateLongText(ctx.GetCollation())
		converted, _, err := TypeAwareConversion(ctx, v, typ, strType)
		if err != nil {
			return nil, nil, err
		}
		return converted, strType, nil
	}
	return val, fallbackType, nil
}

// FormatTemporalForJSON formats DATE, DATETIME, TIMESTAMP, and TIME values
// into their canonical MySQL JSON string representations.
func FormatTemporalForJSON(val any, origType sql.Type) any {
	if val == nil {
		return nil
	}
	switch v := val.(type) {
	case time.Time:
		if IsDateType(origType) {
			if s, err := Date.ToString(v); err == nil {
				return s
			}
		}
		if s, err := DatetimeMaxPrecision.ToString(v); err == nil {
			return s
		}
	case Timespan:
		if s, err := TimeMaxPrecision.ToString(v); err == nil {
			return s
		}
	}
	return val
}

// ConvertOrTruncate converts the value |i| to type |t| and returns the converted value; if the value does not convert
// cleanly and the type is automatically coerced (i.e. string and numeric types), then a warning is logged and the
// value is truncated to the Zero value for type |t|. If the value does not convert and the type is not automatically
// coerced, then return an error.
// TODO: Should truncate to number prefix instead of Zero.
func ConvertOrTruncate(ctx *sql.Context, i any, t sql.Type) (any, sql.ConvertInRange, error) {
	converted, inRange, err := t.Convert(ctx, i)
	if err == nil {
		return converted, inRange, nil
	}
	if sql.ErrTruncatedIncorrect.Is(err) {
		ctx.Warn(mysql.ERTruncatedWrongValue, "%s", err.Error())
		return converted, inRange, nil
	}

	// If a value can't be converted to an enum or set type, truncate it to a value that is guaranteed
	// to not match any enum value.
	if IsEnum(t) || IsSet(t) {
		return nil, inRange, nil
	}

	// Values for numeric and string types are automatically coerced. For all other types, if they
	// don't convert cleanly, it's an error.
	if err != nil && !(IsNumber(t) || IsTextOnly(t)) {
		return nil, inRange, err
	}

	// For numeric and string types, if the value can't be cleanly converted, truncate to the zero value for
	// the type and log a warning in the session.
	warning := sql.Warning{
		Level:   "Warning",
		Message: fmt.Sprintf("Truncated incorrect %s value: %v", t.String(), i),
		Code:    1292,
	}

	if ctx != nil && ctx.Session != nil {
		ctx.Session.Warn(&warning)
	}

	return t.Zero(), inRange, nil
}
