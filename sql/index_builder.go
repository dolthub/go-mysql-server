// Copyright 2021 Dolthub, Inc.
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

package sql

import (
	"fmt"
	"math"
	"strings"

	"github.com/cockroachdb/apd/v3"
	"github.com/dolthub/vitess/go/sqltypes"
	"gopkg.in/src-d/go-errors.v1"
)

var (
	ErrInvalidColExpr      = errors.NewKind("the expression `%s` could not be found from the index `%s`")
	ErrRangeSimplification = errors.NewKind("attempting to simplify ranges has removed all ranges")
	ErrInvalidRangeType    = errors.NewKind("encountered the RangeType_Invalid")
)

// MySQLIndexBuilder builds ranges based on the combination of calls made for the given index, and then relies on the Index
// to return an IndexLookup from the created ranges.
type MySQLIndexBuilder struct {
	idx          Index
	err          error
	colExprTypes map[string]Type
	ranges       map[string][]MySQLRangeColumnExpr
	isInvalid    bool
}

// NewMySQLIndexBuilder returns a new MySQLIndexBuilder. Used internally to construct a range that will later be passed to
// integrators through the Index function NewLookup.
func NewMySQLIndexBuilder(ctx *Context, idx Index) *MySQLIndexBuilder {
	cets := idx.ColumnExpressionTypes(ctx)
	colExprTypes := make(map[string]Type, len(cets))
	ranges := make(map[string][]MySQLRangeColumnExpr, len(cets))
	for _, cet := range cets {
		typ := cet.Type
		if _, ok := typ.(StringType); ok {
			typ = typ.Promote()
		}
		expr := strings.ToLower(cet.Expression)
		colExprTypes[expr] = typ
		ranges[expr] = []MySQLRangeColumnExpr{AllRangeColumnExpr(typ)}
	}
	return &MySQLIndexBuilder{
		idx:          idx,
		isInvalid:    false,
		err:          nil,
		colExprTypes: colExprTypes,
		ranges:       ranges,
	}
}

func ceil(val interface{}) interface{} {
	switch v := val.(type) {
	case float32:
		return float32(math.Ceil(float64(v)))
	case float64:
		return math.Ceil(v)
	case *apd.Decimal:
		newVal := new(apd.Decimal)
		_, _ = DecimalCtx.Ceil(newVal, v)
		return newVal
	case string:
		dec, _, err := apd.NewFromString(v)
		if err != nil {
			return v
		}
		return ceil(dec)
	case []byte:
		return ceil(string(v))
	default:
		return v
	}
}

func floor(val interface{}) interface{} {
	switch v := val.(type) {
	case float32:
		return float32(math.Floor(float64(v)))
	case float64:
		return math.Floor(v)
	case *apd.Decimal:
		newVal := new(apd.Decimal)
		_, _ = DecimalCtx.Floor(newVal, v)
		return newVal
	case string:
		dec, _, err := apd.NewFromString(v)
		if err != nil {
			return v
		}
		f := floor(dec)
		// maintain the input type, rather than converting to decimal
		d := f.(*apd.Decimal)
		return d.Text('f')
	case []byte:
		return floor(string(v))
	default:
		return v
	}
}

// Equals represents colExpr = key
func (b *MySQLIndexBuilder) Equals(ctx *Context, colExpr string, keyType Type, keys ...interface{}) *MySQLIndexBuilder {
	if b.isInvalid {
		return b
	}
	colTyp, ok := b.colExprTypes[colExpr]
	if !ok {
		b.isInvalid = true
		b.err = ErrInvalidColExpr.New(colExpr, b.idx.ID())
		return b
	}
	potentialRanges := make([]MySQLRangeColumnExpr, len(keys))
	for i, k := range keys {
		// if converting from float to int results in rounding, then it's empty range
		if t, ok := colTyp.(NumberType); ok && t.IsNumericType() && !t.IsFloat() {
			switch k := k.(type) {
			case float32:
				if float32(int64(k)) != k {
					potentialRanges[i] = EmptyRangeColumnExpr(colTyp)
					continue
				}
			case float64:
				if float64(int64(k)) != k {
					potentialRanges[i] = EmptyRangeColumnExpr(colTyp)
					continue
				}
			case *apd.Decimal:
				kInt, err := DecimalRound(k, 0)
				if err != nil {
					b.err = err
					return b
				}
				if k.Cmp(kInt) != 0 {
					potentialRanges[i] = EmptyRangeColumnExpr(colTyp)
					continue
				}
			}
		}

		var err error
		var inRange ConvertInRange
		k, inRange, err = b.convertKey(ctx, colTyp, keyType, k)

		if err != nil {
			b.isInvalid = true
			b.err = err
			return b
		}
		if inRange != InRange {
			potentialRanges[i] = EmptyRangeColumnExpr(colTyp)
			continue
		}

		potentialRanges[i] = ClosedRangeColumnExpr(k, k, colTyp)
	}
	b.updateCol(ctx, colExpr, potentialRanges...)
	return b
}

// NotIn represents colExpr NOT IN (keys...)
func (b *MySQLIndexBuilder) NotIn(ctx *Context, colExpr string, keyTypes []Type, keys []interface{}) *MySQLIndexBuilder {
	if b.isInvalid {
		return b
	}

	if len(keyTypes) != len(keys) {
		b.isInvalid = true
		b.err = fmt.Errorf("number of key types does not match number of keys")
		return b
	}

	for i := range keys {
		b.NotEquals(ctx, colExpr, keyTypes[i], keys[i])
	}
	return b
}

// In represents colExpr IN (keys...)
func (b *MySQLIndexBuilder) In(ctx *Context, colExpr string, keyTypes []Type, keys []interface{}) *MySQLIndexBuilder {
	if b.isInvalid {
		return b
	}

	if len(keyTypes) != len(keys) {
		b.isInvalid = true
		b.err = fmt.Errorf("number of key types does not match number of keys")
		return b
	}

	colTyp, ok := b.colExprTypes[colExpr]
	if !ok {
		b.isInvalid = true
		b.err = ErrInvalidColExpr.New(colExpr, b.idx.ID())
		return b
	}
	potentialRanges := make([]MySQLRangeColumnExpr, len(keys))
	for i, k := range keys {
		// if converting from float to int results in rounding, then it's empty range
		if t, ok := colTyp.(NumberType); ok && t.IsNumericType() && !t.IsFloat() {
			switch k := k.(type) {
			case float32:
				if float32(int64(k)) != k {
					potentialRanges[i] = EmptyRangeColumnExpr(colTyp)
					continue
				}
			case float64:
				if float64(int64(k)) != k {
					potentialRanges[i] = EmptyRangeColumnExpr(colTyp)
					continue
				}
			case *apd.Decimal:
				kInt, err := DecimalRound(k, 0)
				if err != nil {
					b.err = err
					return b
				}
				if k.Cmp(kInt) != 0 {
					potentialRanges[i] = EmptyRangeColumnExpr(colTyp)
					continue
				}
			}
		}

		var err error
		var inRange ConvertInRange
		k, inRange, err = b.convertKey(ctx, colTyp, keyTypes[i], k)
		if err != nil {
			b.isInvalid = true
			b.err = err
			return b
		}
		if inRange != InRange {
			potentialRanges[i] = EmptyRangeColumnExpr(colTyp)
			continue
		}
		potentialRanges[i] = ClosedRangeColumnExpr(k, k, colTyp)
	}
	b.updateCol(ctx, colExpr, potentialRanges...)
	return b
}

// NotEquals represents colExpr <> key.
func (b *MySQLIndexBuilder) NotEquals(ctx *Context, colExpr string, keyType Type, key interface{}) *MySQLIndexBuilder {
	if b.isInvalid {
		return b
	}
	colTyp, ok := b.colExprTypes[colExpr]
	if !ok {
		b.isInvalid = true
		b.err = ErrInvalidColExpr.New(colExpr, b.idx.ID())
		return b
	}
	// if converting from float to int results in rounding, then it's entire range (excluding nulls)
	switch k := key.(type) {
	case float32:
		if float32(int64(k)) != k {
			b.updateCol(ctx, colExpr, NotNullRangeColumnExpr(colTyp))
			return b
		}
	case float64:
		if float64(int64(k)) != k {
			b.updateCol(ctx, colExpr, NotNullRangeColumnExpr(colTyp))
			return b
		}
	case *apd.Decimal:
		kInt, err := DecimalRound(k, 0)
		if err != nil {
			b.err = err
			return b
		}
		if k.Cmp(kInt) != 0 {
			b.updateCol(ctx, colExpr, NotNullRangeColumnExpr(colTyp))
			return b
		}
	}

	// A string compared to an integer column is converted to a number, so '.1' is 0.1 and no integer equals it.
	// Converting it to the column type would give 0 and wrongly exclude 0 from the range.
	if t, ok := colTyp.(NumberType); ok && t.IsNumericType() && !t.IsFloat() {
		var s string
		switch k := key.(type) {
		case string:
			s = k
		case []byte:
			s = string(k)
		}
		if dec, _, err := apd.NewFromString(strings.TrimSpace(s)); err == nil {
			if intDec, err := DecimalRound(dec, 0); err == nil && dec.Cmp(intDec) != 0 {
				b.updateCol(ctx, colExpr, NotNullRangeColumnExpr(colTyp))
				return b
			}
		}
	}

	key, inRange, err := b.convertKey(ctx, colTyp, keyType, key)
	if err != nil {
		b.isInvalid = true
		b.err = err
		return b
	}
	if inRange != InRange {
		b.updateCol(ctx, colExpr, NotNullRangeColumnExpr(colTyp))
	} else {
		b.updateCol(ctx, colExpr, GreaterThanRangeColumnExpr(key, colTyp), LessThanRangeColumnExpr(key, colTyp))
	}
	if !b.isInvalid {
		ranges, err := SimplifyRangeColumn(ctx, b.ranges[colExpr]...)
		if err != nil {
			b.isInvalid = true
			b.err = err
			return b
		}
		if len(ranges) == 0 {
			b.isInvalid = true
			return b
		}
		b.ranges[colExpr] = ranges
	}
	return b
}

// GreaterThan represents colExpr > key.
func (b *MySQLIndexBuilder) GreaterThan(ctx *Context, colExpr string, keyType Type, key interface{}) *MySQLIndexBuilder {
	if b.isInvalid {
		return b
	}
	colTyp, ok := b.colExprTypes[colExpr]
	if !ok {
		b.isInvalid = true
		b.err = ErrInvalidColExpr.New(colExpr, b.idx.ID())
		return b
	}

	if t, ok := colTyp.(NumberType); ok && t.IsNumericType() && !t.IsFloat() {
		key = floor(key)
	}

	key, inRange, err := b.convertKey(ctx, colTyp, keyType, key)
	if err != nil {
		b.isInvalid = true
		b.err = err
		return b
	}

	switch inRange {
	case Overflow:
		b.updateCol(ctx, colExpr, EmptyRangeColumnExpr(colTyp))
	case Underflow:
		b.updateCol(ctx, colExpr, NotNullRangeColumnExpr(colTyp))
	default:
		b.updateCol(ctx, colExpr, GreaterThanRangeColumnExpr(key, colTyp))
	}
	return b
}

func isTemporalKeyType(t Type) bool {
	if t == nil {
		return false
	}
	switch t.Type() {
	case sqltypes.Date, sqltypes.Datetime, sqltypes.Timestamp, sqltypes.Time:
		return true
	}
	return false
}

// IsConvertibleKeyType checks if the key can be converted into the column type
func IsConvertibleKeyType(colType Type, keyType Type) bool {
	// TODO: check other types https://github.com/dolthub/dolt/issues/10316
	switch {
	case IsEnumType(colType):
		if IsEnumType(keyType) {
			return colType.Equals(keyType)
		}
	case IsStringType(colType):
		return !(IsNumberType(keyType) || IsDecimalType(keyType) || isTemporalKeyType(keyType))
	case isTemporalKeyType(colType):
		return !(IsNumberType(keyType) || IsDecimalType(keyType))
	case IsNumberType(colType) || IsDecimalType(colType):
		return !isTemporalKeyType(keyType)
	}
	return true
}

// convertKey converts the given key from keyType to colType, returning an error if the conversion fails.
func (b *MySQLIndexBuilder) convertKey(ctx *Context, colType Type, keyType Type, key interface{}) (interface{}, ConvertInRange, error) {
	if et, ok := colType.(ExtendedType); ok {
		return et.ConvertToType(ctx, keyType.(ExtendedType), key, 'a')
	} else {
		if !IsConvertibleKeyType(colType, keyType) {
			return nil, Overflow, ErrInvalidValueType.New(key, colType)
		}
		k, inRange, err := colType.Convert(ctx, key)
		if err != nil && !IsConvertWarning(err) {
			return nil, Overflow, err
		}
		if key != nil && k == nil {
			return nil, Overflow, ErrInvalidValueType.New(key, colType)
		}

		return k, inRange, nil
	}
}

// GreaterOrEqual represents colExpr >= key.
func (b *MySQLIndexBuilder) GreaterOrEqual(ctx *Context, colExpr string, keyType Type, key interface{}) *MySQLIndexBuilder {
	if b.isInvalid {
		return b
	}
	colTyp, ok := b.colExprTypes[colExpr]
	if !ok {
		b.isInvalid = true
		b.err = ErrInvalidColExpr.New(colExpr, b.idx.ID())
		return b
	}

	var exclude bool
	if t, ok := colTyp.(NumberType); ok && t.IsNumericType() && !t.IsFloat() {
		newKey := floor(key)
		switch key.(type) {
		case float32, float64:
			exclude = key != newKey
		case *apd.Decimal:
			exclude = key.(*apd.Decimal).Cmp(newKey.(*apd.Decimal)) != 0
		}
		key = newKey
	}

	key, inRange, err := b.convertKey(ctx, colTyp, keyType, key)
	if err != nil {
		b.isInvalid = true
		b.err = err
		return b
	}

	switch inRange {
	case Overflow:
		b.updateCol(ctx, colExpr, EmptyRangeColumnExpr(colTyp))
	case Underflow:
		b.updateCol(ctx, colExpr, NotNullRangeColumnExpr(colTyp))
	default:
		if exclude {
			b.updateCol(ctx, colExpr, GreaterThanRangeColumnExpr(key, colTyp))
		} else {
			b.updateCol(ctx, colExpr, GreaterOrEqualRangeColumnExpr(key, colTyp))
		}
	}
	return b
}

// LessThan represents colExpr < key.
func (b *MySQLIndexBuilder) LessThan(ctx *Context, colExpr string, keyType Type, key interface{}) *MySQLIndexBuilder {
	if b.isInvalid {
		return b
	}
	colType, ok := b.colExprTypes[colExpr]
	if !ok {
		b.isInvalid = true
		b.err = ErrInvalidColExpr.New(colExpr, b.idx.ID())
		return b
	}

	if t, ok := colType.(NumberType); ok && t.IsNumericType() && !t.IsFloat() {
		key = ceil(key)
	}

	key, inRange, err := b.convertKey(ctx, colType, keyType, key)
	if err != nil {
		b.isInvalid = true
		b.err = err
		return b
	}

	switch inRange {
	case Overflow:
		b.updateCol(ctx, colExpr, NotNullRangeColumnExpr(colType))
	case Underflow:
		b.updateCol(ctx, colExpr, EmptyRangeColumnExpr(colType))
	default:
		b.updateCol(ctx, colExpr, LessThanRangeColumnExpr(key, colType))
	}
	return b
}

// LessOrEqual represents colExpr <= key.
func (b *MySQLIndexBuilder) LessOrEqual(ctx *Context, colExpr string, keyType Type, key interface{}) *MySQLIndexBuilder {
	if b.isInvalid {
		return b
	}
	colType, ok := b.colExprTypes[colExpr]
	if !ok {
		b.isInvalid = true
		b.err = ErrInvalidColExpr.New(colExpr, b.idx.ID())
		return b
	}

	var exclude bool
	if t, ok := colType.(NumberType); ok && t.IsNumericType() && !t.IsFloat() {
		newKey := ceil(key)
		switch key.(type) {
		case float32, float64:
			exclude = key != newKey
		case *apd.Decimal:
			exclude = key.(*apd.Decimal).Cmp(newKey.(*apd.Decimal)) != 0
		}
		key = newKey
	}

	key, inRange, err := b.convertKey(ctx, colType, keyType, key)
	if err != nil {
		b.isInvalid = true
		b.err = err
		return b
	}

	switch inRange {
	case Overflow:
		b.updateCol(ctx, colExpr, NotNullRangeColumnExpr(colType))
	case Underflow:
		b.updateCol(ctx, colExpr, EmptyRangeColumnExpr(colType))
	default:
		if exclude {
			b.updateCol(ctx, colExpr, LessThanRangeColumnExpr(key, colType))
		} else {
			b.updateCol(ctx, colExpr, LessOrEqualRangeColumnExpr(key, colType))
		}
	}
	return b
}

// IsNull represents colExpr = nil
func (b *MySQLIndexBuilder) IsNull(ctx *Context, colExpr string) *MySQLIndexBuilder {
	if b.isInvalid {
		return b
	}
	typ, ok := b.colExprTypes[colExpr]
	if !ok {
		b.isInvalid = true
		b.err = ErrInvalidColExpr.New(colExpr, b.idx.ID())
		return b
	}
	b.updateCol(ctx, colExpr, NullRangeColumnExpr(typ))

	return b
}

// IsNotNull represents colExpr != nil
func (b *MySQLIndexBuilder) IsNotNull(ctx *Context, colExpr string) *MySQLIndexBuilder {
	if b.isInvalid {
		return b
	}
	typ, ok := b.colExprTypes[colExpr]
	if !ok {
		b.isInvalid = true
		b.err = ErrInvalidColExpr.New(colExpr, b.idx.ID())
		return b
	}
	b.updateCol(ctx, colExpr, NotNullRangeColumnExpr(typ))

	return b
}

// Ranges returns all ranges for this index builder. If the builder is in an error state then this returns nil.
func (b *MySQLIndexBuilder) Ranges(ctx *Context) MySQLRangeCollection {
	if b.err != nil {
		return nil
	}
	// An invalid builder that did not error got into a state where no columns will ever match, so we return an empty range
	if b.isInvalid {
		cets := b.idx.ColumnExpressionTypes(ctx)
		emptyRange := make(MySQLRange, len(cets))
		for i, cet := range cets {
			typ := cet.Type
			if _, ok := typ.(StringType); ok {
				typ = typ.Promote()
			}
			emptyRange[i] = EmptyRangeColumnExpr(typ)
		}
		return MySQLRangeCollection{emptyRange}
	}
	var allColumns [][]MySQLRangeColumnExpr
	for _, colExpr := range b.idx.Expressions() {
		ranges, ok := b.ranges[strings.ToLower(colExpr)]
		if !ok {
			// An index builder is guaranteed to cover the first n expressions, so if we hit an expression that we do
			// not have an entry for then we've hit all the ranges.
			break
		}
		allColumns = append(allColumns, ranges)
	}

	// In the builder ranges map we store multiple column expressions per column, however we want all permutations to
	// be their own range, so here we're creating a new range for every permutation.
	colCounts := make([]int, len(allColumns))
	permutation := make([]int, len(allColumns))
	for i, rangeColumn := range allColumns {
		colCounts[i] = len(rangeColumn)
	}
	var ranges MySQLRangeCollection
	exit := false
	for !exit {
		exit = true
		currentRange := make(MySQLRange, len(allColumns))
		for colIdx, exprCount := range colCounts {
			permutation[colIdx] = (permutation[colIdx] + 1) % exprCount
			if permutation[colIdx] != 0 {
				exit = false
				break
			}
		}
		for colIdx, exprIdx := range permutation {
			currentRange[colIdx] = allColumns[colIdx][exprIdx]
		}
		isempty, err := currentRange.IsEmpty(ctx)
		if err != nil {
			b.err = err
			return nil
		}
		if !isempty {
			ranges = append(ranges, currentRange)
		}
	}
	if len(ranges) == 0 {
		cets := b.idx.ColumnExpressionTypes(ctx)
		emptyRange := make(MySQLRange, len(cets))
		for i, cet := range cets {
			emptyRange[i] = EmptyRangeColumnExpr(cet.Type.Promote())
		}
		return MySQLRangeCollection{emptyRange}
	}
	return ranges
}

// Build constructs a new IndexLookup based on the ranges that have been built internally by this builder.
func (b *MySQLIndexBuilder) Build(ctx *Context) (IndexLookup, error) {
	if b.err != nil {
		return emptyLookup, b.err
	} else {
		ranges := b.Ranges(ctx)
		if len(ranges) == 0 {
			return emptyLookup, nil
		}
		return IndexLookup{Index: b.idx, Ranges: ranges}, nil
	}
}

// updateCol updates the internal columns with the given ranges by intersecting each given range with each existing
// range. That means that each given range is treated as an OR with respect to the other given ranges. If multiple
// ranges are to be intersected with respect to one another, multiple calls to updateCol should be made.
func (b *MySQLIndexBuilder) updateCol(ctx *Context, colExpr string, potentialRanges ...MySQLRangeColumnExpr) {
	if len(potentialRanges) == 0 {
		return
	}

	currentRanges, ok := b.ranges[colExpr]
	if !ok {
		b.ranges[colExpr] = potentialRanges
		return
	}

	var newRanges []MySQLRangeColumnExpr
	for _, currentRange := range currentRanges {
		for _, potentialRange := range potentialRanges {
			newRange, ok, err := currentRange.TryIntersect(ctx, potentialRange)
			if err != nil {
				b.isInvalid = true
				if !ErrInvalidValue.Is(err) {
					b.err = err
				}
				return
			}
			if ok {
				isempty, err := newRange.IsEmpty(ctx)
				if err != nil {
					b.isInvalid = true
					b.err = err
					return
				}
				if !isempty {
					newRanges = append(newRanges, newRange)
				}
			}
		}
	}

	// If we end up with zero ranges then we had an impossible combination, such as (x < 1 AND x > 1)
	if len(newRanges) == 0 {
		b.isInvalid = true
		return
	}
	b.ranges[colExpr] = newRanges
}

// SpatialIndexBuilder is like the MySQLIndexBuilder, but spatial
type SpatialIndexBuilder struct {
	idx Index
	typ Type
	rng MySQLRangeColumnExpr
}

func NewSpatialIndexBuilder(ctx *Context, idx Index) *SpatialIndexBuilder {
	return &SpatialIndexBuilder{idx: idx, typ: idx.ColumnExpressionTypes(ctx)[0].Type}
}

func (b *SpatialIndexBuilder) AddRange(lower, upper interface{}) *SpatialIndexBuilder {
	b.rng = MySQLRangeColumnExpr{
		LowerBound: Below{
			Key: lower,
			Typ: b.typ,
		},
		UpperBound: Above{
			Key: upper,
			Typ: b.typ,
		},
		Typ: b.typ,
	}
	return b
}

func (b *SpatialIndexBuilder) Build() (IndexLookup, error) {
	return IndexLookup{
		Index:           b.idx,
		Ranges:          MySQLRangeCollection{{b.rng}},
		IsSpatialLookup: true,
	}, nil
}

// EqualityIndexBuilder is a range builder builds equality expressions
// more quickly than the default builder
type EqualityIndexBuilder struct {
	idx   Index
	rng   MySQLRange
	empty bool
}

func NewEqualityIndexBuilder(idx Index) *EqualityIndexBuilder {
	return &EqualityIndexBuilder{idx: idx, rng: make(MySQLRange, len(idx.Expressions()))}
}

// AddEquality represents colExpr = key.
// TODO: For IN expressions, we should pass all of them in the same AddEquality call.
func (b *EqualityIndexBuilder) AddEquality(ctx *Context, colIdx int, k interface{}) error {
	if b.empty {
		return nil
	}
	if colIdx >= len(b.rng) {
		return fmt.Errorf("invalid index for building index lookup")
	}
	if b.rng[colIdx].UpperBound != nil {
		return fmt.Errorf("redundant restriction on index column")
	}

	typ := b.idx.ColumnExpressionTypes(ctx)[colIdx].Type
	// if converting from float to int results in rounding, then it's empty range
	if t, ok := typ.(NumberType); ok && t.IsNumericType() && !t.IsFloat() {
		f, c := floor(k), ceil(k)
		switch k.(type) {
		case float32, float64:
			if f != c {
				b.empty = true
				return nil
			}
		case *apd.Decimal:
			if f.(*apd.Decimal).Cmp(c.(*apd.Decimal)) != 0 {
				b.empty = true
				return nil
			}
		}
	}

	var err error
	var inRange ConvertInRange
	k, inRange, err = typ.Convert(ctx, k)
	if err != nil {
		return err
	}
	if inRange != InRange {
		b.empty = true
		return nil
	}
	b.rng[colIdx] = ClosedRangeColumnExpr(k, k, typ)

	return nil
}

func (b *EqualityIndexBuilder) Build(ctx *Context) (IndexLookup, error) {
	if b.empty {
		for i, cet := range b.idx.ColumnExpressionTypes(ctx) {
			b.rng[i] = EmptyRangeColumnExpr(cet.Type)
		}
	}
	return IndexLookup{
		Index:        b.idx,
		Ranges:       MySQLRangeCollection{b.rng},
		IsEmptyRange: b.empty,
	}, nil
}
