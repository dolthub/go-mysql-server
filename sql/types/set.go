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
	"context"
	"fmt"
	"math"
	"math/bits"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/cockroachdb/apd/v3"
	"github.com/dolthub/vitess/go/sqltypes"
	"github.com/dolthub/vitess/go/vt/proto/query"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/encodings"
	"github.com/dolthub/go-mysql-server/sql/values"
)

const (
	// SetTypeMaxElements returns the maximum number of elements for the Set type.
	SetTypeMaxElements = 64
)

var (
	setValueType = reflect.TypeOf(uint64(0))
)

type SetType struct {
	hashedValToBit        map[uint64]uint64
	valToBit              map[string]uint64
	members               []string
	maxResponseByteLength uint32
	collation             sql.CollationID
}

var _ sql.SetType = SetType{}
var _ sql.TypeWithCollation = SetType{}
var _ sql.CollationCoercible = SetType{}

// CreateSetType creates a SetType.
func CreateSetType(values []string, collation sql.CollationID) (sql.SetType, error) {
	if len(values) == 0 {
		return nil, fmt.Errorf("number of values may not be zero")
	}
	// A SET column can have a maximum of 64 distinct members.
	if len(values) > SetTypeMaxElements {
		return nil, fmt.Errorf("number of values is too large")
	}

	hashedValToBit := make(map[uint64]uint64)
	valToBit := make(map[string]uint64)
	members := make([]string, 0, len(values))
	var maxByteLength uint32
	maxCharLength := collation.Collation().CharacterSet.MaxLength()
	for i, value := range values {
		// SET member values should not themselves contain commas.
		if strings.Contains(value, ",") {
			return nil, fmt.Errorf("values cannot contain a comma")
		}
		if collation != sql.Collation_binary {
			// Trailing spaces are automatically deleted from SET member values in the table definition when a table is created.
			value = strings.TrimRight(value, " ")
		}

		hashedVal, err := collation.HashToUint(value)
		if err != nil {
			return nil, err
		}
		if _, ok := hashedValToBit[hashedVal]; ok {
			return nil, sql.ErrDuplicateEntrySet.New(value)
		}
		bit := uint64(1 << uint64(i))
		hashedValToBit[hashedVal] = bit
		valToBit[value] = bit
		members = append(members, value)
		maxByteLength = maxByteLength + uint32(utf8.RuneCountInString(value)*int(maxCharLength))
		if i != 0 {
			maxByteLength = maxByteLength + uint32(maxCharLength)
		}
	}
	return SetType{
		collation:             collation,
		hashedValToBit:        hashedValToBit,
		valToBit:              valToBit,
		members:               members,
		maxResponseByteLength: maxByteLength,
	}, nil
}

// MustCreateSetType is the same as CreateSetType except it panics on errors.
func MustCreateSetType(values []string, collation sql.CollationID) sql.SetType {
	et, err := CreateSetType(values, collation)
	if err != nil {
		panic(err)
	}
	return et
}

// Compare implements Type interface.
func (t SetType) Compare(ctx context.Context, a interface{}, b interface{}) (int, error) {
	if hasNulls, res := CompareNulls(a, b); hasNulls {
		return res, nil
	}

	ai, _, err := t.Convert(ctx, a)
	if err != nil {
		return 0, err
	}
	bi, _, err := t.Convert(ctx, b)
	if err != nil {
		return 0, err
	}
	au := ai.(uint64)
	bu := bi.(uint64)

	// If there's an empty string in the set, empty strings should match both 0 and an empty string bit field
	if emptyStringBitField, ok := t.emptyStringBitField(); ok {
		aIsEmptyString := isEmptyString(a)
		bIsEmptyString := isEmptyString(b)
		if aIsEmptyString {
			if bu == 0 || bu == emptyStringBitField {
				return 0, nil
			}
			return -1, nil
		}
		if bIsEmptyString {
			if au == 0 || au == emptyStringBitField {
				return 0, nil
			}
			return 1, nil
		}
	}

	if au < bu {
		return -1, nil
	} else if au > bu {
		return 1, nil
	}
	return 0, nil
}

// CompareValue implements the ValueType interface
func (t SetType) CompareValue(ctx *sql.Context, a, b sql.Value) (int, error) {
	panic("TODO: implement CompareValue for SetType")
}

// Convert implements Type interface.
// Returns the string representing the given value if applicable.
func (t SetType) Convert(ctx context.Context, v interface{}) (interface{}, sql.ConvertInRange, error) {
	if v == nil {
		return nil, sql.InRange, nil
	}

	switch value := v.(type) {
	case bool:
		if value {
			return t.Convert(ctx, uint64(1))
		}
		return t.Convert(ctx, uint64(0))
	case int:
		return t.Convert(ctx, uint64(value))
	case uint:
		return t.Convert(ctx, uint64(value))
	case int8:
		return t.Convert(ctx, uint64(value))
	case uint8:
		return t.Convert(ctx, uint64(value))
	case int16:
		return t.Convert(ctx, uint64(value))
	case uint16:
		return t.Convert(ctx, uint64(value))
	case int32:
		return t.Convert(ctx, uint64(value))
	case uint32:
		return t.Convert(ctx, uint64(value))
	case int64:
		return t.Convert(ctx, uint64(value))
	case uint64:
		if value <= t.allValuesBitField() {
			return value, sql.InRange, nil
		}
	case float32:
		return t.Convert(ctx, uint64(value))
	case float64:
		return t.Convert(ctx, uint64(value))
	case *apd.Decimal:
		return t.Convert(ctx, DecimalIntPartUint64(value))
	case string:
		ret, err := t.convertStringToBitField(value)
		return ret, sql.InRange, err
	case []byte:
		return t.Convert(ctx, string(value))
	}
	return uint64(0), sql.InRange, sql.ErrConvertingToSet.New(v)
}

// MaxTextResponseByteLength implements the Type interface
func (t SetType) MaxTextResponseByteLength(*sql.Context) uint32 {
	return t.maxResponseByteLength
}

// Equals implements the Type interface.
func (t SetType) Equals(otherType sql.Type) bool {
	ot, ok := otherType.(SetType)
	return ok && t.collation.Equals(ot.collation) && slices.Equal(t.members, ot.members)
}

// Promote implements the Type interface.
func (t SetType) Promote() sql.Type {
	return t
}

// SQL implements Type interface.
func (t SetType) SQL(ctx *sql.Context, dest []byte, v interface{}) (sqltypes.Value, error) {
	if v == nil {
		return sqltypes.NULL, nil
	}
	convertedValue, _, err := t.Convert(ctx, v)
	if err != nil {
		return sqltypes.Value{}, err
	}
	value, err := t.BitsToString(convertedValue.(uint64))
	if err != nil {
		return sqltypes.Value{}, err
	}

	resultCharset := ctx.GetCharacterSetResults()
	if resultCharset == sql.CharacterSet_Unspecified || resultCharset == sql.CharacterSet_binary {
		resultCharset = t.collation.CharacterSet()
	}
	encodedBytes, ok := resultCharset.Encoder().Encode(encodings.StringToBytes(value))
	if !ok {
		snippet := value
		if len(snippet) > 50 {
			snippet = snippet[:50]
		}
		snippet = strings.ToValidUTF8(snippet, string(utf8.RuneError))
		return sqltypes.Value{}, sql.ErrCharSetFailedToEncode.New(resultCharset.Name(), utf8.ValidString(value), snippet)
	}
	val := encodedBytes

	return sqltypes.MakeTrusted(sqltypes.Set, val), nil
}

// SQLValue implements ValueType interface.
func (t SetType) SQLValue(ctx *sql.Context, v sql.Value, dest []byte) (sqltypes.Value, error) {
	if v.IsNull() {
		return sqltypes.NULL, nil
	}

	bits := values.ReadUint64(v.Val)
	value, err := t.BitsToString(bits)
	if err != nil {
		return sqltypes.Value{}, err
	}

	resultCharset := ctx.GetCharacterSetResults()
	if resultCharset == sql.CharacterSet_Unspecified || resultCharset == sql.CharacterSet_binary {
		resultCharset = t.collation.CharacterSet()
	}

	// TODO: write append style encoder
	res, ok := resultCharset.Encoder().Encode(encodings.StringToBytes(value))
	if !ok {
		if len(value) > 50 {
			value = value[:50]
		}
		value = strings.ToValidUTF8(value, string(utf8.RuneError))
		return sqltypes.Value{}, sql.ErrCharSetFailedToEncode.New(resultCharset.Name(), utf8.ValidString(value), value)
	}

	return sqltypes.MakeTrusted(sqltypes.Set, res), nil
}

// String implements Type interface.
func (t SetType) String() string {
	return t.StringWithTableCollation(sql.Collation_Default)
}

// Type implements Type interface.
func (t SetType) Type() query.Type {
	return sqltypes.Set
}

// ValueType implements Type interface.
func (t SetType) ValueType() reflect.Type {
	return setValueType
}

// Zero implements Type interface.
func (t SetType) Zero() interface{} {
	return uint64(0)
}

// CollationCoercibility implements sql.CollationCoercible interface.
func (t SetType) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return t.collation, 4
}

// CharacterSet implements SetType interface.
func (t SetType) CharacterSet() sql.CharacterSetID {
	return t.collation.CharacterSet()
}

// Collation implements SetType interface.
func (t SetType) Collation() sql.CollationID {
	return t.collation
}

// NewReencoder implements [sql.TypeReencoder] by precomputing a per-bit
// translation table from |t| to |dstType| by member name.
//
// Stored bit positions are tied to member order, so reordering, inserting,
// removing, or re-collating members requires re-encoding by name to preserve
// logical values.
//
// Matches comma-delimited reparsing: a leading "" member is dropped, and a
// single member absent from |dstType| that parses as a valid target bitmask
// (e.g. "1" -> 1) converts numerically without truncation.
func (t SetType) NewReencoder(dstType sql.Type) (sql.Reencoder, bool) {
	dst, ok := dstType.(SetType)
	if !ok || dst.hasPrefix(t) {
		return nil, false
	}
	r := &setReencoder{
		src:         t,
		validMask:   t.allValuesBitField(),
		srcEmptyBit: t.valToBit[""],
	}
	for i, member := range t.members {
		if bit, ok := dst.lookupBit(member); ok {
			r.bitMap[i] = bit
			continue
		}
		bit := uint64(1) << uint(i)
		r.srcDroppedMask |= bit
		if num, ok := dst.parseBitmask(member); ok {
			r.bitMap[i] = num
			r.srcNumericMask |= bit
		}
	}
	return r, true
}

// FormatColumnDefault implements [sql.ColumnDefaultFormatter].
func (t SetType) FormatColumnDefault(val interface{}) (string, bool) {
	if bits, ok := val.(uint64); ok {
		s, err := t.BitsToString(bits)
		return s, err == nil
	}
	return "", false
}

type setReencoder struct {
	src         SetType
	validMask   uint64
	srcEmptyBit uint64
	// bitMap stores dst bits and numeric fallbacks (mutually exclusive).
	bitMap         [64]uint64
	srcNumericMask uint64
	srcDroppedMask uint64
}

// Reencode implements [sql.Reencoder].
func (r *setReencoder) Reencode(ctx context.Context, val any) (any, bool, error) {
	srcMask, ok := val.(uint64)
	if !ok {
		v, inRange, err := r.src.Convert(ctx, val)
		if err != nil {
			return nil, false, err
		}
		if inRange != sql.InRange {
			return uint64(0), true, nil
		}
		srcMask = v.(uint64)
	}
	if srcMask > r.validMask {
		return nil, false, sql.ErrInvalidSetValue.New(srcMask)
	}
	// Match comma-delimited reparsing: if the lowest set bit (srcMask & -srcMask)
	// is the empty-string member, drop it first so ",a" behaves like "a".
	if r.srcEmptyBit != 0 && srcMask&-srcMask == r.srcEmptyBit {
		srcMask &^= r.srcEmptyBit
	}
	// If only one member remains (OnesCount64 == 1) and it did not match by name
	// but parses as a valid target bitmask, return that numeric fallback instead
	// of truncating (TrailingZeros64 gives the member's 0-based index).
	if bits.OnesCount64(srcMask) == 1 && srcMask&r.srcNumericMask != 0 {
		return r.bitMap[bits.TrailingZeros64(srcMask)], false, nil
	}
	// Otherwise, translate every surviving member to its new bit position in
	// dst: mask out removed members (&^ srcDroppedMask), then walk set bits via
	// TrailingZeros64 and clear the lowest set bit each step (rest &= rest - 1).
	var dstMask uint64
	for rest := srcMask &^ r.srcDroppedMask; rest != 0; rest &= rest - 1 {
		dstMask |= r.bitMap[bits.TrailingZeros64(rest)]
	}
	// Any bit set in both srcMask and srcDroppedMask represents a removed member
	// that was dropped from the value, signaling truncation.
	return dstMask, srcMask&r.srcDroppedMask != 0, nil
}

// hasPrefix reports whether |t| starts with every member of |prefix| in the
// same order and with an equal collation.
func (t SetType) hasPrefix(prefix SetType) bool {
	return t.collation.Equals(prefix.collation) &&
		len(prefix.members) <= len(t.members) &&
		slices.Equal(prefix.members, t.members[:len(prefix.members)])
}

// parseBitmask parses |member| as an integer bitmask valid for |t|.
//
// It trims leading spaces, accepts '+', and maps "-0" to 0 to match
// integer-string coercion when a single unmatched SET member is reparsed
// numerically instead of truncated.
func (t SetType) parseBitmask(member string) (uint64, bool) {
	num := strings.TrimLeft(member, " ")
	if len(num) > 1 && num[0] == '-' && strings.TrimLeft(num[1:], "0") == "" {
		return 0, true
	}
	n, err := strconv.ParseUint(strings.TrimPrefix(num, "+"), 10, 64)
	return n, err == nil && n <= t.allValuesBitField()
}

// NumberOfElements implements SetType interface.
func (t SetType) NumberOfElements() uint16 {
	return uint16(len(t.members))
}

// BitsToString implements SetType interface.
func (t SetType) BitsToString(v uint64) (string, error) {
	return t.convertBitFieldToString(v)
}

// Values implements SetType interface.
func (t SetType) Values() []string {
	return slices.Clone(t.members)
}

// WithNewCollation implements sql.TypeWithCollation interface.
func (t SetType) WithNewCollation(collation sql.CollationID) (sql.Type, error) {
	return CreateSetType(t.Values(), collation)
}

// StringWithTableCollation implements sql.TypeWithCollation interface.
func (t SetType) StringWithTableCollation(tableCollation sql.CollationID) string {
	var b strings.Builder
	b.WriteString("set('")
	for i, value := range t.members {
		if i > 0 {
			b.WriteString("','")
		}
		b.WriteString(sql.StringEscaper.Replace(value))
	}
	b.WriteString("')")
	if t.CharacterSet() != tableCollation.CharacterSet() {
		b.WriteString(" CHARACTER SET ")
		b.WriteString(t.CharacterSet().String())
	}
	if t.collation != tableCollation {
		b.WriteString(" COLLATE ")
		b.WriteString(t.collation.String())
	}
	return b.String()
}

// allValuesBitField returns a bit field that references every value that the set contains.
func (t SetType) allValuesBitField() uint64 {
	valCount := uint64(len(t.members))
	if valCount == 64 {
		return math.MaxUint64
	}
	// A set with 3 values will have an upper bound of 8, or 0b1000.
	// 8 - 1 == 7, and 7 is 0b0111, which would map to every value in the set.
	return uint64(1<<valCount) - 1
}

// convertBitFieldToString converts the given bit field into the equivalent comma-delimited string.
func (t SetType) convertBitFieldToString(bitField uint64) (string, error) {
	strBuilder := strings.Builder{}
	bitEdge := 64 - bits.LeadingZeros64(bitField)
	writeCommas := false
	if bitEdge > len(t.members) {
		return "", sql.ErrTooLargeForSet.New(bitField)
	}
	for i := 0; i < bitEdge; i++ {
		if bitField&(uint64(1)<<uint(i)) != 0 {
			if writeCommas {
				strBuilder.WriteByte(',')
			} else {
				writeCommas = true
			}
			strBuilder.WriteString(t.members[i])
		}
	}
	return strBuilder.String(), nil
}

// convertStringToBitField converts the given string into a bit field.
func (t SetType) convertStringToBitField(str string) (uint64, error) {
	if str == "" {
		return 0, nil
	}
	var bitField uint64
	_, allowEmptyString := t.emptyStringBitField()
	lastI := 0
	var val string
	for i := 0; i < len(str)+1; i++ {
		if i < len(str) && str[i] != ',' {
			continue
		}

		// empty string should hash to 0, so just skip
		if lastI == i && !allowEmptyString {
			lastI = i + 1
			continue
		}
		val = str[lastI:i]
		lastI = i + 1

		if bit, ok := t.lookupBit(val); ok {
			bitField |= bit
			continue
		}

		if asUint, err := strconv.ParseUint(val, 10, 64); err == nil && !strings.Contains(str, ",") {
			if asUint == 0 {
				continue
			}
			if asUint&(asUint-1) == 0 && asUint <= t.allValuesBitField() {
				bitField |= asUint
				continue
			}
		}
		return 0, sql.ErrInvalidSetValue.New(val)
	}
	return bitField, nil
}

// lookupBit returns the bit assigned to |member| in |t|. Trailing spaces are
// ignored for non-binary collations, and collation-equivalent spellings match.
func (t SetType) lookupBit(member string) (uint64, bool) {
	if t.collation != sql.Collation_binary {
		member = strings.TrimRight(member, " ")
	}
	if bit, ok := t.valToBit[member]; ok {
		return bit, true
	}
	hashed, err := t.collation.HashToUint(member)
	if err != nil {
		return 0, false
	}
	bit, ok := t.hashedValToBit[hashed]
	return bit, ok
}

func (t SetType) emptyStringBitField() (bitField uint64, ok bool) {
	bitField, ok = t.valToBit[""]
	return bitField, ok
}

func isEmptyString(val interface{}) bool {
	switch v := val.(type) {
	case string:
		return v == ""
	}
	return false
}
