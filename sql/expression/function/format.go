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

package function

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/cockroachdb/apd/v3"
	"golang.org/x/text/language"
	"golang.org/x/text/message"
	"golang.org/x/text/number"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// Format function returns a result of NumValue rounded to NumDecimalPlaces as a string.
type Format struct {
	NumValue         sql.Expression
	NumDecimalPlaces sql.Expression
	Locale           sql.Expression
}

var _ sql.FunctionExpression = (*Format)(nil)
var _ sql.CollationCoercible = (*Format)(nil)

// NewFormat returns a new Format expression.
func NewFormat(ctx *sql.Context, args ...sql.Expression) (sql.Expression, error) {
	var numValue, numDecimalPlaces, locale sql.Expression
	switch len(args) {
	case 2:
		numValue = args[0]
		numDecimalPlaces = args[1]
		locale = nil
	case 3:
		numValue = args[0]
		numDecimalPlaces = args[1]
		locale = args[2]
	default:
		return nil, sql.ErrInvalidArgumentNumber.New("FORMAT", "2 or 3", len(args))
	}
	return &Format{numValue, numDecimalPlaces, locale}, nil
}

// FunctionName implements sql.FunctionExpression
func (f *Format) FunctionName() string {
	return "format"
}

// Description implements sql.FunctionExpression
func (f *Format) Description() string {
	return "returns a number formatted to specified number of decimal places."
}

// Type implements the Expression interface.
func (f *Format) Type(ctx *sql.Context) sql.Type { return types.LongText }

// CollationCoercibility implements the interface sql.CollationCoercible.
func (*Format) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return ctx.GetCollation(), 4
}

// IsNullable implements the Expression interface.
func (f *Format) IsNullable(ctx *sql.Context) bool {
	return f.NumValue.IsNullable(ctx) || f.NumDecimalPlaces.IsNullable(ctx) || (f.Locale != nil && f.Locale.IsNullable(ctx))
}

func (f *Format) String() string {
	if f.Locale == nil {
		return fmt.Sprintf("%s(%s,%s)", f.FunctionName(), f.NumValue, f.NumDecimalPlaces)
	}
	return fmt.Sprintf("%s(%s,%s,%s)", f.FunctionName(), f.NumValue, f.NumDecimalPlaces, f.Locale)
}

// Eval implements the Expression interface.
func (f *Format) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	numVal, err := f.NumValue.Eval(ctx, row)
	if err != nil {
		return nil, err
	}
	if numVal == nil {
		return nil, nil
	}
	// Integers and decimals are formatted from their exact value. Everything else goes through a double, as in MySQL.
	var exactValue *apd.Decimal
	var numValue float64
	switch numVal.(type) {
	case int8, int16, int32, int64, uint8, uint16, uint32, uint64, *apd.Decimal:
		dec, _, err := types.InternalDecimalType.Convert(ctx, numVal)
		if err != nil {
			return nil, err
		}
		exactValue = dec.(*apd.Decimal)
	default:
		numVal, _, err = types.Float64.Convert(ctx, numVal)
		if err != nil {
			ctx.Warn(1292, "Truncated incorrect DOUBLE value: %s", numVal)
		}
		if numVal == nil {
			return nil, nil
		}
		numValue = numVal.(float64)
	}

	numDP, err := f.NumDecimalPlaces.Eval(ctx, row)
	if err != nil {
		return nil, err
	}
	numDP, _, err = types.Float64.Convert(ctx, numDP)
	if err != nil {
		ctx.Warn(1292, "Truncated incorrect DOUBLE value: %s", numDP)
	}
	if numDP == nil {
		return nil, nil
	}
	numDecimalPlaces := numDP.(float64)
	numDecimalPlaces = math.Round(numDecimalPlaces)

	// MySQL clamps numDecimalPlaces in [0, 30]
	numDecimalPlaces = max(0, numDecimalPlaces)
	numDecimalPlaces = min(30, numDecimalPlaces)

	locale := language.English
	if f.Locale != nil {
		loc, lErr := f.Locale.Eval(ctx, row)
		if lErr != nil {
			return nil, lErr
		}
		loc, _, err := types.Text.Convert(ctx, loc)
		if err != nil {
			return nil, err
		}
		if loc == nil {
			ctx.Warn(1649, "Unknown Locale: 'NULL'")
		} else {
			locStr := loc.(string)
			locale, err = language.Parse(locStr)
			if err != nil {
				ctx.Warn(1649, "Unknown Locale: %s", loc)
				locale = language.English
			}
		}
	}

	var rounded *apd.Decimal
	if exactValue != nil {
		rounded, err = sql.DecimalRound(exactValue, int32(numDecimalPlaces))
		if err != nil {
			return nil, err
		}
	} else {
		// One way to round to a decimal place is to shift the number up by the desired decimal position, round to the
		// nearest integer, and then shift back down.
		// For example, we have 5.855 and want to round to 2 decimal places.
		// In this case, numValue = 5.855 and numDecimalPlaces = 2
		// round(numValue * 10^numDecimalPlaces) / 10^numDecimalPlaces
		// round(5.855 * 10^2) / 10^2
		// round(5.855 * 100) / 100
		// round(585.5) / 100
		// 586 / 100
		// 5.86
		//TODO: this can introduce rounding errors that don't show up in MySQL when the decimal places are larger than the input due to precision errors
		roundedValue := math.Round(numValue*math.Pow(10.0, numDecimalPlaces)) / math.Pow(10.0, numDecimalPlaces)
		rounded = types.DecimalFromFloat64(roundedValue)
	}

	// FORMAT(-5.932887e-08, 2);     		==> -0.00
	// FORMAT(-0.00000005932887, 2); 		==> 0.00
	// will return 0.00 for both cases
	var negative string
	if rounded.Sign() < 0 {
		negative = "-"
	}
	str := new(apd.Decimal).Abs(rounded).Text('f')
	wholeStr, fractionStr, _ := strings.Cut(str, ".")

	p := message.NewPrinter(locale)
	formattedWhole := groupDigits(p, wholeStr)
	if numDecimalPlaces == 0 {
		return fmt.Sprintf("%s%s", negative, formattedWhole), nil
	}

	decimalChar := p.Sprintf("%v", number.Decimal(1.5))
	if len(fractionStr) < int(numDecimalPlaces) {
		rp := int(numDecimalPlaces) - len(fractionStr)
		fractionStr += strings.Repeat("0", rp)
	}

	result := fmt.Sprintf("%s%s%s%s", negative, formattedWhole, decimalChar[1:2], fractionStr)
	return result, nil
}

// groupDigits separates the digits of a whole number into groups the way the printer's locale does. The printer only
// formats numbers that fit into an int64, so for longer numbers the grouping is read from how it prints a 19-digit one.
func groupDigits(p *message.Printer, digits string) string {
	if n, err := strconv.ParseInt(digits, 10, 64); err == nil {
		return p.Sprintf("%v", number.Decimal(n))
	}
	pattern := p.Sprintf("%v", number.Decimal(int64(1111111111111111111)))
	groups := strings.FieldsFunc(pattern, func(r rune) bool { return r != '1' })
	if len(groups) < 2 {
		return digits
	}
	separator := strings.TrimLeft(pattern, "1")
	separator = separator[:strings.Index(separator, "1")]

	var parts []string
	for size := len(groups[len(groups)-1]); len(digits) > size; size = len(groups[len(groups)-2]) {
		parts = append([]string{digits[len(digits)-size:]}, parts...)
		digits = digits[:len(digits)-size]
	}
	return strings.Join(append([]string{digits}, parts...), separator)
}

// Resolved implements the Expression interface.
func (f *Format) Resolved() bool {
	if f.Locale == nil {
		return f.NumValue.Resolved() && f.NumDecimalPlaces.Resolved()
	}
	return f.NumValue.Resolved() && f.NumDecimalPlaces.Resolved() && f.Locale.Resolved()
}

// Children implements the Expression interface.
func (f *Format) Children() []sql.Expression {
	if f.Locale == nil {
		return []sql.Expression{f.NumValue, f.NumDecimalPlaces}
	}
	return []sql.Expression{f.NumValue, f.NumDecimalPlaces, f.Locale}
}

// WithChildren implements the Expression interface.
func (f *Format) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if (len(children) == 2 && f.Locale == nil) || (len(children) == 3 && f.Locale != nil) {
		return NewFormat(ctx, children...)
	}
	return nil, sql.ErrInvalidChildrenNumber.New(f, len(children), 2)
}
