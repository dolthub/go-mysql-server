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

package function

import (
	"fmt"

	"github.com/cockroachdb/apd/v3"
	"github.com/dolthub/vitess/go/mysql"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// MakeTime constructs a time value from hours, mins, and secs arguments.
type MakeTime struct {
	hours sql.Expression
	mins  sql.Expression
	secs  sql.Expression
}

var _ sql.FunctionExpression = (*MakeTime)(nil)
var _ sql.CollationCoercible = (*MakeTime)(nil)

// NewMakeTime returns a new MakeTime expression from |hours|, |mins|, and |secs| arguments, producing a
// [types.Timespan] result.
func NewMakeTime(ctx *sql.Context, hour, minute, second sql.Expression) sql.Expression {
	return &MakeTime{
		hours: hour,
		mins:  minute,
		secs:  second,
	}
}

// FunctionName implements [sql.FunctionExpression].
func (m *MakeTime) FunctionName() string { return "maketime" }

// Description implements [sql.FunctionExpression].
func (m *MakeTime) Description() string {
	return "creates a time from the hours, mins, and secs arguments."
}

// Type implements [sql.Expression].
func (m *MakeTime) Type(ctx *sql.Context) sql.Type {
	prec, ok := timeFuncPrecFromType(m.secs.Type(ctx))
	if !ok {
		return types.TimeMaxPrecision
	}
	return types.MustCreateTimespanType(prec)
}

// CollationCoercibility implements [sql.CollationCoercible].
func (m *MakeTime) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 5
}

// IsNullable implements [sql.Expression].
func (m *MakeTime) IsNullable(ctx *sql.Context) bool { return true }

// Resolved implements [sql.Expression].
func (m *MakeTime) Resolved() bool {
	return m.hours.Resolved() && m.mins.Resolved() && m.secs.Resolved()
}

// Children implements [sql.Expression].
func (m *MakeTime) Children() []sql.Expression {
	return []sql.Expression{m.hours, m.mins, m.secs}
}

// String implements [fmt.Stringer].
func (m *MakeTime) String() string {
	return fmt.Sprintf("MAKETIME(%s, %s, %s)", m.hours, m.mins, m.secs)
}

// WithChildren implements [sql.Expression].
func (m *MakeTime) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 3 {
		return nil, sql.ErrInvalidChildrenNumber.New(m, len(children), 3)
	}
	return NewMakeTime(ctx, children[0], children[1], children[2]), nil
}

func splitSecsDec(secsMicrosDec *apd.Decimal) (secs, micros int64, overflow bool) {
	// secsDec was previously validated to be less than maxTimeSecsDec, so it can't overflow Int64
	secsDec, microsDec := new(apd.Decimal), new(apd.Decimal)
	secsMicrosDec.Modf(secsDec, microsDec)
	microsDec.Exponent += types.MaxDatetimePrecision
	microsDec, _ = sql.DecimalRound(microsDec, 0)
	secs, err := secsDec.Int64()
	if err != nil {
		return 0, 0, true
	}
	micros, err = microsDec.Int64()
	if err != nil {
		return 0, 0, true
	}
	return secs, micros, false
}

func (m *MakeTime) warning(ctx *sql.Context, hours, mins, secs int64, secsDec *apd.Decimal) {
	secsStr := secsDec.Text('f')
	if secs < 10 {
		secsStr = "0" + secsStr
	}
	warnStr := fmt.Sprintf("%02d:%02d:%s", hours, mins, secsStr)
	ctx.Warn(mysql.ERTruncatedWrongValue, "%s", sql.ErrTruncatedIncorrect.New("time", warnStr).Error())
}

// Eval implements [sql.Expression].
func (m *MakeTime) Eval(ctx *sql.Context, row sql.Row) (any, error) {
	hours, ok, err := evalInt64(ctx, m.hours, row)
	if err != nil || !ok {
		return nil, err
	}
	mins, ok, err := evalInt64(ctx, m.mins, row)
	if err != nil || !ok {
		return nil, err
	}
	if mins < 0 || mins > types.MaxMinute {
		return nil, nil
	}
	secsDec, ok, err := evalDecimal(ctx, m.secs, row)
	if err != nil || !ok {
		return nil, err
	}
	secs, micros, overflow := splitSecsDec(secsDec)
	if overflow {
		ctx.Warn(mysql.ERTruncatedWrongValue, "%s", sql.ErrTruncatedIncorrect.New("DECIMAL", secsDec.Text('f')).Error())
		return nil, nil
	}
	if secsDec.Negative || secs > types.MaxSecond {
		return nil, nil
	}
	if hours < -types.MaxTimeHour {
		m.warning(ctx, hours, mins, secs, secsDec)
		return types.MinTimespan, nil
	}
	if hours > types.MaxTimeHour {
		m.warning(ctx, hours, mins, secs, secsDec)
		return types.MaxTimespan, nil
	}

	// TODO: some repeated logic from types package
	var neg int64 = 1
	if hours < 0 {
		neg = -1
		hours = -hours
	}
	res := types.Timespan(neg * (types.MicrosPerSec*secs +
		types.MicrosPerMin*mins +
		types.MicrosPerHour*hours +
		micros))
	if res < types.MinTimespan {
		m.warning(ctx, hours, mins, secs, secsDec)
		return types.MinTimespan, nil
	}
	if res > types.MaxTimespan {
		m.warning(ctx, hours, mins, secs, secsDec)
		return types.MaxTimespan, nil
	}
	return res, nil
}
