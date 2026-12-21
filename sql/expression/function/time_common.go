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
	"time"

	"github.com/dolthub/vitess/go/mysql"
	"gopkg.in/src-d/go-errors.v1"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// ErrTimeUnexpectedlyNil is thrown when a function encounters and unexpectedly nil time
var ErrTimeUnexpectedlyNil = errors.NewKind("time in function '%s' unexpectedly nil")

// ErrUnknownType is thrown when a function encounters and unknown type
var ErrUnknownType = errors.NewKind("function '%s' encountered unknown type %T")

// ErrTooHighPrecision is thrown when a function is given a fractional seconds precision that is larger than the maximum supported
var ErrTooHighPrecision = errors.NewKind("Too-big precision %d for '%s'. Maximum is %d.")

// getDate converts |val| to a datetime value, returning a nil value and warning the session if it cannot be converted.
func getDate(ctx *sql.Context, val any) (any, error) {
	if val == nil {
		return nil, nil
	}

	date, _, err := types.DatetimeMaxPrecision.Convert(ctx, val)
	if err != nil {
		ctx.Warn(mysql.ERTruncatedWrongValue, "%s", err.Error())
		return nil, nil
	}

	return date, nil
}

// getDatePart evaluates the child expression of |u| as a date and returns the part of it extracted by |f|.
func getDatePart(ctx *sql.Context,
	u expression.UnaryExpressionStub,
	row sql.Row,
	f func(any) any) (any, error) {
	val, err := u.Child.Eval(ctx, row)
	if err != nil {
		return nil, err
	}

	date, err := getDate(ctx, val)
	if err != nil && !sql.HandleConvertWarning(ctx, err) {
		return nil, err
	}
	if date == nil {
		return nil, nil
	}

	part := f(date)
	if part == nil {
		ctx.Warn(mysql.ERTruncatedWrongValue, "%s", sql.ErrTruncatedIncorrect.New("datetime", val).Error())
	}
	return part, nil
}

// minFullTimestampLength is the length from which MySQL tries to read a string as a DATETIME before it reads it as a TIME.
const minFullTimestampLength = 12

// getTimePart evaluates the child expression of |u| and returns the part of it extracted by |f| from its microseconds
// since midnight, ignoring the sign. Like MySQL, it reads the value as a TIME, so '10:11:12' and '-01:02:03' work, except
// for strings long enough to hold a full DATETIME, such as '20240229123456'. If the value is neither a TIME nor a
// DATETIME, it returns a nil value and warns the session.
func getTimePart(ctx *sql.Context,
	u expression.UnaryExpressionStub,
	row sql.Row,
	f func(micros int64) any) (any, error) {
	val, err := u.Child.Eval(ctx, row)
	if err != nil || val == nil {
		return nil, err
	}
	val, err = sql.UnwrapAny(ctx, val)
	if err != nil {
		return nil, err
	}
	if b, ok := val.([]byte); ok {
		val = string(b)
	}

	s, isString := val.(string)
	if isString && len(s) >= minFullTimestampLength {
		if date, _, err := types.DatetimeMaxPrecision.Convert(ctx, s); err == nil {
			return f(microsOfDay(date.(time.Time))), nil
		}
	}
	if !isString || s != "" {
		if timespan, err := types.TimeMaxPrecision.ConvertToTimespan(val); err == nil {
			micros := timespan.AsMicroseconds()
			return f(max(micros, -micros)), nil
		}
	}
	date, err := getDate(ctx, val)
	if err != nil || date == nil {
		return nil, err
	}
	return f(microsOfDay(date.(time.Time))), nil
}

// microsOfDay returns the microseconds between midnight and the time of day of |t|.
func microsOfDay(t time.Time) int64 {
	hours, mins, secs := t.Clock()
	return int64(hours)*types.MicrosPerHour + int64(mins)*types.MicrosPerMin + int64(secs)*types.MicrosPerSec +
		int64(t.Nanosecond())/int64(time.Microsecond)
}

// datePartFunc converts |fn| into a function that extracts a part of a date value, passing nil values through untouched.
func datePartFunc(fn func(time.Time) any) func(any) any {
	return func(v any) any {
		if v == nil {
			return nil
		}

		return fn(v.(time.Time))
	}
}

var (
	year = datePartFunc(func(t time.Time) any {
		if t.Equal(types.ZeroTime) {
			return 0
		}
		return t.Year()
	})
	month = datePartFunc(func(t time.Time) any {
		if t.Equal(types.ZeroTime) {
			return 0
		}
		return int(t.Month())
	})
	day = datePartFunc(func(t time.Time) any {
		if t.Equal(types.ZeroTime) {
			return 0
		}
		return t.Day()
	})
	weekday = datePartFunc(func(t time.Time) any {
		if t.Equal(types.ZeroTime) {
			return nil
		}
		return (int(t.Weekday()) + 6) % 7
	})
	hour      = datePartFunc(func(t time.Time) any { return t.Hour() })
	dayOfWeek = datePartFunc(func(t time.Time) any {
		if t.Equal(types.ZeroTime) {
			return nil
		}
		return int(t.Weekday()) + 1
	})
	dayOfYear = datePartFunc(func(t time.Time) any {
		if t.Equal(types.ZeroTime) {
			return nil
		}
		return t.YearDay()
	})
	quarter = datePartFunc(func(t time.Time) any {
		if t.Equal(types.ZeroTime) {
			return 0
		}
		return (int(t.Month())-1)/3 + 1
	})
	minute      = func(micros int64) any { return int(micros / types.MicrosPerMin % 60) }
	second      = func(micros int64) any { return int(micros / types.MicrosPerSec % 60) }
	microsecond = func(micros int64) any { return uint64(micros % types.MicrosPerSec) }
)

// SessionTimeZone returns a MySQL timezone offset string for the value of @@session_time_zone. If the session
// timezone is set to SYSTEM, then the system timezone offset is calculated and returned.
func SessionTimeZone(ctx *sql.Context) (string, error) {
	sessionTimeZoneVar, err := ctx.GetSessionVariable(ctx, "time_zone")
	if err != nil {
		return "", err
	}

	sessionTimeZone, ok := sessionTimeZoneVar.(string)
	if !ok {
		return "", fmt.Errorf("invalid type for @@session.time_zone: %T", sessionTimeZoneVar)
	}

	if sessionTimeZone == "SYSTEM" {
		sessionTimeZone = sql.SystemTimezoneOffset()
	}
	return sessionTimeZone, nil
}
