package function

import (
	"errors"
	"fmt"
	"time"

	"github.com/dolthub/vitess/go/mysql"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/planbuilder/dateparse"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// StrToDate defines the built-in function STR_TO_DATE(str, format)
type StrToDate struct {
	Date   sql.Expression
	Format sql.Expression
}

var _ sql.FunctionExpression = (*StrToDate)(nil)
var _ sql.CollationCoercible = (*StrToDate)(nil)

// NewStrToDate constructs a new function expression from the given child expressions.
func NewStrToDate(ctx *sql.Context, arg1, arg2 sql.Expression) sql.Expression {
	return &StrToDate{
		Date:   arg1,
		Format: arg2,
	}
}

func (s *StrToDate) FunctionName() string {
	return "str_to_date"
}

// Description implements sql.FunctionExpression
func (s *StrToDate) Description() string {
	return "parses the date/datetime/timestamp expression according to the format specifier."
}

// Resolved returns whether the node is resolved.
func (s *StrToDate) Resolved() bool {
	dateResolved := s.Date == nil || s.Date.Resolved()
	formatResolved := s.Format == nil || s.Format.Resolved()
	return dateResolved && formatResolved
}

func (s *StrToDate) String() string {
	return fmt.Sprintf("%s(%s,%s)", s.FunctionName(), s.Date, s.Format)
}

// Type returns the expression type based on the format argument when constant,
// or DATETIME(6) when the format is non-constant or NULL.
func (s *StrToDate) Type(ctx *sql.Context) sql.Type {
	if lit, ok := s.Format.(*expression.Literal); ok {
		val := lit.Value()
		if val == nil {
			return types.DatetimeMaxPrecision
		}
		if formatStr, ok := val.(string); ok {
			return typeFromFormatInfo(dateparse.ClassifyFormat(formatStr))
		}
		evalCtx := throwawayFormatEvalContext(ctx)
		formatStr, _, err := types.ConvertToString(evalCtx, val, types.LongBlob, nil)
		if err != nil {
			return types.DatetimeMaxPrecision
		}
		return typeFromFormatInfo(dateparse.ClassifyFormat(formatStr))
	}

	if !isConstantFormatExpr(ctx, s.Format) {
		return types.DatetimeMaxPrecision
	}
	evalCtx := throwawayFormatEvalContext(ctx)
	format, err := s.Format.Eval(evalCtx, nil)
	if err != nil || format == nil {
		return types.DatetimeMaxPrecision
	}
	formatStr, _, err := types.ConvertToString(evalCtx, format, types.LongBlob, nil)
	if err != nil {
		return types.DatetimeMaxPrecision
	}

	return typeFromFormatInfo(dateparse.ClassifyFormat(formatStr))
}

func typeFromFormatInfo(info dateparse.FormatInfo) sql.Type {
	switch info.Kind {
	case dateparse.FormatKindDatetime:
		if info.Fractional {
			return types.DatetimeMaxPrecision
		}
		return types.Datetime
	case dateparse.FormatKindTime:
		if info.Fractional {
			return types.TimeMaxPrecision
		}
		return types.Time
	default:
		return types.Date
	}
}

func throwawayFormatEvalContext(ctx *sql.Context) *sql.Context {
	if ctx != nil && ctx.Session != nil && ctx.Session.EngineVariables() != nil {
		return sql.NewContextWithVariables(ctx, ctx.Session.EngineVariables())
	}
	return sql.NewEmptyContext()
}

func isConstantFormatExpr(ctx *sql.Context, expr sql.Expression) bool {
	if expr == nil || !expr.Resolved() {
		return false
	}
	if _, ok := expr.(*expression.Literal); ok {
		return true
	}
	isConst := true
	sql.Inspect(ctx, expr, func(_ *sql.Context, e sql.Expression) bool {
		if e == nil {
			return false
		}
		switch e.(type) {
		case *expression.GetField,
			*expression.UserVar,
			*expression.SystemVar,
			*expression.ProcedureParam,
			*expression.BindVar,
			*expression.UnresolvedColumn:
			isConst = false
			return false
		default:
			if _, ok := e.(sql.ExpressionWithNodes); ok {
				isConst = false
				return false
			}
			if nonDet, ok := e.(sql.NonDeterministicExpression); ok && nonDet.IsNonDeterministic() {
				isConst = false
				return false
			}
			if _, ok := e.(sql.Aggregation); ok {
				isConst = false
				return false
			}
			if _, ok := e.(sql.WindowAggregation); ok {
				isConst = false
				return false
			}
		}
		return true
	})
	return isConst
}

// CollationCoercibility implements the interface sql.CollationCoercible.
func (*StrToDate) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 5
}

// IsNullable returns whether the expression can be null.
func (s *StrToDate) IsNullable(ctx *sql.Context) bool {
	return true
}

// Children returns the children expressions of this expression.
func (s *StrToDate) Children() []sql.Expression {
	return []sql.Expression{s.Date, s.Format}
}

func (s *StrToDate) WithChildren(ctx *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	if len(children) != 2 {
		return nil, sql.ErrInvalidArgumentNumber.New("STR_TO_DATE", 2, len(children))
	}
	return NewStrToDate(ctx, children[0], children[1]), nil
}

// Eval evaluates the given row and returns a result.
func (s *StrToDate) Eval(ctx *sql.Context, row sql.Row) (interface{}, error) {
	date, err := s.Date.Eval(ctx, row)
	if err != nil {
		return nil, err
	}
	if date == nil {
		return nil, nil
	}

	format, err := s.Format.Eval(ctx, row)
	if err != nil {
		return nil, err
	}
	if format == nil {
		return nil, nil
	}

	dateStr, _, err := types.ConvertToString(ctx, date, types.LongBlob, nil)
	if err != nil {
		return nil, err
	}

	formatStr, _, err := types.ConvertToString(ctx, format, types.LongBlob, nil)
	if err != nil {
		return nil, err
	}

	parsed, err := dateparse.ParseDateWithFormat(dateStr, formatStr)
	if err != nil {
		var pe *dateparse.ParseError
		if errors.As(err, &pe) {
			ctx.WarnStrict(mysql.ErrWrongValueForType, "Incorrect %s value: '%s' for function %s", pe.ValueKind, pe.Input, s.FunctionName())
		} else {
			ctx.WarnStrict(mysql.ErrWrongValueForType, "Incorrect datetime value: '%s' for function %s", dateStr, s.FunctionName())
		}
		return nil, nil
	}

	var resType sql.Type = types.DatetimeMaxPrecision
	if isConstantFormatExpr(ctx, s.Format) {
		resType = typeFromFormatInfo(dateparse.ClassifyFormat(formatStr))
	}
	sqlMode := sql.LoadSqlMode(ctx)
	if types.IsTimespan(resType) {
		noZeroInDate := sqlMode.ModeEnabled(sql.NO_ZERO_IN_DATE) || sqlMode.ModeEnabled(sql.TRADITIONAL)
		if noZeroInDate && parsed.Day != 0 && (parsed.Year == 0 || parsed.Month == 0) {
			ctx.WarnStrict(mysql.ErrWrongValueForType, "Incorrect datetime value: '%s' for function %s", dateStr, s.FunctionName())
			return nil, nil
		}
		if parsed.HasTrailing {
			ctx.WarnStrict(mysql.ERTruncatedWrongValue, "Truncated incorrect time value: '%s'", dateStr)
		}
		hours := int64(parsed.Day)*24 + int64(parsed.Hour)
		totalMicros := hours*types.MicrosPerHour +
			int64(parsed.Minute)*types.MicrosPerMin +
			int64(parsed.Second)*types.MicrosPerSec +
			int64(parsed.Microsecond)
		return types.Timespan(totalMicros), nil
	}

	noZeroDate := sqlMode.ModeEnabled(sql.NO_ZERO_DATE) || sqlMode.ModeEnabled(sql.TRADITIONAL)
	allZeroDate := parsed.Year == 0 && parsed.Month == 0 && parsed.Day == 0
	if allZeroDate {
		if noZeroDate {
			ctx.WarnStrict(mysql.ErrWrongValueForType, "Incorrect datetime value: '%s' for function %s", dateStr, s.FunctionName())
			return nil, nil
		}
		if parsed.HasTrailing {
			warnStrToDateTruncated(ctx, resType, dateStr)
		}
		return time.Date(0, 0, 0, parsed.Hour, parsed.Minute, parsed.Second, parsed.Microsecond*1000, time.UTC), nil
	}
	if parsed.Month == 0 || parsed.Day == 0 {
		// time.Time cannot represent partial dates with zero month or zero day.
		ctx.WarnStrict(mysql.ErrWrongValueForType, "Incorrect datetime value: '%s' for function %s", dateStr, s.FunctionName())
		return nil, nil
	}
	if parsed.Year == 0 && noZeroDate {
		ctx.WarnStrict(mysql.ErrWrongValueForType, "Incorrect datetime value: '%s' for function %s", dateStr, s.FunctionName())
		return nil, nil
	}

	if parsed.HasTrailing {
		warnStrToDateTruncated(ctx, resType, dateStr)
	}

	return time.Date(
		parsed.Year,
		time.Month(parsed.Month),
		parsed.Day,
		parsed.Hour,
		parsed.Minute,
		parsed.Second,
		parsed.Microsecond*1000,
		time.UTC,
	), nil
}

func warnStrToDateTruncated(ctx *sql.Context, resType sql.Type, dateStr string) {
	kind := "datetime"
	if types.IsDateType(resType) {
		kind = "date"
	} else if types.IsTimespan(resType) {
		kind = "time"
	}
	ctx.WarnStrict(mysql.ERTruncatedWrongValue, "Truncated incorrect %s value: '%s'", kind, dateStr)
}
