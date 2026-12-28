package function

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/go-mysql-server/sql/variables"
)

func TestStrToDate(t *testing.T) {
	setupTimezone(t)

	testCases := [...]struct {
		name     string
		dateStr  string
		fmtStr   string
		expected interface{}
	}{
		{"standard", "Dec 26, 2000 2:13:15", "%b %e, %Y %T", time.Date(2000, time.December, 26, 2, 13, 15, 0, time.UTC)},
		{"ymd", "20240101", "%Y%m%d", time.Date(2024, time.January, 1, 0, 0, 0, 0, time.UTC)},
		{"ymd", "2024121", "%Y%m%d", time.Date(2024, time.December, 1, 0, 0, 0, 0, time.UTC)},
		{"ymd", "20241301", "%Y%m%d", nil},
		{"ymd", "20240001", "%Y%m%d", nil},
		{"ymd-with-time", "2024010203:04:05", "%Y%m%d%T", time.Date(2024, time.January, 2, 3, 4, 5, 0, time.UTC)},
		{"ymd-with-time", "202408122:03:04", "%Y%m%d%T", time.Date(2024, time.August, 12, 2, 3, 4, 0, time.UTC)},
		{"ymd-invalid-feb", "20240231", "%Y%m%d", nil},
		{"microseconds-right-pad", "2003-01-02 10:11:12.5", "%Y-%m-%d %H:%i:%s.%f", time.Date(2003, time.January, 2, 10, 11, 12, 500000000, time.UTC)},
		{"microseconds-truncate", "2003-01-02 10:11:12.123456789", "%Y-%m-%d %H:%i:%s.%f", time.Date(2003, time.January, 2, 10, 11, 12, 123456000, time.UTC)},
		{"compact-datetime", "20030102101112", "%Y%m%d%H%i%s", time.Date(2003, time.January, 2, 10, 11, 12, 0, time.UTC)},
		{"short-input", "2003-01-02", "%Y-%m-%d %H:%i:%s", time.Date(2003, time.January, 2, 0, 0, 0, 0, time.UTC)},
		{"partial-date-year-month", "200910", "%Y%m", nil},
		{"partial-date-month-day", "Jan 3", "%b %e", nil},
	}

	for _, tt := range testCases {
		ctx := sql.NewEmptyContext()
		f := NewStrToDate(
			ctx,
			expression.NewGetField(0, types.Text, "", true),
			expression.NewGetField(1, types.Text, "", true),
		)
		t.Run(tt.name, func(t *testing.T) {
			dtime := eval(t, f, sql.NewRow(tt.dateStr, tt.fmtStr))
			require.Equal(t, tt.expected, dtime)
		})
		req := require.New(t)
		req.True(f.IsNullable(ctx))
	}
}

func TestStrToDateBinaryArgs(t *testing.T) {
	setupTimezone(t)

	testCases := [...]struct {
		name     string
		date     interface{}
		format   interface{}
		expected interface{}
	}{
		{
			name:     "binary date",
			date:     []byte("Dec 26, 2000 2:13:15"),
			format:   "%b %e, %Y %T",
			expected: time.Date(2000, time.December, 26, 2, 13, 15, 0, time.UTC),
		},
		{
			name:     "binary format",
			date:     "20240101",
			format:   []byte("%Y%m%d"),
			expected: time.Date(2024, time.January, 1, 0, 0, 0, 0, time.UTC),
		},
		{
			name:     "binary date and format",
			date:     []byte("20240101"),
			format:   []byte("%Y%m%d"),
			expected: time.Date(2024, time.January, 1, 0, 0, 0, 0, time.UTC),
		},
		{
			name:     "numeric date",
			date:     int64(20240101),
			format:   "%Y%m%d",
			expected: time.Date(2024, time.January, 1, 0, 0, 0, 0, time.UTC),
		},
		{name: "binary date unparseable", date: []byte{0xFF, 0xD8, 0xFF, 0xE0}, format: "%h:%i:%s"},
	}

	for _, tt := range testCases {
		ctx := sql.NewEmptyContext()
		f := NewStrToDate(
			ctx,
			expression.NewGetField(0, types.Blob, "", true),
			expression.NewGetField(1, types.Text, "", true),
		)
		t.Run(tt.name, func(t *testing.T) {
			dtime := eval(t, f, sql.NewRow(tt.date, tt.format))
			require.Equal(t, tt.expected, dtime)
		})
	}
}

func TestStrToDateFailure(t *testing.T) {
	setupTimezone(t)

	testCases := [...]struct {
		name    string
		dateStr string
		fmtStr  string
	}{
		{"standard", "BadMonth 26, 2000 2:13:15", "%b %e, %Y %T"},
	}

	for _, tt := range testCases {
		ctx := sql.NewEmptyContext()
		f := NewStrToDate(
			ctx,
			expression.NewGetField(0, types.Text, "", true),
			expression.NewGetField(1, types.Text, "", true),
		)
		t.Run(tt.name, func(t *testing.T) {
			dtime := eval(t, f, sql.NewRow(tt.dateStr, tt.fmtStr))
			require.Equal(t, nil, dtime)
		})
		req := require.New(t)
		req.True(f.IsNullable(ctx))
	}
}

func TestStrToDateTimeOnly(t *testing.T) {
	setupTimezone(t)

	testCases := []struct {
		name     string
		dateStr  string
		fmtStr   string
		sqlMode  string
		expected interface{}
	}{
		{"hms", "10:11:12", "%H:%i:%s", "", types.Timespan(10*types.MicrosPerHour + 11*types.MicrosPerMin + 12*types.MicrosPerSec)},
		{"hms_frac", "10:11:12.5", "%H:%i:%s.%f", "", types.Timespan(10*types.MicrosPerHour + 11*types.MicrosPerMin + 12*types.MicrosPerSec + 500000)},
		{"12h_pm", "01:02 PM", "%h:%i %p", "", types.Timespan(13*types.MicrosPerHour + 2*types.MicrosPerMin)},
		{"seconds_only", "9", "%s", "", types.Timespan(9 * types.MicrosPerSec)},
		{"day_hour_strict", "02 10", "%d %H", sql.DefaultSqlMode, nil},
		{"day_hour_empty_mode", "02 10", "%d %H", "", types.Timespan(58 * types.MicrosPerHour)},
		{"day_hour_34_empty_mode", "34 10", "%d %H", "", types.Timespan(826 * types.MicrosPerHour)},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			ctx := sql.NewContextWithVariables(t.Context(), variables.NewEngineVariables())
			require.NoError(t, ctx.Session.SetSessionVariable(ctx, sql.SqlModeSessionVar, tt.sqlMode))
			f := NewStrToDate(
				ctx,
				expression.NewLiteral(tt.dateStr, types.Text),
				expression.NewLiteral(tt.fmtStr, types.Text),
			)
			val, err := f.Eval(ctx, nil)
			require.NoError(t, err)
			require.Equal(t, tt.expected, val)
		})
	}

	t.Run("non_constant_format_time_only_is_null_in_strict_mode", func(t *testing.T) {
		ctx := sql.NewContextWithVariables(t.Context(), variables.NewEngineVariables())
		f := NewStrToDate(
			ctx,
			expression.NewGetField(0, types.Text, "", true),
			expression.NewGetField(1, types.Text, "", true),
		)
		val, err := f.Eval(ctx, sql.NewRow("10:11:12", "%H:%i:%s"))
		require.NoError(t, err)
		require.Nil(t, val)
	})
}

func TestStrToDateZeroDates(t *testing.T) {
	setupTimezone(t)

	testCases := []struct {
		name     string
		dateStr  string
		fmtStr   string
		sqlMode  string
		expected interface{}
	}{
		{"all_zero_strict", "0000-00-00", "%Y-%m-%d", sql.DefaultSqlMode, nil},
		{"all_zero_empty", "0000-00-00", "%Y-%m-%d", "", types.ZeroTime},
		{"all_zero_no_zero_in_date_only", "0000-00-00", "%Y-%m-%d", sql.NO_ZERO_IN_DATE, types.ZeroTime},
		{"all_zero_no_zero_date", "0000-00-00", "%Y-%m-%d", sql.NO_ZERO_DATE, nil},
		{"year_zero_strict", "Jan 3", "%b %e", sql.DefaultSqlMode, nil},
		{"year_zero_empty", "Jan 3", "%b %e", "", time.Date(0, time.January, 3, 0, 0, 0, 0, time.UTC)},
		{"year_zero_ymd_empty", "0000-01-02", "%Y-%m-%d", "", time.Date(0, time.January, 2, 0, 0, 0, 0, time.UTC)},
		{"year_zero_no_zero_date", "0000-01-02", "%Y-%m-%d", sql.NO_ZERO_DATE, nil},
		{"partial_year_month_strict", "200910", "%Y%m", sql.DefaultSqlMode, nil},
		{"partial_year_month_empty", "200910", "%Y%m", "", nil},
		{"partial_year_only_empty", "2003", "%Y", "", nil},
		{"partial_month_zero_empty", "2003-00-02", "%Y-%m-%d", "", nil},
		{"partial_day_zero_empty", "2003-01-00", "%Y-%m-%d", "", nil},
		{"no_specifiers_strict", "abc", "abc", sql.DefaultSqlMode, nil},
		{"no_specifiers_empty", "abc", "abc", "", types.ZeroTime},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			ctx := sql.NewContextWithVariables(t.Context(), variables.NewEngineVariables())
			require.NoError(t, ctx.Session.SetSessionVariable(ctx, sql.SqlModeSessionVar, tt.sqlMode))
			f := NewStrToDate(
				ctx,
				expression.NewLiteral(tt.dateStr, types.Text),
				expression.NewLiteral(tt.fmtStr, types.Text),
			)
			val, err := f.Eval(ctx, nil)
			require.NoError(t, err)
			require.Equal(t, tt.expected, val)
		})
	}
}

func TestStrToDateWarnings(t *testing.T) {
	setupTimezone(t)

	tests := []struct {
		name        string
		dateStr     string
		fmtStr      string
		wantCode    int
		wantMessage string
	}{
		{
			name:        "invalid_calendar_date",
			dateStr:     "2003-02-31",
			fmtStr:      "%Y-%m-%d",
			wantCode:    1411,
			wantMessage: "Incorrect datetime value: '2003-02-31' for function str_to_date",
		},
		{
			name:        "invalid_in_T_specifier",
			dateStr:     "2003-01-02 10:11:xx",
			fmtStr:      "%Y-%m-%d %T",
			wantCode:    1411,
			wantMessage: "Incorrect time value: '10:11:xx' for function str_to_date",
		},
		{
			name:        "invalid_in_r_specifier",
			dateStr:     "2003-01-02 10:11:12 xx",
			fmtStr:      "%Y-%m-%d %r",
			wantCode:    1411,
			wantMessage: "Incorrect time value: '10:11:12 xx' for function str_to_date",
		},
		{
			name:        "no_specifiers_strict",
			dateStr:     "abc",
			fmtStr:      "abc",
			wantCode:    1411,
			wantMessage: "Incorrect datetime value: 'abc' for function str_to_date",
		},
		{
			name:        "trailing_date",
			dateStr:     "2003-01-02 junk",
			fmtStr:      "%Y-%m-%d",
			wantCode:    1292,
			wantMessage: "Truncated incorrect date value: '2003-01-02 junk'",
		},
		{
			name:        "trailing_datetime_microseconds",
			dateStr:     "2003-01-02 10:11:12.123456789",
			fmtStr:      "%Y-%m-%d %H:%i:%s.%f",
			wantCode:    1292,
			wantMessage: "Truncated incorrect datetime value: '2003-01-02 10:11:12.123456789'",
		},
		{
			name:        "trailing_time",
			dateStr:     "10:11:12 junk",
			fmtStr:      "%H:%i:%s",
			wantCode:    1292,
			wantMessage: "Truncated incorrect time value: '10:11:12 junk'",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := sql.NewContextWithVariables(t.Context(), variables.NewEngineVariables())
			f := NewStrToDate(
				ctx,
				expression.NewLiteral(tt.dateStr, types.Text),
				expression.NewLiteral(tt.fmtStr, types.Text),
			)
			_, err := f.Eval(ctx, nil)
			require.NoError(t, err)
			warns := ctx.Session.Warnings()
			require.Len(t, warns, 1)
			require.Equal(t, tt.wantCode, warns[0].Code)
			require.Equal(t, tt.wantMessage, warns[0].Message)
		})
	}
}

func TestStrToDateType(t *testing.T) {
	ctx := sql.NewContextWithVariables(t.Context(), variables.NewEngineVariables())
	dateArg := expression.NewLiteral("2003-01-02", types.Text)

	concatFmt, err := NewConcat(ctx,
		expression.NewLiteral("%Y-", types.Text),
		expression.NewLiteral("%m-%d", types.Text),
	)
	require.NoError(t, err)

	concatFracFmt, err := NewConcat(ctx,
		expression.NewLiteral("%H:%i:%s.", types.Text),
		expression.NewLiteral("%f", types.Text),
	)
	require.NoError(t, err)

	tests := []struct {
		name     string
		format   sql.Expression
		expected sql.Type
	}{
		{"date", expression.NewLiteral("%Y-%m-%d", types.Text), types.Date},
		{"datetime", expression.NewLiteral("%Y-%m-%d %H:%i:%s", types.Text), types.Datetime},
		{"datetime6", expression.NewLiteral("%Y-%m-%d %H:%i:%s.%f", types.Text), types.DatetimeMaxPrecision},
		{"time", expression.NewLiteral("%H:%i:%s", types.Text), types.Time},
		{"time6", expression.NewLiteral("%H:%i:%s.%f", types.Text), types.TimeMaxPrecision},
		{"day_and_hour_is_time", expression.NewLiteral("%d %H", types.Text), types.Time},
		{"day_and_frac_is_time6", expression.NewLiteral("%d %f", types.Text), types.TimeMaxPrecision},
		{"day_only_is_date", expression.NewLiteral("%d", types.Text), types.Date},
		{"ampm_only_is_date", expression.NewLiteral("%p", types.Text), types.Date},
		{"no_specifiers_is_date", expression.NewLiteral("abc", types.Text), types.Date},
		{"unknown_spec_ignored", expression.NewLiteral("%Y-%m-%d %q", types.Text), types.Date},
		{"trailing_percent_ignored", expression.NewLiteral("%Y-%m-%d%", types.Text), types.Date},
		{"double_percent_H_is_date", expression.NewLiteral("%%H", types.Text), types.Date},
		{"constant_concat_date", concatFmt, types.Date},
		{"constant_concat_time6", concatFracFmt, types.TimeMaxPrecision},
		{"null_format", expression.NewLiteral(nil, types.Null), types.DatetimeMaxPrecision},
		{"column_format", expression.NewGetField(0, types.Text, "f", true), types.DatetimeMaxPrecision},
		{"user_var_format", expression.NewUserVar("fmt"), types.DatetimeMaxPrecision},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fn := NewStrToDate(ctx, dateArg, tt.format)
			require.True(t, tt.expected.Equals(fn.Type(ctx)), "expected %s, got %s", tt.expected, fn.Type(ctx))
		})
	}

	t.Run("constant_format_type_does_not_leak_warnings", func(t *testing.T) {
		warnCtx := sql.NewContextWithVariables(t.Context(), variables.NewEngineVariables())
		// Cast of "1a" to signed emits warning 1292 when evaluated.
		cond := expression.NewConvert(expression.NewLiteral("1a", types.Text), types.Int64, expression.ConvertToSigned)
		ifFmt := NewIf(warnCtx, cond, expression.NewLiteral("%Y-%m-%d", types.Text), expression.NewLiteral("%H:%i:%s", types.Text))
		fn := NewStrToDate(warnCtx, dateArg, ifFmt)

		require.True(t, types.Date.Equals(fn.Type(warnCtx)))
		require.Empty(t, warnCtx.Session.Warnings())

		val, err := fn.Eval(warnCtx, nil)
		require.NoError(t, err)
		require.Equal(t, time.Date(2003, time.January, 2, 0, 0, 0, 0, time.UTC), val)
		require.Len(t, warnCtx.Session.Warnings(), 1)
	})
}

func setupTimezone(t *testing.T) {
	loc, err := time.LoadLocation("America/Chicago")
	if err != nil {
		t.Fatal(err)
	}
	old := time.Local
	time.Local = loc
	t.Cleanup(func() { time.Local = old })
}
