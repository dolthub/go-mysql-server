package dateparse

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestParseDate(t *testing.T) {
	setupTimezone(t)

	tests := [...]struct {
		name     string
		date     string
		format   string
		expected ParsedDateTime
	}{
		{"simple", "Jan 3, 2000", "%b %e, %Y", ParsedDateTime{Year: 2000, Month: 1, Day: 3}},
		{"simple_with_spaces", "Nov  03 ,   2000", "%b %e, %Y", ParsedDateTime{Year: 2000, Month: 11, Day: 3}},
		{"simple_with_spaces_2", "Dec  15 ,   2000", "%b %e, %Y", ParsedDateTime{Year: 2000, Month: 12, Day: 15}},
		{"reverse", "2023/Feb/ 1", "%Y/%b/%e", ParsedDateTime{Year: 2023, Month: 2, Day: 1}},
		{"reverse_with_spaces", " 2023 /Apr/ 01  ", "%Y/%b/%e", ParsedDateTime{Year: 2023, Month: 4, Day: 1}},
		{"weekday_thu", "Thu, Aug 5, 2021", "%a, %b %e, %Y", ParsedDateTime{Year: 2021, Month: 8, Day: 5}},
		{"weekday_fri", "Fri, Aug 6, 2021", "%a, %b %e, %Y", ParsedDateTime{Year: 2021, Month: 8, Day: 6}},
		{"weekday_sat", "Sat, Aug 7, 2021", "%a, %b %e, %Y", ParsedDateTime{Year: 2021, Month: 8, Day: 7}},
		{"weekday_sun", "Sun, Aug 8, 2021", "%a, %b %e, %Y", ParsedDateTime{Year: 2021, Month: 8, Day: 8}},
		{"weekday_mon", "Mon, Aug 9, 2021", "%a, %b %e, %Y", ParsedDateTime{Year: 2021, Month: 8, Day: 9}},
		{"weekday_tue", "Tue, Aug 10, 2021", "%a, %b %e, %Y", ParsedDateTime{Year: 2021, Month: 8, Day: 10}},
		{"weekday_wed", "Wed, Aug 11, 2021", "%a, %b %e, %Y", ParsedDateTime{Year: 2021, Month: 8, Day: 11}},

		{"time_only", "22:23:00", "%H:%i:%s", ParsedDateTime{Hour: 22, Minute: 23}},
		{"with_time", "Sep 3, 22:23:00 2000", "%b %e, %H:%i:%s %Y", ParsedDateTime{Year: 2000, Month: 9, Day: 3, Hour: 22, Minute: 23}},
		{"with_pm", "May 3, 10:23:00 PM 2000", "%b %e, %h:%i:%s %p %Y", ParsedDateTime{Year: 2000, Month: 5, Day: 3, Hour: 22, Minute: 23}},
		{"lowercase_pm", "Jul 3, 10:23:00 pm 2000", "%b %e, %h:%i:%s %p %Y", ParsedDateTime{Year: 2000, Month: 7, Day: 3, Hour: 22, Minute: 23}},
		{"with_am", "Mar 3, 10:23:00 am 2000", "%b %e, %h:%i:%s %p %Y", ParsedDateTime{Year: 2000, Month: 3, Day: 3, Hour: 10, Minute: 23}},
		{"midnight", "12:00 AM", "%h:%i %p", ParsedDateTime{Hour: 0, Minute: 0}},
		{"noon", "12:00 PM", "%h:%i %p", ParsedDateTime{Hour: 12, Minute: 0}},

		{"month_number", "1 3, 10:23:00 pm 2000", "%c %e, %h:%i:%s %p %Y", ParsedDateTime{Year: 2000, Month: 1, Day: 3, Hour: 22, Minute: 23}},

		{"day_with_suffix", "Jun 3rd, 10:23:00 pm 2000", "%b %D, %h:%i:%s %p %Y", ParsedDateTime{Year: 2000, Month: 6, Day: 3, Hour: 22, Minute: 23}},
		{"day_with_suffix_2", "Oct 21st, 10:23:00 pm 2000", "%b %D, %h:%i:%s %p %Y", ParsedDateTime{Year: 2000, Month: 10, Day: 21, Hour: 22, Minute: 23}},
		{"day_without_suffix", "2003-01-5", "%Y-%m-%D", ParsedDateTime{Year: 2003, Month: 1, Day: 5}},
		{"with_timestamp", "01/02/2003, 12:13:14", "%c/%d/%Y, %T", ParsedDateTime{Year: 2003, Month: 1, Day: 2, Hour: 12, Minute: 13, Second: 14}},
		{"timestamp_with_spaces", "2003-01-02 10 : 11 : 12", "%Y-%m-%d %T", ParsedDateTime{Year: 2003, Month: 1, Day: 2, Hour: 10, Minute: 11, Second: 12}},

		{"month_number_2digit", "03: 3, 20", "%m: %e, %y", ParsedDateTime{Year: 2020, Month: 3, Day: 3}},
		{"month_name", "march: 3, 20", "%M: %e, %y", ParsedDateTime{Year: 2020, Month: 3, Day: 3}},
		{"month_prefix", "2 Sept 2003", "%d %M %Y", ParsedDateTime{Year: 2003, Month: 9, Day: 2}},
		{"month_prefix_short", "2 Ja 2003", "%d %b %Y", ParsedDateTime{Year: 2003, Month: 1, Day: 2}},
		{"two_digit_date", "january: 3, 20", "%M: %e, %y", ParsedDateTime{Year: 2020, Month: 1, Day: 3}},
		{"two_digit_date_1970", "september: 3, 70", "%M: %e, %y", ParsedDateTime{Year: 1970, Month: 9, Day: 3}},
		{"two_digit_date_2069", "may: 3, 69", "%M: %e, %y", ParsedDateTime{Year: 2069, Month: 5, Day: 3}},

		{"four_digit_Y_two_digit_input", "03-01-02", "%Y-%m-%d", ParsedDateTime{Year: 2003, Month: 1, Day: 2}},
		{"four_digit_Y_one_digit_input", "3-01-02", "%Y-%m-%d", ParsedDateTime{Year: 2003, Month: 1, Day: 2}},
		{"four_digit_Y_three_digit_input", "003-01-02", "%Y-%m-%d", ParsedDateTime{Year: 3, Month: 1, Day: 2}},
		{"four_digit_Y_padded", "0003-01-02", "%Y-%m-%d", ParsedDateTime{Year: 3, Month: 1, Day: 2}},

		{"microseconds_314", "01/02/99 314", "%m/%e/%y %f", ParsedDateTime{Year: 1999, Month: 1, Day: 2, Microsecond: 314000}},
		{"microseconds_5", "2003-01-02 10:11:12.5", "%Y-%m-%d %H:%i:%s.%f", ParsedDateTime{Year: 2003, Month: 1, Day: 2, Hour: 10, Minute: 11, Second: 12, Microsecond: 500000}},
		{"microseconds_0012", "2003-01-02 10:11:12.0012", "%Y-%m-%d %H:%i:%s.%f", ParsedDateTime{Year: 2003, Month: 1, Day: 2, Hour: 10, Minute: 11, Second: 12, Microsecond: 1200}},
		{"microseconds_overflow_trailing", "2003-01-02 10:11:12.123456789", "%Y-%m-%d %H:%i:%s.%f", ParsedDateTime{Year: 2003, Month: 1, Day: 2, Hour: 10, Minute: 11, Second: 12, Microsecond: 123456, HasTrailing: true}},
		{"microseconds_missing_after_dot", "2003-01-02 10:11:12.", "%Y-%m-%d %H:%i:%s.%f", ParsedDateTime{Year: 2003, Month: 1, Day: 2, Hour: 10, Minute: 11, Second: 12}},

		{"compact_datetime", "20030102101112", "%Y%m%d%H%i%s", ParsedDateTime{Year: 2003, Month: 1, Day: 2, Hour: 10, Minute: 11, Second: 12}},
		{"compact_c_e", "20031202", "%Y%c%e", ParsedDateTime{Year: 2003, Month: 12, Day: 2}},
		{"compact_julian_year", "0601999", "%j%Y", ParsedDateTime{Year: 1999, Month: 3, Day: 1}},

		{"short_input_time", "2003-01-02", "%Y-%m-%d %H:%i:%s", ParsedDateTime{Year: 2003, Month: 1, Day: 2}},
		{"short_input_T", "2003-01-02 10:11", "%Y-%m-%d %T", ParsedDateTime{Year: 2003, Month: 1, Day: 2, Hour: 10, Minute: 11}},
		{"short_input_r_no_ampm", "2003-01-02 10:11:12", "%Y-%m-%d %r", ParsedDateTime{Year: 2003, Month: 1, Day: 2, Hour: 10, Minute: 11, Second: 12}},
		{"short_input_unreached_trailing_percent", "Jan 3", "%b %e %", ParsedDateTime{Month: 1, Day: 3}},
		{"short_input_unreached_unknown_spec", "Jan 3", "%b %e %L", ParsedDateTime{Month: 1, Day: 3}},

		{"hour_number", "01/02/99 5:14", "%m/%e/%y %h:%i", ParsedDateTime{Year: 1999, Month: 1, Day: 2, Hour: 5, Minute: 14}},
		{"hour_number_2", "01/02/99 5:14", "%m/%e/%y %I:%i", ParsedDateTime{Year: 1999, Month: 1, Day: 2, Hour: 5, Minute: 14}},
		{"timestamp", "01/02/99 05:14:12 PM", "%m/%e/%y %r", ParsedDateTime{Year: 1999, Month: 1, Day: 2, Hour: 17, Minute: 14, Second: 12}},
		{"date_with_seconds", "01/02/99 57", "%m/%e/%y %S", ParsedDateTime{Year: 1999, Month: 1, Day: 2, Second: 57}},

		{"date_by_year_offset", "100 20", "%j %y", ParsedDateTime{Year: 2020, Month: 4, Day: 9}},
		{"date_by_year_offset_singledigit_year", "100 5", "%j %y", ParsedDateTime{Year: 2005, Month: 4, Day: 10}},
		{"date_by_year_offset_roll_year", "2003 366", "%Y %j", ParsedDateTime{Year: 2004, Month: 1, Day: 1}},
		{"date_by_year_offset_999", "2003 999", "%Y %j", ParsedDateTime{Year: 2005, Month: 9, Day: 25}},
		{"date_by_year_offset_trailing", "2003 1000", "%Y %j", ParsedDateTime{Year: 2003, Month: 4, Day: 10, HasTrailing: true}},
		{"date_by_year_offset_year_zero_under_366", "0000 365", "%Y %j", ParsedDateTime{}},
		{"date_by_year_offset_year_zero_roll_366", "0000 366", "%Y %j", ParsedDateTime{Year: 1, Month: 1, Day: 1}},
		{"date_by_year_offset_year_zero_roll_367", "0000 367", "%Y %j", ParsedDateTime{Year: 1, Month: 1, Day: 2}},
		{"date_by_year_offset_year_zero_roll_731", "0000 731", "%Y %j", ParsedDateTime{Year: 2, Month: 1, Day: 1}},
		{"date_by_year_offset_no_year_roll_366", "366", "%j", ParsedDateTime{Year: 1, Month: 1, Day: 1}},

		{"plus_sign", "2003-+1-02", "%Y-%m-%d", ParsedDateTime{Year: 2003, Month: 1, Day: 2}},
		{"partial_no_year", "Jan 3", "%b %e", ParsedDateTime{Month: 1, Day: 3}},
		{"partial_no_day", "Jan 2000", "%b %Y", ParsedDateTime{Year: 2000, Month: 1}},
		{"day_of_month_and_day_of_year", "Jan 3, 100 2000", "%b %e, %j %Y", ParsedDateTime{Year: 2000, Month: 4, Day: 9}},
		{"trailing_literal_percent", "2003-01-02%", "%Y-%m-%d%", ParsedDateTime{Year: 2003, Month: 1, Day: 2}},
		{"trailing_junk", "2003-01-02 junk", "%Y-%m-%d", ParsedDateTime{Year: 2003, Month: 1, Day: 2, HasTrailing: true}},
		{"leap_year_2004", "2004-02-29", "%Y-%m-%d", ParsedDateTime{Year: 2004, Month: 2, Day: 29}},
		{"leap_year_2000", "2000-02-29", "%Y-%m-%d", ParsedDateTime{Year: 2000, Month: 2, Day: 29}},

		{"weekday_full_name", "Thursday 2 Jan 2003", "%W %d %b %Y", ParsedDateTime{Year: 2003, Month: 1, Day: 2}},
		{"weekday_full_prefix", "Sund 15 MAY 2001", "%W %d %b %Y", ParsedDateTime{Year: 2001, Month: 5, Day: 15}},
		{"weekday_numeric", "4 2003-01-02", "%w %Y-%m-%d", ParsedDateTime{Year: 2003, Month: 1, Day: 2}},

		{"week_XVW", "2013 32 Tuesday", "%X %V %W", ParsedDateTime{Year: 2013, Month: 8, Day: 13}},
		{"week_XVW_roll", "2013 53 Tuesday", "%X %V %W", ParsedDateTime{Year: 2014, Month: 1, Day: 7}},
		{"week_xvW", "2013 32 Tuesday", "%x %v %W", ParsedDateTime{Year: 2013, Month: 8, Day: 6}},
		{"week_xvW_w1", "2004 1 Monday", "%x %v %W", ParsedDateTime{Year: 2003, Month: 12, Day: 29}},
		{"week_YUW_w0", "2013 0 Tuesday", "%Y %U %W", ParsedDateTime{Year: 2013, Month: 1, Day: 1}},
		{"week_YuW_w0", "2013 0 Tuesday", "%Y %u %W", ParsedDateTime{Year: 2012, Month: 12, Day: 25}},
		{"week_compact_XV_W", "200442 Monday", "%X%V %W", ParsedDateTime{Year: 2004, Month: 10, Day: 18}},
		{"week_compact_XV_a", "200442 Tue", "%X%V %a", ParsedDateTime{Year: 2004, Month: 10, Day: 19}},
		{"week_XVw", "2013 32 2", "%X %V %w", ParsedDateTime{Year: 2013, Month: 8, Day: 13}},
		{"week_xvw_sun", "2013 32 0", "%x %v %w", ParsedDateTime{Year: 2013, Month: 8, Day: 11}},
		{"week_without_weekday_keeps_md", "2003 4 01 02", "%Y %U %m %d", ParsedDateTime{Year: 2003, Month: 1, Day: 2}},
		{"week_two_digit_X_not_expanded", "13 32 Tuesday", "%X %V %W", ParsedDateTime{Year: 13, Month: 8, Day: 13}},

		{"class_specs_all", "2003-....01ABCD-02 10:11:12.0012", "%Y-%.%m%@-%d %H:%i:%S.%f", ParsedDateTime{Year: 2003, Month: 1, Day: 2, Hour: 10, Minute: 11, Second: 12, Microsecond: 1200}},
		{"class_specs_empty_skip", "2003-01-02", "%Y-%.%m%@-%d%#", ParsedDateTime{Year: 2003, Month: 1, Day: 2}},
		{"class_spec_digits", "12345-2003-01-02", "%#-%Y-%m-%d", ParsedDateTime{Year: 2003, Month: 1, Day: 2}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			actual, err := ParseDateWithFormat(tt.date, tt.format)
			require.NoError(t, err)
			require.Equal(t, tt.expected, actual)
		})
	}
}

func TestParseDateTwelveHourClock(t *testing.T) {
	setupTimezone(t)

	tests := [...]struct {
		name     string
		date     string
		format   string
		expected ParsedDateTime
	}{
		{"pm_afternoon", "01:02 PM", "%h:%i %p", ParsedDateTime{Hour: 13, Minute: 2}},
		{"pm_noon", "12:02 PM", "%h:%i %p", ParsedDateTime{Hour: 12, Minute: 2}},
		{"pm_late", "11:02 PM", "%h:%i %p", ParsedDateTime{Hour: 23, Minute: 2}},
		{"am_morning", "01:02 AM", "%h:%i %p", ParsedDateTime{Hour: 1, Minute: 2}},
		{"am_midnight", "12:02 AM", "%h:%i %p", ParsedDateTime{Hour: 0, Minute: 2}},
		{"pm_lowercase", "01:02 pm", "%h:%i %p", ParsedDateTime{Hour: 13, Minute: 2}},
		{"capital_i_specifier", "01:02 PM", "%I:%i %p", ParsedDateTime{Hour: 13, Minute: 2}},
		{"lowercase_l_specifier", "1:02 PM", "%l:%i %p", ParsedDateTime{Hour: 13, Minute: 2}},

		{"r_pm", "05:14:12 PM", "%r", ParsedDateTime{Hour: 17, Minute: 14, Second: 12}},
		{"r_am", "05:14:12 AM", "%r", ParsedDateTime{Hour: 5, Minute: 14, Second: 12}},
		{"r_noon", "12:14:12 PM", "%r", ParsedDateTime{Hour: 12, Minute: 14, Second: 12}},
		{"r_midnight", "12:14:12 AM", "%r", ParsedDateTime{Hour: 0, Minute: 14, Second: 12}},

		{"twelve_without_marker", "12:34", "%h:%i", ParsedDateTime{Hour: 0, Minute: 34}},
		{"one_without_marker", "01:34", "%h:%i", ParsedDateTime{Hour: 1, Minute: 34}},

		{"pm_with_date", "May 3, 10:23:00 PM 2000", "%b %e, %h:%i:%s %p %Y", ParsedDateTime{Year: 2000, Month: 5, Day: 3, Hour: 22, Minute: 23}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			actual, err := ParseDateWithFormat(tt.date, tt.format)
			require.NoError(t, err)
			require.Equal(t, tt.expected, actual)
		})
	}
}

func TestParseDateErrors(t *testing.T) {
	setupTimezone(t)

	tests := [...]struct {
		name   string
		date   string
		format string
	}{
		{"thirteen_pm", "13:02 PM", "%h:%i %p"},
		{"zero_am", "00:02 AM", "%h:%i %p"},
		{"thirteen_no_marker", "13:02", "%h:%i"},
		{"zero_no_marker", "00:02", "%I:%i"},
		{"r_thirteen", "13:14:12 PM", "%r"},

		{"24hour_time_with_pm", "May 3, 10:23:00 PM 2000", "%b %e, %H:%i:%s %p %Y"},
		{"24hour_H_fraction_with_pm", "23:02:03.123 PM", "%H:%i:%s.%f %p"},
		{"24hour_k_with_pm", "23 PM", "%k %p"},
		{"24hour_k_minutes_with_pm", "23:02:03 PM", "%k:%i:%s %p"},
		{"24hour_T_with_pm", "23:02:03 PM", "%T %p"},
		{"24hour_T_with_am", "01:02:03 AM", "%T %p"},
		{"24hour_T_marker_first", "PM 23:02:03", "%p %T"},
		{"p_before_12h", "PM 01:02", "%p %h:%i"},
		{"p_alone", "PM", "%p"},

		{"feb_29_non_leap", "2003-02-29", "%Y-%m-%d"},
		{"feb_29_century", "1900-02-29", "%Y-%m-%d"},
		{"feb_29_year_zero", "0000-02-29", "%Y-%m-%d"},
		{"feb_31", "2003-02-31", "%Y-%m-%d"},
		{"apr_31", "2003-04-31", "%Y-%m-%d"},
		{"month_13", "2003-13-02", "%Y-%c-%d"},
		{"hour_24", "2003-01-02 24:00:00", "%Y-%m-%d %H:%i:%s"},
		{"minute_60", "2003-01-02 10:60:00", "%Y-%m-%d %H:%i:%s"},
		{"second_60", "2003-01-02 10:00:60", "%Y-%m-%d %H:%i:%s"},
		{"T_minute_61", "2003-01-02 10:61:59", "%Y-%m-%d %T"},
		{"day_of_year_0", "2003 0", "%Y %j"},
		{"day_of_year_overflow", "9999 400", "%Y %j"},

		{"double_percent", "2003%01%02", "%Y%%%m%%%d"},
		{"unknown_spec_reached", "2003-01-02 x", "%Y-%m-%d %L"},
		{"ambiguous_month_prefix", "2 J 2003", "%d %M %Y"},
		{"negative_sign", "-2003-01-02", "%Y-%m-%d"},
		{"negative_fraction", "2003-01-02 10:11:12.-5", "%Y-%m-%d %H:%i:%s.%f"},

		{"literal_mismatch", "a", "b"},
		{"bad_numeral", "abc", "%e"},
		{"bad_month", "1 Jen, 2000", "%e %b, %Y"},
		{"bad_weekday", "Ten 1 Jan, 2000", "%a %e %b, %Y"},
		{"invalid_number_hour", "0021:12:14", "%T"},
		{"invalid_number_hour_2", "0012:12:14", "%r"},

		{"weekday_numeric_7", "7 2003-01-02", "%w %Y-%m-%d"},
		{"weekday_full_ambiguous", "S 2 Jan 2003", "%W %d %b %Y"},
		{"week_V_zero", "2013 0 Tuesday", "%X %V %W"},
		{"week_v_zero", "2013 0 Tuesday", "%x %v %W"},
		{"week_54", "2013 54 Tuesday", "%X %V %W"},
		{"week_U_54", "2013 54 Tuesday", "%Y %U %W"},
		{"week_Y_with_V", "2013 32 Tue", "%Y %V %a"},
		{"week_X_with_U", "2013 32 Tue", "%X %U %a"},
		{"week_X_with_v", "2013 32 Tue", "%X %v %a"},
		{"week_x_with_V", "2013 32 Tue", "%x %V %a"},
		{"week_year_zero", "0000 1 Sunday", "%X %V %W"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseDateWithFormat(tt.date, tt.format)
			require.Error(t, err)
		})
	}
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
