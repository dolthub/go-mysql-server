package dateparse

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestClassifyFormat(t *testing.T) {
	tests := []struct {
		name   string
		format string
		want   FormatInfo
	}{
		{"date_ymd", "%Y-%m-%d", FormatInfo{Kind: FormatKindDate}},
		{"date_week", "%X %V %W", FormatInfo{Kind: FormatKindDate}},
		{"date_weekday_num", "%w", FormatInfo{Kind: FormatKindDate}},
		{"date_month_name", "%M", FormatInfo{Kind: FormatKindDate}},
		{"date_julian", "%j", FormatInfo{Kind: FormatKindDate}},
		{"time_hms", "%H:%i:%s", FormatInfo{Kind: FormatKindTime}},
		{"time_hms_frac", "%H:%i:%s.%f", FormatInfo{Kind: FormatKindTime, Fractional: true}},
		{"time_only_frac", "%f", FormatInfo{Kind: FormatKindTime, Fractional: true}},
		{"time_T", "%T", FormatInfo{Kind: FormatKindTime}},
		{"time_r", "%r", FormatInfo{Kind: FormatKindTime}},
		{"datetime", "%Y-%m-%d %H:%i:%s", FormatInfo{Kind: FormatKindDatetime}},
		{"datetime_frac", "%Y-%m-%d %H:%i:%s.%f", FormatInfo{Kind: FormatKindDatetime, Fractional: true}},
		{"day_and_hour_is_time", "%d %H", FormatInfo{Kind: FormatKindTime}},
		{"day_and_frac_is_time6", "%d %f", FormatInfo{Kind: FormatKindTime, Fractional: true}},
		{"day_only_is_date", "%d", FormatInfo{Kind: FormatKindDate}},
		{"e_only_is_date", "%e", FormatInfo{Kind: FormatKindDate}},
		{"D_only_is_date", "%D", FormatInfo{Kind: FormatKindDate}},
		{"ampm_only_is_date", "%p", FormatInfo{Kind: FormatKindDate}},
		{"no_specifiers_is_date", "abc", FormatInfo{Kind: FormatKindDate}},
		{"empty_is_date", "", FormatInfo{Kind: FormatKindDate}},
		{"unknown_spec_ignored", "%Y-%m-%d %q", FormatInfo{Kind: FormatKindDate}},
		{"trailing_percent_ignored", "%Y-%m-%d%", FormatInfo{Kind: FormatKindDate}},
		{"double_percent_consumes_pair", "%%H", FormatInfo{Kind: FormatKindDate}},
		{"class_specs_ignored", "%Y-%.%m%@-%d %#", FormatInfo{Kind: FormatKindDate}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, ClassifyFormat(tt.format))
		})
	}
}
