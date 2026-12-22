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
	"fmt"
	"testing"
	"time"

	"github.com/dolthub/go-mysql-server/sql"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTimeCompare(t *testing.T) {
	ctx := sql.NewEmptyContext()
	// This is here so that it doesn't pollute the namespace
	parseDuration := func(str string) time.Duration {
		d, err := time.ParseDuration(str)
		if err != nil {
			panic(err)
		}
		return d
	}

	tests := []struct {
		val1        interface{}
		val2        interface{}
		expectedCmp int
	}{
		{nil, 0, 1},
		{0, nil, -1},
		{nil, nil, 0},
		{-1, 1, -1},
		{59, -59, 1},
		{parseDuration("100ms"), 1, -1},
		{510144, parseDuration("46h32m"), 1},
		{40.134612, 40, 1},
		{"1112", 1112, 0},
		{"1112", float64(1112), 0},
		{1112, "00:11:12", 0},
		{"11:12", 111200, 0},
		{"11:12", "11:12:00", 0},
		{"11:12:00", parseDuration("11h12m"), 0},
		{"11:12:00.1234567", "11:12:00.1234569", 0},
		{"-850:00:00", "-838:59:59", 0},
		{"850:00:00", "838:59:59", 0},
		{"-838:59:59.1", "-838:59:59", 0},
		{"838:59:59.1", "838:59:59", 0},
		{1112, "00:11:12.123", -1},
		{1112.123, "00:11:12", 1},
	}

	for _, test := range tests {
		t.Run(fmt.Sprintf("%v %v", test.val1, test.val2), func(t *testing.T) {
			cmp, _ := TimeMaxPrecision.Compare(ctx, test.val1, test.val2)
			assert.Equal(t, test.expectedCmp, cmp)
		})
	}
}

func TestTimeConvert(t *testing.T) {
	ctx := sql.NewEmptyContext()
	// This is here so that it doesn't pollute the namespace
	parseDuration := func(str string) time.Duration {
		d, err := time.ParseDuration(str)
		if err != nil {
			panic(err)
		}
		return d
	}

	tests := []struct {
		val         interface{}
		expectedVal interface{}
		expectedErr bool
	}{
		{nil, nil, false},
		{int8(-1), "-00:00:01", false},
		{uint8(59), "00:00:59", false},
		{"-1", "-00:00:01", false},
		{"59", "00:00:59", false},
		{parseDuration("62h22m48s379247us"), "62:22:48.379247", false},
		{int16(1002), "00:10:02", false},
		{uint16(5958), "00:59:58", false},
		{int32(15958), "01:59:58", false},
		{uint32(3332211), "333:22:11", false},
		{int16(-1002), "-00:10:02", false},
		{int16(-5958), "-00:59:58", false},
		{int32(-15958), "-01:59:58", false},
		{int32(-3332211), "-333:22:11", false},
		{"1002", "00:10:02", false},
		{"902", "00:09:02", false},
		{902, "00:09:02", false},
		{float64(-0.25), "-00:00:00.250000", false},
		{float64(-46.25), "-00:00:46.250000", false},
		{float64(-56.75), "-00:00:56.750000", false},
		{float64(-256.75), "-00:02:56.750000", false},
		{float64(-122256.5), "-12:22:56.500000", false},
		{float64(902), "00:09:02", false},
		{"00:05:55.2", "00:05:55.200000", false},
		{"555.2", "00:05:55.200000", false},
		{555.2, "00:05:55.200000", false},
		{"5958", "00:59:58", false},
		{"15958", "01:59:58", false},
		{"3332211", "333:22:11", false},
		{float32(40.134613), "00:00:40.134613", false},
		{float64(401122.134612), "40:11:22.134612", false},
		{"40.134608", "00:00:40.134608", false},
		{"401122.134612", "40:11:22.134612", false},
		{"401122.134612585", "40:11:22.134613", false},
		{"595959.99999951", "59:59:59.999999", false},
		{"585859.999999514", "58:58:59.999999", false},
		{"40:11:22.134612585", "40:11:22.134613", false},
		{"59:59:59.9999995", "60:00:00", false},
		{"58:59:59.99999951", "58:59:59.999999", false},
		{"58:58:59.999999514", "58:58:59.999999", false},
		{"11:12", "11:12:00", false},
		{"-850:00:00", "-838:59:59", true},
		{"850:00:00", "838:59:59", true},
		{"1000:00:00", "838:59:59", true},
		{"-838:59:59.1", "-838:59:59", true},
		{"838:59:59.1", "838:59:59", true},
		{"20240229123456", "12:34:56", false},
		{"240229123456", "12:34:56", false},
		{"20240229123456.5", "12:34:56.500000", false},
		{"2024-02-29 12:34:56", "12:34:56", false},
		{"2024-02-29 12:34:56.123456", "12:34:56.123456", false},
		{"2024-02-29", "00:20:24", true},
		{" 10:11:12", "10:11:12", true},
		{"10:11:12 ", "10:11:12", true},
		{" 10:11:12 ", "10:11:12", true},
		{" 00:00:00", "00:00:00", true},
		{"10:11:12abc", "10:11:12", true},
		{"- ", "00:00:00", true},
		{"1 10", "34:00:00", false},
		{"1 10:11", "34:11:00", false},
		{"1 10:11:12", "34:11:12", false},
		{"1 10:11:12.5", "34:11:12.500000", false},
		{"-1 10:11:12", "-34:11:12", false},
		{"0 10:11:12", "10:11:12", false},
		{"-0 10:11:12", "-10:11:12", false},
		{"34 22:59:59", "838:59:59", false},
		{"35 00:00:00", "838:59:59", true},
		{"1   10:11:12", "34:11:12", true},
		{"1 10:11:12 abc", "34:11:12", true},
		{"1 abc", "00:00:01", true},
		{"1 10:60:00", nil, true},
		{time.Date(2019, 12, 12, 12, 12, 12, 0, time.UTC), "12:12:12", false},
		{time.Date(2019, 12, 12, 12, 12, 12, 789012000, time.UTC), "12:12:12.789012", false},

		{"", nil, true},
		{" ", nil, true},
		{"\t", nil, true},
		{"   abc", nil, true},
		{"-", nil, true},
		{":", nil, true},
		{"::", nil, true},
		{"abc", nil, true},
		{1060, nil, true},
		{60, nil, true},
		{6040, nil, true},
		{104060, nil, true},
		{106040, nil, true},
		{"1060", nil, true},
		{"60", nil, true},
		{"6040", nil, true},
		{"104060", nil, true},
		{"106040", nil, true},
		{"00:00:60", nil, true},
		{"00:60:00", nil, true},
		{-1060, nil, true},
		{-60, nil, true},
		{-6040, nil, true},
		{-104060, nil, true},
		{-106040, nil, true},
		{"-1060", nil, true},
		{"-60", nil, true},
		{"-6040", nil, true},
		{"-104060", nil, true},
		{"-106040", nil, true},
		{"-00:00:60", nil, true},
		{"-00:60:00", nil, true},
		{[]byte{0}, nil, true},
	}

	for _, test := range tests {
		t.Run(fmt.Sprintf("%v %v", test.val, test.expectedVal), func(t *testing.T) {
			val, _, err := TimeMaxPrecision.Convert(ctx, test.val)
			if test.expectedErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
			if test.expectedVal == nil {
				assert.Equal(t, test.expectedVal, val)
				timespan, tsErr := TimeMaxPrecision.ConvertToTimespan(test.val)
				assert.Error(t, tsErr)
				assert.Equal(t, Timespan(0), timespan)
				return
			}
			assert.Equal(t, test.expectedVal, val.(Timespan).String())

			timespan, tsErr := TimeMaxPrecision.ConvertToTimespan(test.val)
			if test.expectedErr {
				assert.Error(t, tsErr)
			} else {
				assert.NoError(t, tsErr)
			}
			require.True(t, timespan.Equals(val.(Timespan)))
			ms := timespan.AsMicroseconds()
			ums := TimeMaxPrecision.MicrosecondsToTimespan(ms)
			cmp, _ := TimeMaxPrecision.Compare(ctx, test.val, ums)
			assert.Equal(t, 0, cmp)
		})
	}
}

func TestTimeConvertToTimeDuration(t *testing.T) {
	// This is here so that it doesn't pollute the namespace
	parseDuration := func(str string) time.Duration {
		d, err := time.ParseDuration(str)
		if err != nil {
			panic(err)
		}
		return d
	}

	tests := []struct {
		val         string
		expectedVal time.Duration
	}{
		{"-00:00:01", parseDuration("-1s")},
		{"00:00:59", parseDuration("59s")},
		{"62:22:48.379247", parseDuration("62h22m48s379247µs")},
		{"00:10:02", parseDuration("10m2s")},
		{"00:59:58", parseDuration("59m58s")},
	}

	for _, test := range tests {
		t.Run(fmt.Sprintf("%v %v", test.val, test.expectedVal), func(t *testing.T) {
			val, err := TimeMaxPrecision.ConvertToTimeDuration(test.val)
			require.NoError(t, err)
			assert.Equal(t, test.expectedVal, val)
		})
	}
}

func TestTimeString(t *testing.T) {
	require.Equal(t, "time", Time.String())
	require.Equal(t, "time(6)", TimeMaxPrecision.String())
}

func TestTimeZero(t *testing.T) {
	_, ok := Time.Zero().(Timespan)
	require.True(t, ok)
}

func TestTimeEqualsAndPrecisionConvert(t *testing.T) {
	ctx := sql.NewEmptyContext()
	require.True(t, Time.Equals(MustCreateTimespanType(0)))
	require.False(t, Time.Equals(TimeMaxPrecision))
	require.False(t, MustCreateTimespanType(3).Equals(TimeMaxPrecision))

	// Narrowing precision rounds Timespan values.
	val, _, err := Time.Convert(ctx, Timespan(36672_500000)) // 10:11:12.5
	require.NoError(t, err)
	require.Equal(t, "10:11:13", val.(Timespan).String())

	val, _, err = Time.Convert(ctx, Timespan(-3723_500000)) // -01:02:03.5
	require.NoError(t, err)
	require.Equal(t, "-01:02:04", val.(Timespan).String())

	val, _, err = Time.Convert(ctx, Timespan(-500000)) // -00:00:00.5
	require.NoError(t, err)
	require.Equal(t, "-00:00:01", val.(Timespan).String())
}

func TestTimespanUnits(t *testing.T) {
	tests := []struct {
		name      string
		ts        Timespan
		hours     int
		minutes   int
		seconds   int
		micros    int
		asSeconds int64
	}{
		{"zero", Timespan(0), 0, 0, 0, 0, 0},
		{"positive", Timespan(3723_500000), 1, 2, 3, 500000, 3723},
		{"negative", Timespan(-3723_500000), 1, 2, 3, 500000, -3723},
		{"subsecond positive", Timespan(500000), 0, 0, 0, 500000, 0},
		{"subsecond negative", Timespan(-500000), 0, 0, 0, 500000, 0},
		{"extended hours", Timespan(25*MicrosPerHour + 30*MicrosPerMin + 45*MicrosPerSec + 123456), 25, 30, 45, 123456, 91845},
		{"max timespan", MaxTimespan, 838, 59, 59, 0, 3020399},
		{"min timespan", MinTimespan, 838, 59, 59, 0, -3020399},
		{"max numeric timespan", MaxNumericTimespan, 838, 59, 59, 999999, 3020399},
		{"min numeric timespan", MinNumericTimespan, 838, 59, 59, 999999, -3020399},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.hours, tt.ts.Hours())
			assert.Equal(t, tt.minutes, tt.ts.Minutes())
			assert.Equal(t, tt.seconds, tt.ts.Seconds())
			assert.Equal(t, tt.micros, tt.ts.Microseconds())
			assert.Equal(t, tt.asSeconds, tt.ts.AsSeconds())
		})
	}
}
