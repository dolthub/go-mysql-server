// Copyright 2023 Dolthub, Inc.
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
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"

	"gopkg.in/src-d/go-errors.v1"
)

const EventDateSpaceTimeFormat = "2006-01-02 15:04:05"

// EventScheduler is an interface used for notifying the EventSchedulerStatus
// for querying any events related statements. This allows plan Nodes to communicate
// to the EventSchedulerStatus.
type EventScheduler interface {
	// AddEvent is called when there is an event created at runtime.
	AddEvent(ctx *Context, edb EventDatabase, event EventDefinition)
	// UpdateEvent is called when there is an event altered at runtime.
	UpdateEvent(ctx *Context, edb EventDatabase, orgEventName string, event EventDefinition)
	// RemoveEvent is called when there is an event dropped at runtime. This function
	// removes the given event if it exists in the enabled events list of the EventSchedulerStatus.
	RemoveEvent(dbName, eventName string)
	// RemoveSchemaEvents is called when there is a database dropped at runtime. This function
	// removes all events of given database that exist in the enabled events list of the EventSchedulerStatus.
	RemoveSchemaEvents(dbName string)
}

// EventDefinition describes a scheduled event.
type EventDefinition struct {
	// The time at which the event was created.
	CreatedAt time.Time
	// The time at which the event was last altered.
	LastAltered time.Time
	// The time at which the event was last executed.
	LastExecuted time.Time
	ExecuteAt    time.Time
	Starts       time.Time // STARTS is always defined when EVERY is defined.
	Ends         time.Time

	// The name of this event. Event names in a database are unique.
	Name string
	// The SQL statements to be executed when this event is executed.
	EventBody string
	// The timezone offset the event was created or last altered at.
	TimezoneOffset string
	// The enabled or disabled status of this event.
	Status string
	// The user or account who created this scheduled event.
	Definer string
	// The SQL_MODE in effect when this event was created.
	SqlMode string

	/* Fields parsed from the CREATE EVENT statement */
	Comment              string
	ExecuteEvery         string
	OnCompletionPreserve bool
	HasExecuteAt         bool
	HasEnds              bool
}

// ConvertTimesFromUTCToTz returns a new EventDefinition with all its time values converted
// from UTC TZ to the given TZ. This function should only be used when needing to display
// data that includes the time values in string format for such as SHOW EVENTS or
// SHOW CREATE EVENT statements.
func (e *EventDefinition) ConvertTimesFromUTCToTz(tz string) *EventDefinition {
	ne := *e
	if ne.HasExecuteAt {
		t, ok := ConvertTimeZone(e.ExecuteAt, "+00:00", tz)
		if ok {
			ne.ExecuteAt = t
		}
	} else {
		t, ok := ConvertTimeZone(e.Starts, "+00:00", tz)
		if ok {
			ne.Starts = t
		}
		if ne.HasEnds {
			t, ok = ConvertTimeZone(e.Ends, "+00:00", tz)
			if ok {
				ne.Ends = t
			}
		}
	}

	t, ok := ConvertTimeZone(e.CreatedAt, "+00:00", tz)
	if ok {
		ne.CreatedAt = t
	}
	t, ok = ConvertTimeZone(e.LastAltered, "+00:00", tz)
	if ok {
		ne.LastAltered = t
	}
	t, ok = ConvertTimeZone(e.LastExecuted, "+00:00", tz)
	if ok {
		ne.LastExecuted = t
	}
	return &ne
}

// TODO: this is in types package, but we get import cycle
// maxDatetime is the maximum valid datetime
var maxDatetime = time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC)

// NextExecutionTime determines the next execution time for the event.
// Additionally, determines if the event has ended or the next occurrence overflows (is after |maxDatetime|).
func (e *EventDefinition) NextExecutionTime(curTime time.Time) (
	nextExecTime time.Time,
	eventEnded bool,
	overflowed bool,
	err error,
) {
	if e.HasExecuteAt {
		return e.ExecuteAt, e.ExecuteAt.Before(curTime), false, nil
	}

	duration, calendarInterval, overflow, err := convIntervalToDuration(e.ExecuteEvery)
	if err != nil {
		return time.Time{}, true, false, err
	}
	if overflow || duration > maxDatetime.Sub(curTime) {
		return time.Time{}, false, true, nil
	}
	if duration <= 0 {
		return time.Time{}, true, false, ErrEventInvalidInterval.New()
	}

	// Fixed intervals recur from STARTS; calendar intervals retain their existing reference time.
	startTime := e.Starts
	if calendarInterval && !e.LastExecuted.IsZero() && e.LastExecuted.After(e.Starts) {
		startTime = e.LastExecuted
	}

	// if startTime after curTime, then the event hasn't executed yet, so execute at startTime
	if startTime.After(curTime) {
		return startTime, false, false, nil
	}

	// if endTime is defined and endTime < curTime, then the event has ended
	if e.HasEnds && e.Ends.Before(curTime) {
		return time.Time{}, true, false, nil
	}

	var nextTime time.Time
	if calendarInterval {
		// Keep the existing scheduling behavior for approximated MONTH and YEAR intervals.
		nextTime = startTime.Add(duration)
		if nextTime.Before(curTime) {
			nextTime = curTime.Add(duration)
		}
	} else {
		// Skip missed runs without moving the cadence away from STARTS. Use seconds
		// before taking the remainder so a long gap cannot saturate time.Duration.
		after := curTime
		if e.LastExecuted.After(after) {
			after = e.LastExecuted
		}
		elapsedSeconds := (after.Unix() - e.Starts.Unix()) % int64(duration/time.Second)
		elapsed := time.Duration(elapsedSeconds)*time.Second + time.Duration(after.Nanosecond()-e.Starts.Nanosecond())
		if elapsed < 0 {
			elapsed += duration
		}
		nextTime = after.Add(duration - elapsed)
		if nextTime.After(maxDatetime) {
			return time.Time{}, false, true, nil
		}
	}

	// if the next execution time is past the endTime, then the event is expired.
	if e.HasEnds && e.Ends.Before(nextTime) {
		return time.Time{}, true, false, nil
	}

	return nextTime, false, false, nil
}

// CreateEventStatement returns a CREATE EVENT statement for this event.
func (e *EventDefinition) CreateEventStatement() string {
	stmt := "CREATE"
	if e.Definer != "" {
		stmt = fmt.Sprintf("%s DEFINER = %s", stmt, e.Definer)
	}
	stmt = fmt.Sprintf("%s EVENT `%s`", stmt, e.Name)

	if e.HasExecuteAt {
		stmt = fmt.Sprintf("%s ON SCHEDULE AT '%s'", stmt, e.ExecuteAt.Format(EventDateSpaceTimeFormat))
	} else {
		// STARTS should be NOT null regardless of user definition
		stmt = fmt.Sprintf("%s ON SCHEDULE EVERY %s STARTS '%s'", stmt, e.ExecuteEvery, e.Starts.Format(EventDateSpaceTimeFormat))
		if e.HasEnds {
			stmt = fmt.Sprintf("%s ENDS '%s'", stmt, e.Ends.Format(EventDateSpaceTimeFormat))
		}
	}

	if e.OnCompletionPreserve {
		stmt = fmt.Sprintf("%s ON COMPLETION PRESERVE", stmt)
	} else {
		stmt = fmt.Sprintf("%s ON COMPLETION NOT PRESERVE", stmt)
	}

	stmt = fmt.Sprintf("%s %s", stmt, e.Status)

	if e.Comment != "" {
		stmt = fmt.Sprintf("%s COMMENT '%s'", stmt, e.Comment)
	}

	return fmt.Sprintf("%s DO %s", stmt, e.EventBody)
}

var (
	nanosPerYear   = big.NewInt(8766 * int64(time.Hour))
	nanosPerMonth  = big.NewInt(730 * int64(time.Hour))
	nanosPerDay    = big.NewInt(24 * int64(time.Hour))
	nanosPerHour   = big.NewInt(int64(time.Hour))
	nanosPerMinute = big.NewInt(int64(time.Minute))
	nanosPerSecond = big.NewInt(int64(time.Second))
)

// convIntervalToDuration converts the given |every| interval to a time.Duration
func convIntervalToDuration(every string) (duration time.Duration, calendarInterval, overflow bool, err error) {
	everyInterval, err := EventOnScheduleEveryIntervalFromString(every)
	if err != nil {
		return 0, false, false, err
	}
	calendarInterval = everyInterval.Years != 0 || everyInterval.Months != 0

	// time.Duration is an int64 representation of nanoseconds, but we use big.Int to detect overflows
	nanos, interval := big.NewInt(0), big.NewInt(0)
	interval = interval.SetInt64(everyInterval.Years)
	nanos = nanos.Add(nanos, interval.Mul(interval, nanosPerYear))
	interval = interval.SetInt64(everyInterval.Months)
	nanos = nanos.Add(nanos, interval.Mul(interval, nanosPerMonth))
	interval = interval.SetInt64(everyInterval.Days)
	nanos = nanos.Add(nanos, interval.Mul(interval, nanosPerDay))
	interval = interval.SetInt64(everyInterval.Hours)
	nanos = nanos.Add(nanos, interval.Mul(interval, nanosPerHour))
	interval = interval.SetInt64(everyInterval.Minutes)
	nanos = nanos.Add(nanos, interval.Mul(interval, nanosPerMinute))
	interval = interval.SetInt64(everyInterval.Seconds)
	nanos = nanos.Add(nanos, interval.Mul(interval, nanosPerSecond))

	if nanos.Cmp(big.NewInt(math.MaxInt64)) == 1 {
		return 0, calendarInterval, true, nil
	}
	return time.Duration(nanos.Int64()), calendarInterval, false, nil
}

// EventStatus represents an event status that is defined for an event.
type EventStatus byte

const (
	EventStatus_Enable EventStatus = iota
	EventStatus_Disable
	EventStatus_DisableOnSlave
)

var ErrDisableOnSlaveUnsupported = errors.NewKind("DISABLE ON SLAVE status is not supported yet, used DISABLE status instead.")

// String returns the original SQL representation.
func (e EventStatus) String() string {
	switch e {
	case EventStatus_Enable:
		return "ENABLE"
	case EventStatus_Disable:
		return "DISABLE"
	case EventStatus_DisableOnSlave:
		return "DISABLE ON SLAVE"
	default:
		panic(fmt.Errorf("invalid event status value `%d`", byte(e)))
	}
}

// EventStatusFromString returns EventStatus based on the given string value.
// This function is used in Dolt to get EventStatus value for the EventDefinition.
func EventStatusFromString(status string) (EventStatus, error) {
	switch strings.ToLower(status) {
	case "enable":
		return EventStatus_Enable, nil
	case "disable":
		return EventStatus_Disable, nil
	case "disable on slave":
		return EventStatus_DisableOnSlave, nil
	default:
		// use disable as default to be safe
		return EventStatus_Disable, fmt.Errorf("invalid event status value: `%s`", status)
	}
}

// EventOnScheduleEveryInterval is used to store ON SCHEDULE EVERY clause's interval definition.
// It is equivalent of expression.TimeDelta without microseconds field.
type EventOnScheduleEveryInterval struct {
	Years   int64
	Months  int64
	Days    int64
	Hours   int64
	Minutes int64
	Seconds int64
}

// MaxEventEveryInterval is MySQL's limit for an individual unit in an Event Interval
const MaxEventEveryInterval = 1_000_000_000

// smallestEveryIntervalUnitIndex maps an EVERY interval unit to the index of its smallest component in
// [years, months, days, hours, minutes, seconds]. WEEK and QUARTER are already converted to days and months.
var smallestEveryIntervalUnitIndex = map[string]int{
	"YEAR":          0,
	"QUARTER":       1,
	"MONTH":         1,
	"YEAR_MONTH":    1,
	"WEEK":          2,
	"DAY":           2,
	"HOUR":          3,
	"DAY_HOUR":      3,
	"MINUTE":        4,
	"DAY_MINUTE":    4,
	"HOUR_MINUTE":   4,
	"SECOND":        5,
	"DAY_SECOND":    5,
	"HOUR_SECOND":   5,
	"MINUTE_SECOND": 5,
}

// isValidEventEveryInterval validates that the provided event delta is valid according to MySQL's rules.
// Units with negative values, values above 1,000,000,000, and zero intervals are prohibited.
func isValidEventEveryInterval(unit string, everyInterval EventOnScheduleEveryInterval) bool {
	// TODO: there are differences in our INTERVAL parsing format compared to MySQL's.
	//  As a result, multi-unit interval arguments cannot contain negative values and we only need to check if
	//  individual units are negative.
	//  Tracking Issue: https://github.com/dolthub/dolt/issues/12593
	if everyInterval.Years < 0 ||
		everyInterval.Months < 0 ||
		everyInterval.Days < 0 ||
		everyInterval.Hours < 0 ||
		everyInterval.Minutes < 0 ||
		everyInterval.Seconds < 0 {
		return false
	}
	smallestUnitIndex, ok := smallestEveryIntervalUnitIndex[unit]
	if !ok {
		return false
	}
	components := []struct {
		value         int64
		perLargerUnit uint64
	}{
		{everyInterval.Years, 1},
		{everyInterval.Months, 12},
		{everyInterval.Days, 30},
		{everyInterval.Hours, 24},
		{everyInterval.Minutes, 60},
		{everyInterval.Seconds, 60},
	}
	// Normalize to the smallest unit, bailing out as soon as the limit is passed so the total cannot overflow.
	var total uint64
	for _, component := range components[:smallestUnitIndex+1] {
		total = total*component.perLargerUnit + uint64(component.value)
		if total > MaxEventEveryInterval {
			return false
		}
	}
	return total > 0
}

func NewEveryInterval(unit string, year, month, day, hour, min, sec int64) (*EventOnScheduleEveryInterval, error) {
	everyInterval := EventOnScheduleEveryInterval{
		Years:   year,
		Months:  month,
		Days:    day,
		Hours:   hour,
		Minutes: min,
		Seconds: sec,
	}
	if !isValidEventEveryInterval(unit, everyInterval) {
		return nil, ErrEventInvalidInterval.New()
	}
	return &everyInterval, nil
}

// GetIntervalValAndField returns ON SCHEDULE EVERY clause's interval value and field type in string format
// (e.g. returns "'1:2'" and "MONTH_DAY" for 1 month and 2 day or returns "4" and "HOUR" for 4 hour intervals).
func (e *EventOnScheduleEveryInterval) GetIntervalValAndField() (string, string) {
	if e == nil {
		return "", ""
	}

	var val, field []string
	if e.Years != 0 {
		val = append(val, fmt.Sprintf("%v", e.Years))
		field = append(field, "YEAR")
	}
	if e.Months != 0 {
		val = append(val, fmt.Sprintf("%v", e.Months))
		field = append(field, "MONTH")
	}
	if e.Days != 0 {
		val = append(val, fmt.Sprintf("%v", e.Days))
		field = append(field, "DAY")
	}
	if e.Hours != 0 {
		val = append(val, fmt.Sprintf("%v", e.Hours))
		field = append(field, "HOUR")
	}
	if e.Minutes != 0 {
		val = append(val, fmt.Sprintf("%v", e.Minutes))
		field = append(field, "MINUTE")
	}
	if e.Seconds != 0 {
		val = append(val, fmt.Sprintf("%v", e.Seconds))
		field = append(field, "SECOND")
	}

	if len(val) == 0 {
		return "", ""
	} else if len(val) == 1 {
		return val[0], field[0]
	}

	return fmt.Sprintf("'%s'", strings.Join(val, ":")), strings.Join(field, "_")
}

// EventOnScheduleEveryIntervalFromString returns *EventOnScheduleEveryInterval parsing given interval string
// such as `2 DAY` or `'1:2' MONTH_DAY`. This function is used in Dolt to construct EventOnScheduleEveryInterval value
// for the EventDefinition.
func EventOnScheduleEveryIntervalFromString(every string) (*EventOnScheduleEveryInterval, error) {
	errCannotParseEveryInterval := fmt.Errorf("cannot parse ON SCHEDULE EVERY interval: `%s`", every)
	strs := strings.Split(every, " ")
	if len(strs) != 2 {
		return nil, errCannotParseEveryInterval
	}
	intervalVal := strs[0]
	intervalField := strs[1]

	intervalVal = strings.TrimSuffix(strings.TrimPrefix(intervalVal, "'"), "'")
	iVals := strings.Split(intervalVal, ":")
	iFields := strings.Split(intervalField, "_")

	if len(iVals) != len(iFields) {
		return nil, errCannotParseEveryInterval
	}

	var interval = &EventOnScheduleEveryInterval{}
	for i, val := range iVals {
		n, err := strconv.ParseInt(val, 10, 64)
		if err != nil {
			return nil, errCannotParseEveryInterval
		}
		switch iFields[i] {
		case "YEAR":
			interval.Years = n
		case "MONTH":
			interval.Months = n
		case "DAY":
			interval.Days = n
		case "HOUR":
			interval.Hours = n
		case "MINUTE":
			interval.Minutes = n
		case "SECOND":
			interval.Seconds = n
		default:
			return nil, errCannotParseEveryInterval
		}
	}

	return interval, nil
}

// -------------------------
//  Events datetime parsing
// -------------------------

var dateRegex = regexp.MustCompile(`(?m)^(\d{1,4})-(\d{1,2})-(\d{1,2})(.*)$`)
var timeRegex = regexp.MustCompile(`(?m)^([ T])?(\d{1,2})?(:)?(\d{1,2})?(:)?(\d{1,2})?(\.)?(\d{1,6})?(.*)$`)
var tzRegex = regexp.MustCompile(`(?m)^([+\-])(\d{2}):(\d{2})$`)

// GetTimeValueFromStringInput returns time.Time in system timezone (SYSTEM = time.Now().Location()).
// evaluating valid MySQL datetime and timestamp formats.
func GetTimeValueFromStringInput(field, t string) (time.Time, error) {
	// TODO: the time value should be in session timezone rather than system timezone.
	sessTz := SystemTimezoneOffset()

	// For MySQL datetime format, it accepts any valid date format
	// and tries parsing time part first and timezone part if time part is valid.
	// Otherwise, any invalid time or timezone part is truncated and gives warning.
	// TODO: It seems like we should be able to reuse the timestamp parsing logic from Datetime.Convert.
	//       Do we need to reimplement this here?
	dt := strings.Split(t, "-")
	if len(dt) > 1 {
		var year, month, day, hour, minute, second int
		var timePart, tzPart string
		var ok bool
		var inputTz = sessTz
		// FIRST try to get date part
		year, month, day, timePart, ok = getDatePart(t)
		if !ok {
			return time.Time{}, ErrIncorrectValue.New(field, t)
		}
		// Then time part
		if timePart != "" {
			hour, minute, second, tzPart, ok = getTimePart(timePart)
			if !ok {
				return time.Time{}, ErrIncorrectValue.New(field, t)
			}
		}
		// Then timezone part
		if tzPart != "" {
			if tzPart[0] != '+' && tzPart[0] != '-' {
				// TODO: warning: Truncated incorrect datetime value: '...'
			} else {
				inputTz, ok = getTimezonePart(tzPart)
				if !ok {
					return time.Time{}, ErrIncorrectValue.New(field, t)
				}
			}
		}

		datetimeVal := fmt.Sprintf("%4d-%02d-%02d %02d:%02d:%02d", year, month, day, hour, minute, second)
		tVal, err := time.Parse(EventDateSpaceTimeFormat, datetimeVal)
		if err != nil {
			return time.Time{}, ErrInvalidTimeZone.New(sessTz)
		}

		// convert the time value to the session timezone for display and storage
		tVal, ok = ConvertTimeZone(tVal, inputTz, sessTz)
		if !ok {
			return time.Time{}, ErrInvalidTimeZone.New(sessTz)
		}
		return tVal, nil
	} else {
		// TODO: support timestamp input parsing (e.g. 2023526...)
		return time.Time{}, fmt.Errorf("timestamp input parsing not supported yet")
	}
}

func getDatePart(s string) (int, int, int, string, bool) {
	matches := dateRegex.FindStringSubmatch(s)
	if matches == nil || len(matches) != 5 {
		return 0, 0, 0, "", false
	}

	year, ok := validateYear(getInt(matches[1]))
	return year, getInt(matches[2]), getInt(matches[3]), matches[4], ok
}

func getTimePart(t string) (int, int, int, string, bool) {
	var hour, minute, second int
	matches := timeRegex.FindStringSubmatch(t)
	if matches == nil || len(matches) != 10 {
		return 0, 0, 0, "", false
	}
	hour = getInt(matches[2])
	if matches[3] == "" {
		return hour, minute, second, "", true
	} else if matches[3] != ":" {
		return 0, 0, 0, "", false
	}
	minute = getInt(matches[4])
	if matches[5] == "" {
		return hour, minute, second, "", true
	} else if matches[5] != ":" {
		return 0, 0, 0, "", false
	}
	second = getInt(matches[6])
	// microsecond with dot in front of it is not needed for now
	//if matches[7] != "." {
	//	return 0, 0, 0, "", false
	//}
	//microsecond := matches[8]
	return hour, minute, second, matches[9], true
}

func getTimezonePart(tz string) (string, bool) {
	matches := tzRegex.FindStringSubmatch(tz)
	if len(matches) == 4 {
		symbol := matches[1]
		hours := matches[2]
		mins := matches[3]
		return fmt.Sprintf("%s%s:%s", symbol, hours, mins), true
	} else {
		return "", false
	}
}

func getInt(s string) int {
	i, err := strconv.Atoi(s)
	if err != nil {
		return 0
	}
	return i
}

func validateYear(i int) (int, bool) {
	if i >= 0 && i <= 69 {
		return i + 2000, true
	} else if i >= 70 && i <= 99 {
		return i + 1900, true
	} else if i >= 1901 && i < 2155 {
		return i, true
	}
	return 0, false
}
