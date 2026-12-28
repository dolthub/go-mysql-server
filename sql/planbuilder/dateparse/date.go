package dateparse

import (
	"fmt"
	"strings"
	"time"
)

var (
	monthNames = []string{
		"January", "February", "March", "April", "May", "June",
		"July", "August", "September", "October", "November", "December",
	}
	monthAbbrevs = []string{
		"Jan", "Feb", "Mar", "Apr", "May", "Jun",
		"Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
	}
	weekdayNames = []string{
		"Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday",
	}
	weekdayAbbrevs = []string{
		"Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat",
	}
)

// ParsedDateTime holds raw calendar and clock fields extracted by ParseDateWithFormat.
type ParsedDateTime struct {
	Year        int
	Month       int
	Day         int
	Hour        int
	Minute      int
	Second      int
	Microsecond int
	HasTrailing bool
}

// ParseError reports a parse failure with the MySQL value kind ("datetime" or "time")
// and input slice used in warning 1411.
type ParseError struct {
	ValueKind string
	Input     string
	Err       error
}

func (e *ParseError) Error() string { return e.Err.Error() }
func (e *ParseError) Unwrap() error { return e.Err }

// ParseDateWithFormat parses val according to MySQL STR_TO_DATE format rules.
func ParseDateWithFormat(val, format string) (ParsedDateTime, error) {
	var st parseState
	rest, err := extractDateTime(&st, val, format)
	if err != nil {
		return ParsedDateTime{}, err
	}

	if len(skipSpaces(rest)) > 0 {
		st.dt.HasTrailing = true
	}

	if st.usaTime {
		if st.dt.Hour > 12 || st.dt.Hour < 1 {
			return ParsedDateTime{}, fmt.Errorf("hour %d is not in the range 1..12 required by a 12-hour specifier", st.dt.Hour)
		}
		st.dt.Hour = (st.dt.Hour % 12) + st.daypart
	}

	if st.yearday > 0 {
		if st.dt.Year > 0 {
			resolved := time.Date(st.dt.Year, time.January, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, st.yearday-1)
			if resolved.Year() > 9999 {
				return ParsedDateTime{}, fmt.Errorf("year %d out of range", resolved.Year())
			}
			st.dt.Year = resolved.Year()
			st.dt.Month = int(resolved.Month())
			st.dt.Day = resolved.Day()
		} else if st.yearday >= 366 {
			// MySQL treats year 0 as 365 days, so day-of-year 366 rolls into 0001-01-01.
			resolved := time.Date(1, time.January, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, st.yearday-366)
			st.dt.Year = resolved.Year()
			st.dt.Month = int(resolved.Month())
			st.dt.Day = resolved.Day()
		}
	}

	if st.hasWeek && st.hasWeekday {
		var year int
		if st.strictWeekNumber {
			if !st.hasStrictWeekYear || st.strictWeekYearSunday != st.sundayFirst {
				return ParsedDateTime{}, fmt.Errorf("week specifier requires matching week-year specifier")
			}
			year = st.strictWeekYear
		} else {
			if st.hasStrictWeekYear {
				return ParsedDateTime{}, fmt.Errorf("week specifier cannot be combined with week-year specifier")
			}
			year = st.dt.Year
		}
		if year == 0 {
			return ParsedDateTime{}, fmt.Errorf("week date requires non-zero year")
		}
		resolved := resolveWeekDate(year, st.weekNumber, st.weekday, st.sundayFirst)
		if resolved.Year() <= 0 || resolved.Year() > 9999 {
			return ParsedDateTime{}, fmt.Errorf("week date year %d out of range", resolved.Year())
		}
		st.dt.Year = resolved.Year()
		st.dt.Month = int(resolved.Month())
		st.dt.Day = resolved.Day()
	}

	if st.dt.Year > 9999 || st.dt.Month > 12 || st.dt.Hour > 23 || st.dt.Minute > 59 || st.dt.Second > 59 {
		return ParsedDateTime{}, fmt.Errorf("datetime field out of range")
	}
	if st.dt.Month > 0 && st.dt.Day > daysInMonth(st.dt.Year, st.dt.Month) {
		return ParsedDateTime{}, fmt.Errorf("day %d out of range for %04d-%02d", st.dt.Day, st.dt.Year, st.dt.Month)
	}

	return st.dt, nil
}

type parseState struct {
	dt                   ParsedDateTime
	usaTime              bool
	daypart              int
	yearday              int
	hasWeekday           bool
	weekday              int
	hasWeek              bool
	weekNumber           int
	strictWeekNumber     bool
	sundayFirst          bool
	hasStrictWeekYear    bool
	strictWeekYear       int
	strictWeekYearSunday bool
}

func extractDateTime(st *parseState, val, format string) (string, error) {
	for {
		val = skipSpaces(val)
		format = skipSpaces(format)
		if len(val) == 0 || len(format) == 0 {
			return val, nil
		}

		if format[0] == '%' && len(format) > 1 {
			spec := format[1]
			format = format[2:]

			var err error
			switch spec {
			case 'Y':
				var n, consumed int
				n, consumed, err = parseUint(val, 4)
				if err != nil {
					return "", err
				}
				if consumed <= 2 {
					n = expandTwoDigitYear(n)
				}
				st.dt.Year = n
				val = val[consumed:]
			case 'y':
				var n, consumed int
				n, consumed, err = parseUint(val, 2)
				if err != nil {
					return "", err
				}
				st.dt.Year = expandTwoDigitYear(n)
				val = val[consumed:]
			case 'm', 'c':
				var n, consumed int
				n, consumed, err = parseUint(val, 2)
				if err != nil {
					return "", err
				}
				if n > 12 {
					return "", fmt.Errorf("month %d out of range", n)
				}
				st.dt.Month = n
				val = val[consumed:]
			case 'd', 'e':
				var n, consumed int
				n, consumed, err = parseUint(val, 2)
				if err != nil {
					return "", err
				}
				st.dt.Day = n
				val = val[consumed:]
			case 'D':
				var n, consumed int
				n, consumed, err = parseUint(val, 2)
				if err != nil {
					return "", err
				}
				st.dt.Day = n
				val = val[consumed:]
				if len(val) >= 2 {
					val = val[2:]
				} else {
					val = ""
				}
			case 'H', 'k':
				var n, consumed int
				n, consumed, err = parseUint(val, 2)
				if err != nil {
					return "", err
				}
				st.dt.Hour = n
				val = val[consumed:]
			case 'h', 'I', 'l':
				var n, consumed int
				n, consumed, err = parseUint(val, 2)
				if err != nil {
					return "", err
				}
				st.dt.Hour = n
				st.usaTime = true
				val = val[consumed:]
			case 'i':
				var n, consumed int
				n, consumed, err = parseUint(val, 2)
				if err != nil {
					return "", err
				}
				st.dt.Minute = n
				val = val[consumed:]
			case 's', 'S':
				var n, consumed int
				n, consumed, err = parseUint(val, 2)
				if err != nil {
					return "", err
				}
				st.dt.Second = n
				val = val[consumed:]
			case 'f':
				var n, consumed int
				n, consumed, err = parseUint(val, 6)
				if err != nil {
					return "", err
				}
				for k := consumed; k < 6; k++ {
					n *= 10
				}
				st.dt.Microsecond = n
				val = val[consumed:]
			case 'p':
				if !st.usaTime || st.dt.Hour > 12 || st.dt.Hour < 1 {
					return "", fmt.Errorf("AM/PM requires 12-hour clock")
				}
				if len(val) < 2 {
					return "", fmt.Errorf("expected AM or PM")
				}
				if strings.EqualFold(val[:2], "pm") {
					st.daypart = 12
				} else if !strings.EqualFold(val[:2], "am") {
					return "", fmt.Errorf("expected AM or PM")
				}
				val = val[2:]
			case 'M':
				var idx, consumed int
				idx, consumed, err = matchPrefixName(val, monthNames)
				if err != nil {
					return "", err
				}
				st.dt.Month = idx + 1
				val = val[consumed:]
			case 'b':
				var idx, consumed int
				idx, consumed, err = matchPrefixName(val, monthAbbrevs)
				if err != nil {
					return "", err
				}
				st.dt.Month = idx + 1
				val = val[consumed:]
			case 'a':
				var idx, consumed int
				idx, consumed, err = matchPrefixName(val, weekdayAbbrevs)
				if err != nil {
					return "", err
				}
				st.hasWeekday = true
				st.weekday = idx
				val = val[consumed:]
			case 'W':
				var idx, consumed int
				idx, consumed, err = matchPrefixName(val, weekdayNames)
				if err != nil {
					return "", err
				}
				st.hasWeekday = true
				st.weekday = idx
				val = val[consumed:]
			case 'w':
				var n, consumed int
				n, consumed, err = parseUint(val, 1)
				if err != nil {
					return "", err
				}
				if n > 6 {
					return "", fmt.Errorf("weekday %d out of range", n)
				}
				st.hasWeekday = true
				st.weekday = n
				val = val[consumed:]
			case 'U', 'u':
				var n, consumed int
				n, consumed, err = parseUint(val, 2)
				if err != nil {
					return "", err
				}
				if n > 53 {
					return "", fmt.Errorf("week %d out of range", n)
				}
				if st.hasStrictWeekYear {
					return "", fmt.Errorf("cannot combine %%%c with week-year specifier", spec)
				}
				st.hasWeek = true
				st.weekNumber = n
				st.strictWeekNumber = false
				st.sundayFirst = (spec == 'U')
				val = val[consumed:]
			case 'V', 'v':
				var n, consumed int
				n, consumed, err = parseUint(val, 2)
				if err != nil {
					return "", err
				}
				if n == 0 || n > 53 {
					return "", fmt.Errorf("week %d out of range", n)
				}
				sunday := (spec == 'V')
				if st.hasStrictWeekYear && st.strictWeekYearSunday != sunday {
					return "", fmt.Errorf("week specifier %%%c does not match week-year specifier", spec)
				}
				st.hasWeek = true
				st.weekNumber = n
				st.strictWeekNumber = true
				st.sundayFirst = sunday
				val = val[consumed:]
			case 'X', 'x':
				var n, consumed int
				n, consumed, err = parseUint(val, 4)
				if err != nil {
					return "", err
				}
				sunday := (spec == 'X')
				if st.hasWeek && (!st.strictWeekNumber || st.sundayFirst != sunday) {
					return "", fmt.Errorf("week-year specifier %%%c does not match week specifier", spec)
				}
				st.hasStrictWeekYear = true
				st.strictWeekYear = n
				st.strictWeekYearSunday = sunday
				val = val[consumed:]
			case '.':
				i := 0
				for i < len(val) && isASCIIPunct(val[i]) {
					i++
				}
				val = val[i:]
			case '@':
				i := 0
				for i < len(val) && isASCIIAlpha(val[i]) {
					i++
				}
				val = val[i:]
			case '#':
				i := 0
				for i < len(val) && val[i] >= '0' && val[i] <= '9' {
					i++
				}
				val = val[i:]
			case 'j':
				var n, consumed int
				n, consumed, err = parseUint(val, 3)
				if err != nil {
					return "", err
				}
				if n == 0 {
					return "", fmt.Errorf("day of year 0 out of range")
				}
				st.yearday = n
				val = val[consumed:]
			case 'T':
				subVal := val
				val, err = extractDateTime(st, val, "%H:%i:%S")
				if err != nil {
					return "", &ParseError{ValueKind: "time", Input: subVal, Err: err}
				}
			case 'r':
				subVal := val
				val, err = extractDateTime(st, val, "%I:%i:%S %p")
				if err != nil {
					return "", &ParseError{ValueKind: "time", Input: subVal, Err: err}
				}
			default:
				return "", fmt.Errorf("unsupported format specifier %q", spec)
			}
		} else {
			if val[0] != format[0] {
				return "", fmt.Errorf("expected literal %q, got %q", format[0], val[0])
			}
			val = val[1:]
			format = format[1:]
		}
	}
}

func skipSpaces(s string) string {
	i := 0
	for i < len(s) && isASCIISpace(s[i]) {
		i++
	}
	return s[i:]
}

func isASCIISpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\v' || b == '\f'
}

func isASCIIAlpha(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

func isASCIIPunct(b byte) bool {
	return (b >= '!' && b <= '/') || (b >= ':' && b <= '@') || (b >= '[' && b <= '`') || (b >= '{' && b <= '~')
}

func resolveWeekDate(year, weekNumber, weekday int, sundayFirst bool) time.Time {
	jan1 := time.Date(year, time.January, 1, 0, 0, 0, 0, time.UTC)
	var offset int
	if sundayFirst {
		firstSunday := (7 - int(jan1.Weekday())) % 7
		offset = firstSunday + (weekNumber-1)*7 + weekday
	} else {
		jan1Mon := (int(jan1.Weekday()) + 6) % 7
		week1Start := -jan1Mon
		if jan1Mon >= 4 {
			week1Start = 7 - jan1Mon
		}
		monWday := (weekday + 6) % 7
		offset = week1Start + (weekNumber-1)*7 + monWday
	}
	return jan1.AddDate(0, 0, offset)
}

// parseUint reads an unsigned decimal integer from at most maxBytes of s,
// allowing an optional leading '+' that counts toward maxBytes.
func parseUint(s string, maxBytes int) (int, int, error) {
	if maxBytes > len(s) {
		maxBytes = len(s)
	}
	if maxBytes == 0 {
		return 0, 0, fmt.Errorf("expected number, found empty string")
	}
	i := 0
	if s[0] == '+' {
		i = 1
	}
	start := i
	var n int
	for i < maxBytes && s[i] >= '0' && s[i] <= '9' {
		n = n*10 + int(s[i]-'0')
		i++
	}
	if i == start {
		return 0, 0, fmt.Errorf("expected number in %q", s)
	}
	return n, i, nil
}

func expandTwoDigitYear(n int) int {
	if n >= 70 {
		return n + 1900
	}
	return n + 2000
}

// matchPrefixName reads a maximal ASCII alphabetic word from s and matches it
// case-insensitively as a unique prefix of one entry in names.
func matchPrefixName(s string, names []string) (int, int, error) {
	i := 0
	for i < len(s) && isASCIIAlpha(s[i]) {
		i++
	}
	if i == 0 {
		return 0, 0, fmt.Errorf("expected name in %q", s)
	}
	word := strings.ToLower(s[:i])
	matchIdx := -1
	for idx, name := range names {
		if strings.HasPrefix(strings.ToLower(name), word) {
			if matchIdx >= 0 {
				return 0, 0, fmt.Errorf("ambiguous name prefix %q", s[:i])
			}
			matchIdx = idx
		}
	}
	if matchIdx < 0 {
		return 0, 0, fmt.Errorf("unknown name %q", s[:i])
	}
	return matchIdx, i, nil
}

func daysInMonth(year, month int) int {
	switch month {
	case 1, 3, 5, 7, 8, 10, 12:
		return 31
	case 4, 6, 9, 11:
		return 30
	case 2:
		if year != 0 && ((year%4 == 0 && year%100 != 0) || year%400 == 0) {
			return 29
		}
		return 28
	default:
		return 0
	}
}
