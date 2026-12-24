package dateparse

import (
	"fmt"
	"strings"
	"time"
)

var (
	dateSpecifiers = []uint8{'a', 'b', 'c', 'D', 'd', 'e', 'j', 'M', 'm', 'U', 'u', 'V', 'v', 'W', 'w', 'X', 'x', 'Y', 'y'}
	timeSpecifiers = []uint8{'f', 'H', 'h', 'I', 'i', 'k', 'l', 'p', 'r', 'S', 's', 'T'}

	supportedSpecifiers = map[byte]bool{
		'a': true, 'b': true, 'c': true, 'D': true, 'd': true, 'e': true,
		'f': true, 'H': true, 'h': true, 'I': true, 'i': true, 'j': true,
		'k': true, 'l': true, 'M': true, 'm': true, 'p': true, 'r': true,
		'S': true, 's': true, 'T': true, 'Y': true, 'y': true, '%': true,
	}

	monthNames = []string{
		"January", "February", "March", "April", "May", "June",
		"July", "August", "September", "October", "November", "December",
	}
	monthAbbrevs = []string{
		"Jan", "Feb", "Mar", "Apr", "May", "Jun",
		"Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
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

// HasDateOrTime returns whether the format string contains date or time specifiers.
func HasDateOrTime(format string) (hasDate bool, hasTime bool, err error) {
	specifiers := make(map[uint8]bool)
	for i := 0; i < len(format); i++ {
		if format[i] == '%' {
			if len(format) <= i+1 {
				return false, false, fmt.Errorf("\"%%\" found at end of format string")
			}
			spec := format[i+1]
			if !supportedSpecifiers[spec] {
				return false, false, fmt.Errorf("unknown format specifier \"%c\"", spec)
			}
			specifiers[spec] = true
			i++
		}
	}

	for _, s := range dateSpecifiers {
		if specifiers[s] {
			hasDate = true
			break
		}
	}

	for _, s := range timeSpecifiers {
		if specifiers[s] {
			hasTime = true
			break
		}
	}

	return hasDate, hasTime, nil
}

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

	if st.yearday > 0 && st.dt.Year > 0 {
		resolved := time.Date(st.dt.Year, time.January, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, st.yearday-1)
		if resolved.Year() > 9999 {
			return ParsedDateTime{}, fmt.Errorf("year %d out of range", resolved.Year())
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
	dt      ParsedDateTime
	usaTime bool
	daypart int
	yearday int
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
				if n > 23 {
					return "", fmt.Errorf("hour %d out of range", n)
				}
				st.dt.Hour = n
				val = val[consumed:]
			case 'h', 'I', 'l':
				var n, consumed int
				n, consumed, err = parseUint(val, 2)
				if err != nil {
					return "", err
				}
				if n > 23 {
					return "", fmt.Errorf("hour %d out of range", n)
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
				if n > 59 {
					return "", fmt.Errorf("minute %d out of range", n)
				}
				st.dt.Minute = n
				val = val[consumed:]
			case 's', 'S':
				var n, consumed int
				n, consumed, err = parseUint(val, 2)
				if err != nil {
					return "", err
				}
				if n > 59 {
					return "", fmt.Errorf("second %d out of range", n)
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
				var consumed int
				_, consumed, err = matchPrefixName(val, weekdayAbbrevs)
				if err != nil {
					return "", err
				}
				val = val[consumed:]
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
				val, err = extractDateTime(st, val, "%H:%i:%S")
				if err != nil {
					return "", err
				}
			case 'r':
				val, err = extractDateTime(st, val, "%I:%i:%S %p")
				if err != nil {
					return "", err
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
