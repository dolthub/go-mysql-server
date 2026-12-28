package dateparse

// FormatKind describes the MySQL result kind implied by a STR_TO_DATE format string.
type FormatKind uint8

const (
	FormatKindDate FormatKind = iota
	FormatKindTime
	FormatKindDatetime
)

// FormatInfo holds the result kind and fractional precision implied by a format string.
type FormatInfo struct {
	Kind       FormatKind
	Fractional bool
}

// ClassifyFormat determines the MySQL STR_TO_DATE result kind and whether fractional
// seconds (%f) are present, matching MySQL's fix_from_format rules.
func ClassifyFormat(format string) FormatInfo {
	var hasDate, hasTime, hasFrac bool
	for i := 0; i < len(format); i++ {
		if format[i] != '%' {
			continue
		}
		i++
		if i >= len(format) {
			break
		}
		switch format[i] {
		case 'f':
			hasTime = true
			hasFrac = true
		case 'H', 'I', 'S', 'T', 'h', 'i', 'k', 'l', 'r', 's':
			hasTime = true
		case 'M', 'V', 'U', 'X', 'Y', 'W', 'a', 'b', 'c', 'j', 'm', 'v', 'u', 'x', 'y', 'w':
			hasDate = true
		}
	}

	switch {
	case hasDate && hasTime:
		return FormatInfo{Kind: FormatKindDatetime, Fractional: hasFrac}
	case hasTime:
		return FormatInfo{Kind: FormatKindTime, Fractional: hasFrac}
	default:
		return FormatInfo{Kind: FormatKindDate}
	}
}
