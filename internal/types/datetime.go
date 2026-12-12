package types

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	MicrosPerSecond = int64(1_000_000)
	MicrosPerDay    = 86400 * MicrosPerSecond
)

func floorDiv(a, b int64) int64 {
	q := a / b
	if (a%b != 0) && ((a < 0) != (b < 0)) {
		q--
	}
	return q
}

// FloorDiv divides rounding toward negative infinity.
func FloorDiv(a, b int64) int64 { return floorDiv(a, b) }

// DaysToTime converts a Date value to a UTC time.
func DaysToTime(d int64) time.Time { return time.Unix(d*86400, 0).UTC() }

// MicrosToTime converts a Timestamp value to a UTC time.
func MicrosToTime(us int64) time.Time {
	return time.Unix(floorDiv(us, MicrosPerSecond), (us-floorDiv(us, MicrosPerSecond)*MicrosPerSecond)*1000).UTC()
}

// TimeToMicros converts t to a Timestamp value.
func TimeToMicros(t time.Time) int64 {
	return t.Unix()*MicrosPerSecond + int64(t.Nanosecond()/1000)
}

// TimeToDays converts t's calendar date to a Date value.
func TimeToDays(t time.Time) int64 {
	y, m, d := t.Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC).Unix() / 86400
}

// FormatDate renders a Date as YYYY-MM-DD.
func FormatDate(d int64) string { return DaysToTime(d).Format("2006-01-02") }

// FormatTimestamp renders a Timestamp as YYYY-MM-DD HH:MM:SS[.ffffff].
func FormatTimestamp(us int64) string {
	t := MicrosToTime(us)
	if t.Nanosecond() == 0 {
		return t.Format("2006-01-02 15:04:05")
	}
	return strings.TrimRight(t.Format("2006-01-02 15:04:05.000000"), "0")
}

var dateLayouts = []string{"2006-01-02", "2006/01/02", "20060102", "01/02/2006", "2006-1-2", "Jan 2 2006", "January 2 2006", "2 Jan 2006", "02-Jan-2006"}

var tsLayouts = []string{
	"2006-01-02 15:04:05.999999999", "2006-01-02T15:04:05.999999999", "2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02T15:04:05.999999999Z07:00", "2006-01-02 15:04:05.999999999-07", "2006-01-02 15:04", "2006-01-02T15:04",
	"2006/01/02 15:04:05", "01/02/2006 15:04:05", "2006-01-02 15:04:05.999999999 MST", time.RFC1123, time.RFC1123Z,
}

// ParseDate parses a date literal (a timestamp's date part is accepted).
func ParseDate(s string) (int64, error) {
	s = strings.TrimSpace(s)
	for _, l := range dateLayouts {
		if t, err := time.Parse(l, s); err == nil {
			return TimeToDays(t), nil
		}
	}
	if us, err := ParseTimestamp(s); err == nil {
		return floorDiv(us, MicrosPerDay), nil
	}
	return 0, fmt.Errorf("invalid input syntax for type date: %q", s)
}

// ParseTimestamp parses a timestamp literal; a bare date is midnight.
// Zone offsets are converted to UTC.
func ParseTimestamp(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if strings.EqualFold(s, "epoch") {
		return 0, nil
	}
	for _, l := range tsLayouts {
		if t, err := time.Parse(l, s); err == nil {
			return TimeToMicros(t), nil
		}
	}
	for _, l := range dateLayouts {
		if t, err := time.Parse(l, s); err == nil {
			return TimeToMicros(t), nil
		}
	}
	return 0, fmt.Errorf("invalid input syntax for type timestamp: %q", s)
}

// ---- SUPER ----

// SuperText renders any value as SUPER JSON text.
func SuperText(v Value) string {
	if v.Null {
		return "null"
	}
	switch v.Type {
	case Super:
		return v.S
	case String, Date, Timestamp:
		b, _ := json.Marshal(v.String())
		return string(b)
	}
	return v.String()
}

// SuperScalar decodes SUPER JSON text into a scalar value: numbers become
// Int64/Float64, strings String, booleans Bool, null NULL; arrays and
// objects stay Super.
func SuperScalar(js string) Value {
	js = strings.TrimSpace(js)
	if js == "" || js == "null" {
		return NullValue(Super)
	}
	switch js[0] {
	case '"':
		var s string
		if json.Unmarshal([]byte(js), &s) == nil {
			return StringValue(s)
		}
	case 't', 'f':
		return BoolValue(js == "true")
	case '[', '{':
		return SuperValue(js)
	default:
		if i, err := strconv.ParseInt(js, 10, 64); err == nil {
			return IntValue(i)
		}
		if f, err := strconv.ParseFloat(js, 64); err == nil {
			return FloatValue(f)
		}
	}
	return SuperValue(js)
}

// CastSuper converts a SUPER value to type t through its scalar.
func CastSuper(v Value, t Type) (Value, error) {
	sc := SuperScalar(v.S)
	if sc.Null {
		return NullValue(t), nil
	}
	if sc.Type == Super {
		if t == String {
			return StringValue(sc.S), nil
		}
		return Value{}, fmt.Errorf("cannot cast SUPER %s to %v", v.S, t)
	}
	return Cast(sc, t)
}
