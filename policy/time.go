package policy

import (
	"net/http"
	"time"
)

type Timing struct {
	Sent     time.Time `json:"sent"`
	Received time.Time `json:"received"`
}

func (t Timing) Valid() bool {
	return !t.Sent.IsZero() && !t.Received.IsZero() && !t.Received.Before(t.Sent)
}

type Age struct {
	Seconds   int64 `json:"seconds"`
	Initial   int64 `json:"initial"`
	Residence int64 `json:"residence"`
}

func CurrentAge(headers http.Header, t Timing, now time.Time) Age {
	date, err := http.ParseTime(headers.Get("Date"))
	if err != nil {
		date = t.Received
	}
	apparent := elapsedSeconds(date, t.Received)
	delay := elapsedSeconds(t.Sent, t.Received)
	headerAge, _ := ParseSeconds(headers.Get("Age"))
	initial := max(apparent, headerAge+delay)
	residence := elapsedSeconds(t.Received, now)
	return Age{
		Seconds:   min(MaxAgeSeconds, initial+residence),
		Initial:   min(MaxAgeSeconds, initial),
		Residence: residence,
	}
}

func elapsedSeconds(start, end time.Time) int64 {
	return min(MaxAgeSeconds, max(0, int64(end.Sub(start)/time.Second)))
}

func lifetime(headers http.Header, timing Timing, d Directives) (int64, bool) {
	for _, directive := range []string{"s-maxage", "max-age"} {
		if d.Has(directive) {
			if value, ok := d.Seconds(directive); ok {
				return value, true
			}
			return 0, true
		}
	}

	expires, err := http.ParseTime(headers.Get("Expires"))
	if err != nil {
		return 0, false
	}
	date, err := http.ParseTime(headers.Get("Date"))
	if err != nil {
		date = timing.Received
	}
	return elapsedSeconds(date, expires), true
}
