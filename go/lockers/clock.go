package lockers

import "time"

// SystemClock is the real-time Clock.
type SystemClock struct{}

func (SystemClock) Now() time.Time { return time.Now() }
func (SystemClock) AfterFunc(d time.Duration, f func()) Timer {
	return time.AfterFunc(d, f)
}

type noopMetrics struct{}

func (noopMetrics) Inc(string, ...string)              {}
func (noopMetrics) Observe(string, float64, ...string) {}
