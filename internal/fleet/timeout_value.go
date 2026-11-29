package fleet

import (
	"math"
	"strconv"
	"time"
)

// timeoutValue parses a positive duration or bare seconds. The completion
// watcher, the decision timeouts in watch.go and decision_open.go share it, so
// a duration form that one reads is read by all of them.
func timeoutValue(raw string) (time.Duration, bool) {
	if d, e := duration(raw); e == nil && d > 0 {
		return d, true
	}
	if n, e := strconv.Atoi(raw); e == nil && n > 0 && int64(n) <= math.MaxInt64/int64(time.Second) {
		return time.Duration(n) * time.Second, true
	}
	return 0, false
}
