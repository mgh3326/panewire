package panewire

import "time"

// boundedOutputWaitDelay is how long a bounded run's output may still arrive
// after its child exits (hk 10180). Past it the run fails, because the output
// may be short; a helper that closes stdout sooner is a success.
const boundedOutputWaitDelay = 2 * time.Second
