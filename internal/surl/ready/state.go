package ready

import "sync/atomic"

var globalReady atomic.Bool

func Set(value bool) {
	globalReady.Store(value)
}

func Get() bool {
	return globalReady.Load()
}
