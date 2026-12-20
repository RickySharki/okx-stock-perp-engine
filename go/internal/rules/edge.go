package rules

// Edge is persisted atomically with the event. A missing observation is
// neither a false sample nor permission to rearm.
type Edge struct {
	Seen, Previous, Locked bool
	Fired                  int64
}

func (e *Edge) Advance(now, cooldownSec int64, current Result, rearm *Result) bool {
	if len(current.Missing) != 0 {
		return false
	}
	rising := e.Seen && !e.Previous && current.Result
	e.Seen = true
	e.Previous = current.Result
	if e.Locked {
		if rearm != nil && len(rearm.Missing) == 0 && rearm.Result {
			e.Locked = false
		}
		return false
	}
	// Consume even suppressed edges. The end of a cooldown is not a crossing.
	if !rising || e.Fired != 0 && now-e.Fired < cooldownSec*1000 {
		return false
	}
	e.Fired = now
	e.Locked = rearm != nil
	return true
}
