package arnold

import (
	"context"

	"time"
)

// Classify failures after each complete poll pass. Three fresh failures
// start a shared outage. Its cooldown and per-task markers survive restart.
// An isolated failure gets a private operator notice after two passes.
const (
	sharedOutputFailureThreshold = 3
	sharedOutputCooldown         = 10 * time.Minute
	outputOutageKey              = "output-outage"
	maxLoggedOutageTasks         = 10
)

// Values stored under the "output-error:<task>" observation key. "clear" and
// "reported" predate this policy and keep their meaning.
const (
	outputErrorClear      = "clear"
	outputErrorPending    = "pending"    // failed once; awaiting confirmation
	outputErrorReported   = "reported"   // isolated failure reported locally
	outputErrorSuppressed = "suppressed" // episode began during a shared outage
)

type outputFailure struct {
	task  string
	state string
	err   error
}

func freshOutputFailure(state string) bool {
	return state != outputErrorReported && state != outputErrorSuppressed
}

func outputErrorMarker(task string) string { return "output-error:" + task }

// sharedOutputFailure reports whether a pass's failures should be treated as a
// shared transport outage rather than task-specific errors. failures counts all
// failing tasks; fresh counts those not already reported or suppressed.
func sharedOutputFailure(failures, fresh int, now, lastShared time.Time) bool {
	if failures == 0 {
		return false
	}
	if fresh >= sharedOutputFailureThreshold {
		return true
	}
	return !lastShared.IsZero() && now.Before(lastShared.Add(sharedOutputCooldown))
}

// nextOutputErrorState returns a failing task's next marker and whether its
// thread should receive a notice now.
func nextOutputErrorState(previous string, shared bool) (string, bool) {
	switch previous {
	case outputErrorReported, outputErrorSuppressed:
		return previous, false
	}
	if shared {
		return outputErrorSuppressed, false
	}
	if previous == outputErrorPending {
		return outputErrorReported, true
	}
	return outputErrorPending, false
}

func (a *Agent) now() time.Time {
	if a.clock != nil {
		return a.clock()
	}
	return time.Now()
}

func (a *Agent) outputSucceeded(task string) error {
	marker := outputErrorMarker(task)
	previous, e := a.Store.Status(marker)
	if e != nil || previous == "" || previous == outputErrorClear {
		return e
	}
	if a.Log != nil && previous != outputErrorPending {
		a.Log.Info("Paddock output delivery recovered", "task", task, "previous", previous)
	}
	return a.Store.Observed(marker, outputErrorClear)
}

func (a *Agent) handleOutputFailures(ctx context.Context, failures []outputFailure) error {
	now := a.now()
	var lastShared time.Time
	saved, e := a.Store.Status(outputOutageKey)
	if e != nil {
		return e
	}
	if saved != "" {
		// An unreadable value is treated as no recent outage; the
		// threshold still applies to the current pass.
		lastShared, _ = time.Parse(time.RFC3339Nano, saved)
	}
	fresh := 0
	for i := range failures {
		// Read the marker now: a duplicate binding of the same task may have
		// cleared it earlier in this pass.
		if failures[i].state, e = a.Store.Status(outputErrorMarker(failures[i].task)); e != nil {
			return e
		}
		if freshOutputFailure(failures[i].state) {
			fresh++
		}
	}
	shared := sharedOutputFailure(len(failures), fresh, now, lastShared)
	if fresh >= sharedOutputFailureThreshold {
		if e = a.Store.Observed(outputOutageKey, now.UTC().Format(time.RFC3339Nano)); e != nil {
			return e
		}
	}
	a.logOutputOutage(failures, shared)
	for _, f := range failures {
		next, notify := nextOutputErrorState(f.state, shared)
		if shared || !freshOutputFailure(f.state) {
			// Aggregated above, or already logged when its episode began.
			if a.Log != nil {
				a.Log.Debug("Output delivery deferred", "task", f.task, "state", f.state, "error", f.err)
			}
		} else {
			a.logError("Output delivery deferred for "+f.task, f.err)
		}
		marker := outputErrorMarker(f.task)
		if notify && a.Log != nil {
			a.Log.Warn("Inspect Paddock output and the saved Arnold cursor", "task", f.task)
		}
		if next != f.state {
			if e = a.Store.Observed(marker, next); e != nil {
				return e
			}
		}
	}
	return nil
}

// logOutputOutage emits one aggregate line when a shared outage starts or
// grows beyond its previous peak, and one when a pass is no longer classified
// as shared, instead of a line per task per pass.
func (a *Agent) logOutputOutage(failures []outputFailure, shared bool) {
	previous := a.outageLogged
	if shared {
		a.outageLogged = max(previous, len(failures))
	} else {
		a.outageLogged = 0
	}
	if a.Log == nil {
		return
	}
	if !shared {
		if previous > 0 {
			a.Log.Info("Paddock output shared outage no longer detected; private notices resume for new isolated failures", "failing", len(failures))
		}
		return
	}
	if len(failures) <= previous {
		return
	}
	tasks := make([]string, 0, min(len(failures), maxLoggedOutageTasks))
	for _, f := range failures[:min(len(failures), maxLoggedOutageTasks)] {
		tasks = append(tasks, f.task)
	}
	a.Log.Error("Paddock output failing during a shared outage; suppressing per-thread Slack notices", "failing", len(failures), "tasks", tasks, "first_error", failures[0].err)
}

// logStatusFailures logs task status (show) failures per task when isolated
// and as one line per pass when they look shared. Status failures never post
// to Slack.
func (a *Agent) logStatusFailures(failures []outputFailure) {
	if a.Log == nil || len(failures) == 0 {
		return
	}
	if len(failures) < sharedOutputFailureThreshold {
		for _, f := range failures {
			a.logError("Status deferred for "+f.task, f.err)
		}
		return
	}
	a.Log.Warn("Paddock status deferred for multiple tasks", "failing", len(failures), "first_task", failures[0].task, "first_error", failures[0].err)
}
