package arnold

import (
	"context"
	"fmt"
	"time"
)

// Output-read failures are classified once per poll pass, after every bound
// task has been attempted. A Paddock/OpenShell outage (for example the host VM
// stopping) makes every task's output read fail at once; posting a diagnostic
// into each bound thread would fan out across many old conversations. Instead:
//
//   - When sharedOutputFailureThreshold or more tasks fail in the same pass, the
//     failure is treated as shared infrastructure: no thread receives a notice
//     and a single aggregate line is logged locally.
//   - The shared classification persists for sharedOutputCooldown after the last
//     such pass, so a staggered recovery (or flapping) cannot trickle notices.
//   - A task whose failure episode began during a shared outage stays silent
//     until it succeeds again; recovery or restart never produces catch-up
//     notices for it.
//   - An isolated failure must persist for two consecutive passes before its
//     thread is notified, so an outage that starts midway through a pass is
//     recognised on the next pass before any notice is sent.
//
// Classification is deliberately by correlation, not by error text: Paddock
// CLI stderr is not a stable interface, and malformed pages for many tasks at
// once (for example after an incompatible upgrade) are equally a shared cause.
// Only fresh failures (tasks not already reported or suppressed) count towards
// the threshold and refresh the cooldown, so long-broken historical bindings
// cannot keep the shared classification active and mute new isolated failures.
// At most sharedOutputFailureThreshold-1 isolated notices are sent per pass.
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
	outputErrorReported   = "reported"   // isolated failure notified in its thread
	outputErrorSuppressed = "suppressed" // episode began during a shared outage
)

type outputFailure struct {
	task, channel, thread string
	state                 string
	err                   error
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
		if notify {
			text := fmt.Sprintf("Arnold could not read or deliver output from Paddock task `%s`. The saved cursor is retained. An operator should inspect the task and local logs; Arnold will not reset or replay its history.", f.task)
			if e = a.Slack.Post(ctx, f.channel, f.thread, text, Hash(marker)); e != nil {
				// Stay pending so the next isolated pass retries the notice.
				a.logError("Output notice deferred", e)
				continue
			}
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
			a.Log.Info("Paddock output shared outage no longer detected; per-thread notices resume for new isolated failures", "failing", len(failures))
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
