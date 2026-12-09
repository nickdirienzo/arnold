package arnold

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// outageFixture binds n Slack threads to Paddock tasks task1..taskN whose
// output reads fail while fail(task) is true. Healthy tasks deliver one
// commentary message the first time they are read.
type outageFixture struct {
	*agentFixture
	fail func(task string) bool
	now  time.Time
}

func newOutageFixture(t *testing.T, n int) *outageFixture {
	t.Helper()
	f := &outageFixture{agentFixture: newFixture(t), fail: func(string) bool { return false }, now: time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)}
	for i := 1; i <= n; i++ {
		f.receive(incoming(fmt.Sprint(i)))
	}
	f.drain()
	if len(f.p.runs) != n {
		t.Fatalf("expected %d bound tasks, got %d", n, len(f.p.runs))
	}
	f.p.output = func(id, after string) (OutputPage, error) {
		if f.fail(id) {
			return OutputPage{}, &commandError{operation: "output", stderr: "paddock: openshell gateway unavailable: connection refused", cause: errors.New("exit status 1")}
		}
		if after == "" {
			return OutputPage{TaskID: id, Events: []OutputEvent{{ID: id + "-progress", Type: "message", TurnID: "turn1", Phase: "commentary", Text: "Working on " + id}}, NextCursor: "c1"}, nil
		}
		return OutputPage{TaskID: id, Events: []OutputEvent{}, NextCursor: after}, nil
	}
	f.install()
	return f
}

func (f *outageFixture) install() { f.a.clock = func() time.Time { return f.now } }
func (f *outageFixture) restart() {
	f.agentFixture.restart()
	f.install()
}
func (f *outageFixture) advance(d time.Duration) { f.now = f.now.Add(d) }
func (f *outageFixture) marker(task string) string {
	f.t.Helper()
	v, e := f.a.Store.Status(outputErrorMarker(task))
	if e != nil {
		f.t.Fatal(e)
	}
	return v
}
func (f *outageFixture) pollN(n int) {
	f.t.Helper()
	for range n {
		f.poll()
		f.advance(5 * time.Second)
	}
}
func failAll(string) bool { return true }
func failOnly(tasks ...string) func(string) bool {
	set := map[string]bool{}
	for _, t := range tasks {
		set[t] = true
	}
	return func(task string) bool { return set[task] }
}

// Incident regression: OrbStack stopped, every bound task's output read failed
// together, and Arnold posted a diagnostic into each of 22 old threads. Before
// this policy the first poll below posted 22 notices.
func TestSharedOutageAcrossManyBindingsDoesNotFanOut(t *testing.T) {
	f := newOutageFixture(t, 22)
	f.poll() // healthy: deliver and record cursors
	if len(f.chat.events) != 22 || len(f.chat.posts) != 0 {
		t.Fatalf("baseline delivery: events=%d posts=%d", len(f.chat.events), len(f.chat.posts))
	}
	f.fail = failAll
	f.pollN(5)
	if len(f.chat.posts) != 0 {
		t.Fatalf("shared outage fanned out %d Slack notices: %q", len(f.chat.posts), f.chat.posts[0])
	}
	for i := 1; i <= 22; i++ {
		task := fmt.Sprintf("task%d", i)
		if got := f.marker(task); got != outputErrorSuppressed {
			t.Fatalf("%s marker = %q, want suppressed", task, got)
		}
		if c, _ := f.a.Store.Cursor(task); c != "c1" {
			t.Fatalf("%s cursor changed during outage: %q", task, c)
		}
	}
	// Restart while the transport is still down (the service was booted out).
	f.restart()
	f.pollN(3)
	if len(f.chat.posts) != 0 {
		t.Fatalf("restart during outage posted %d notices", len(f.chat.posts))
	}
	// Recovery: no catch-up notices, markers clear, delivery continues.
	f.fail = func(string) bool { return false }
	f.pollN(2)
	if len(f.chat.posts) != 0 || len(f.chat.events) != 22 {
		t.Fatalf("recovery: posts=%d events=%d", len(f.chat.posts), len(f.chat.events))
	}
	for i := 1; i <= 22; i++ {
		if got := f.marker(fmt.Sprintf("task%d", i)); got != outputErrorClear {
			t.Fatalf("task%d marker after recovery = %q", i, got)
		}
	}
}

func TestOutageStartingMidPassIsRecognisedBeforeNotifying(t *testing.T) {
	f := newOutageFixture(t, 6)
	f.poll()
	// The host stops while the last task is being read: one failure only.
	f.fail = failOnly("task6")
	f.poll()
	f.fail = failAll
	f.pollN(3)
	if len(f.chat.posts) != 0 {
		t.Fatalf("staggered outage posted %d notices", len(f.chat.posts))
	}
	if got := f.marker("task6"); got != outputErrorSuppressed {
		t.Fatalf("first failing task marker = %q", got)
	}
}

func TestIsolatedFailureNotifiesOnceAndSurvivesRestart(t *testing.T) {
	f := newOutageFixture(t, 5)
	f.poll()
	f.fail = failOnly("task3")
	f.poll()
	if len(f.chat.posts) != 0 || f.marker("task3") != outputErrorPending {
		t.Fatalf("first isolated failure: posts=%d marker=%q", len(f.chat.posts), f.marker("task3"))
	}
	f.poll()
	if len(f.chat.posts) != 0 || f.marker("task3") != outputErrorReported {
		t.Fatalf("confirmed isolated failure was not reported: %q", f.chat.posts)
	}
	f.pollN(3)
	f.restart()
	f.pollN(3)
	if len(f.chat.posts) != 0 {
		t.Fatalf("isolated notice repeated: %d", len(f.chat.posts))
	}
	// Healthy tasks keep delivering throughout.
	f.p.output = wrapWithNewTurn(f.p.output, "task1")
	f.poll()
	if last := f.chat.events[len(f.chat.events)-1]; last.Task != "task1" || last.Text != "Follow-up" {
		t.Fatalf("healthy task output blocked: %+v", last)
	}
	// Recovery clears the episode; a later failure is a new episode.
	f.fail = func(string) bool { return false }
	f.poll()
	if f.marker("task3") != outputErrorClear {
		t.Fatalf("marker not cleared: %q", f.marker("task3"))
	}
	f.fail = failOnly("task3")
	f.pollN(2)
	if len(f.chat.posts) != 0 || f.marker("task3") != outputErrorReported {
		t.Fatalf("new isolated episode: posts=%d", len(f.chat.posts))
	}
}

func wrapWithNewTurn(inner func(string, string) (OutputPage, error), task string) func(string, string) (OutputPage, error) {
	return func(id, after string) (OutputPage, error) {
		if id == task && after == "c1" {
			return OutputPage{TaskID: id, Events: []OutputEvent{{ID: "follow", Type: "message", TurnID: "turn2", Phase: "final_answer", Text: "Follow-up"}}, NextCursor: "c2"}, nil
		}
		return inner(id, after)
	}
}

func TestIsolatedSignalWorksWhileSlackOffline(t *testing.T) {
	f := newOutageFixture(t, 4)
	f.poll()
	f.fail = failOnly("task2")
	f.poll()
	f.chat.postErr = errors.New("slack offline")
	f.poll()
	if f.marker("task2") != outputErrorReported {
		t.Fatalf("private notice should be recorded: %q", f.marker("task2"))
	}
	f.chat.postErr = nil
	f.pollN(3)
	if len(f.chat.posts) != 0 || f.marker("task2") != outputErrorReported {
		t.Fatalf("notice retry: posts=%d marker=%q", len(f.chat.posts), f.marker("task2"))
	}
}

func TestOutageCooldownSuppressesFlappingDuringRecovery(t *testing.T) {
	f := newOutageFixture(t, 8)
	f.poll()
	f.fail = failAll
	f.pollN(2)
	f.fail = func(string) bool { return false }
	f.poll()
	// Shortly after recovery one sandbox flaps; still treated as the outage.
	f.fail = failOnly("task5")
	f.pollN(4)
	if len(f.chat.posts) != 0 || f.marker("task5") != outputErrorSuppressed {
		t.Fatalf("flap within cooldown: posts=%d marker=%q", len(f.chat.posts), f.marker("task5"))
	}
	// The cooldown is persisted, so a restart inside it still suppresses.
	f.fail = func(string) bool { return false }
	f.poll()
	f.restart()
	f.fail = failOnly("task6")
	f.pollN(2)
	if len(f.chat.posts) != 0 {
		t.Fatalf("restart within cooldown posted %d notices", len(f.chat.posts))
	}
	// After the cooldown, isolated failures are reported again.
	f.fail = func(string) bool { return false }
	f.poll()
	f.advance(sharedOutputCooldown)
	f.fail = failOnly("task7")
	f.pollN(2)
	if len(f.chat.posts) != 0 || f.marker("task7") != outputErrorReported {
		t.Fatalf("post-cooldown isolated failure: %q", f.chat.posts)
	}
}

// State left by the incident: some threads were already notified and others
// were still clear when the service was booted out. Restarting with the
// transport down or recovered must not post catch-up notices.
func TestRestartWithIncidentMarkersDoesNotCatchUp(t *testing.T) {
	for _, down := range []bool{true, false} {
		t.Run(fmt.Sprintf("transport_down=%v", down), func(t *testing.T) {
			f := newOutageFixture(t, 22)
			f.poll()
			for i := 1; i <= 22; i++ {
				state := outputErrorClear
				if i%2 == 0 {
					state = outputErrorReported
				}
				if e := f.a.Store.Observed(outputErrorMarker(fmt.Sprintf("task%d", i)), state); e != nil {
					t.Fatal(e)
				}
			}
			f.restart()
			if down {
				f.fail = failAll
			}
			f.pollN(4)
			if len(f.chat.posts) != 0 {
				t.Fatalf("restart posted %d catch-up notices", len(f.chat.posts))
			}
			f.fail = func(string) bool { return false }
			f.poll()
			for i := 1; i <= 22; i++ {
				if got := f.marker(fmt.Sprintf("task%d", i)); got != outputErrorClear {
					t.Fatalf("task%d marker = %q after recovery", i, got)
				}
			}
			if len(f.chat.posts) != 0 {
				t.Fatalf("recovery posted %d notices", len(f.chat.posts))
			}
		})
	}
}

func TestPartialOutageKeepsHealthyDeliveryAndBoundsLogs(t *testing.T) {
	f := newOutageFixture(t, 6)
	var logs bytes.Buffer
	f.a.Log = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	f.fail = failOnly("task1", "task2", "task3", "task4")
	// The transport outage also breaks task status reads.
	saved := map[string]Task{}
	for _, id := range []string{"task1", "task2", "task3", "task4"} {
		saved[id] = f.p.tasks[id]
		delete(f.p.tasks, id)
	}
	f.pollN(6)
	if len(f.chat.posts) != 0 {
		t.Fatalf("partial outage posted %d notices", len(f.chat.posts))
	}
	if len(f.chat.events) != 2 || f.chat.events[0].Task != "task5" || f.chat.events[1].Task != "task6" {
		t.Fatalf("healthy tasks not delivered: %+v", f.chat.events)
	}
	out := logs.String()
	if n := strings.Count(out, "shared outage; suppressing"); n != 1 {
		t.Fatalf("aggregate outage lines = %d, want 1:\n%s", n, out)
	}
	if strings.Contains(out, "Output delivery deferred for") {
		t.Fatalf("per-task errors logged during shared outage:\n%s", out)
	}
	if !strings.Contains(out, "failing=4") || !strings.Contains(out, "connection refused") {
		t.Fatalf("aggregate line lacks count or cause:\n%s", out)
	}
	if strings.Contains(out, "Status deferred for") || strings.Count(out, "Paddock status deferred for multiple tasks") != 6 {
		t.Fatalf("status failures not aggregated per pass:\n%s", out)
	}
	for id, task := range saved {
		f.p.tasks[id] = task
	}
	f.fail = func(string) bool { return false }
	f.pollN(3)
	if n := strings.Count(logs.String(), "shared outage no longer detected"); n != 1 {
		t.Fatalf("recovery lines = %d:\n%s", n, logs.String())
	}
}

func TestSharedOutputFailurePolicy(t *testing.T) {
	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		failures, fresh int
		lastShared      time.Time
		want            bool
	}{
		{0, 0, time.Time{}, false},
		{0, 0, now, false},
		{1, 1, time.Time{}, false},
		{sharedOutputFailureThreshold - 1, sharedOutputFailureThreshold - 1, time.Time{}, false},
		{sharedOutputFailureThreshold, sharedOutputFailureThreshold, time.Time{}, true},
		{22, 22, time.Time{}, true},
		{22, 0, time.Time{}, false}, // long-broken tasks alone do not imply an outage
		{22, 0, now.Add(-time.Minute), true},
		{1, 1, now.Add(-sharedOutputCooldown + time.Second), true},
		{1, 1, now.Add(-sharedOutputCooldown), false},
	} {
		if got := sharedOutputFailure(c.failures, c.fresh, now, c.lastShared); got != c.want {
			t.Errorf("sharedOutputFailure(%d, %d, last=%v) = %v", c.failures, c.fresh, c.lastShared, got)
		}
	}
	for _, c := range []struct {
		previous string
		shared   bool
		next     string
		notify   bool
	}{
		{"", false, outputErrorPending, false},
		{outputErrorClear, false, outputErrorPending, false},
		{outputErrorPending, false, outputErrorReported, true},
		{outputErrorReported, false, outputErrorReported, false},
		{outputErrorSuppressed, false, outputErrorSuppressed, false},
		{"", true, outputErrorSuppressed, false},
		{outputErrorPending, true, outputErrorSuppressed, false},
		{outputErrorReported, true, outputErrorReported, false},
	} {
		next, notify := nextOutputErrorState(c.previous, c.shared)
		if next != c.next || notify != c.notify {
			t.Errorf("nextOutputErrorState(%q, %v) = %q, %v", c.previous, c.shared, next, notify)
		}
	}
}

// Long-broken historical bindings (already reported or suppressed) must not
// keep the shared classification alive and mute later isolated failures.
func TestPersistentOldFailuresDoNotMuteNewIsolatedFailures(t *testing.T) {
	f := newOutageFixture(t, 10)
	f.poll()
	f.fail = failOnly("task1", "task2", "task3", "task4")
	f.pollN(2) // shared: four tasks suppressed and never recover
	f.advance(sharedOutputCooldown)
	f.pollN(5)
	if len(f.chat.posts) != 0 {
		t.Fatalf("persistent suppressed failures posted %d notices", len(f.chat.posts))
	}
	f.fail = failOnly("task1", "task2", "task3", "task4", "task8")
	f.pollN(2)
	if len(f.chat.posts) != 0 || f.marker("task8") != outputErrorReported {
		t.Fatalf("new isolated failure muted by old failures: %q", f.chat.posts)
	}
	for _, id := range []string{"task1", "task2", "task3", "task4"} {
		if f.marker(id) != outputErrorSuppressed {
			t.Fatalf("%s marker = %q", id, f.marker(id))
		}
	}
}

func TestTwoIndependentFailuresInOnePassAreBothReported(t *testing.T) {
	f := newOutageFixture(t, 10)
	f.poll()
	f.fail = failOnly("task2", "task9")
	f.pollN(4)
	if len(f.chat.posts) != 0 || f.marker("task2") != outputErrorReported || f.marker("task9") != outputErrorReported {
		t.Fatalf("independent failures: %q", f.chat.posts)
	}
}
