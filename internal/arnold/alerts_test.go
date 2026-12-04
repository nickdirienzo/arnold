package arnold

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func recurringFixture(t *testing.T) *agentFixture {
	f := sharedContextFixture(t)
	f.a.Config.Triggers[0].RecurringAlerts = true
	return f
}

// Use the message event that goes through the Socket Mode envelope decoder.
func occurrence(ts, state, monitor, group string) Envelope {
	body := fmt.Sprintf(`{"team_id":"T1","event":{"type":"message","channel":"C1","ts":%q,"bot_id":"B2","subtype":"bot_message","text":%q}}`,
		ts, fmt.Sprintf("arnold-alert-v1 %s %s %s\nSynthetic 500 sample %s", state, monitor, group, ts))
	var e Envelope
	if err := json.Unmarshal([]byte(body), &e); err != nil {
		panic(err)
	}
	return e
}

func firing(ts string) Envelope { return occurrence(ts, "firing", "monitor-7", "zone-a") }

func TestConcurrentRecurringAlertsLaunchOnce(t *testing.T) {
	f := recurringFixture(t)
	const count = 12
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make(chan error, count*3)
	for i := 1; i <= count; i++ {
		wg.Add(1)
		go func(i int) {
			<-start
			defer wg.Done()
			e := firing(fmt.Sprint(i))
			for range 2 {
				_, err := f.a.Receive(e)
				if err != nil {
					errs <- err
				}
			}
			if err := f.a.Drain(testContext); err != nil {
				errs <- err
			}
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	f.drain()
	if len(f.p.runs) != 1 || len(f.p.messages) != count-1 {
		t.Fatalf("runs=%d messages=%d", len(f.p.runs), len(f.p.messages))
	}
	run := f.p.runs[0]
	seen := map[string]bool{run.ExternalID: true}
	for _, m := range f.p.messages {
		if seen[m.ID] || m.Task != "task1" || !strings.Contains(m.Text, "Current message from automation:monitor:") {
			t.Fatal(m)
		}
		seen[m.ID] = true
	}
	for i := 1; i <= count; i++ {
		key := "T1:C1:" + fmt.Sprint(i)
		if !seen[Hash(key)] {
			t.Fatal("missing occurrence", key)
		}
	}
	var n int
	if err := f.a.Store.db.QueryRow("SELECT COUNT(*) FROM receipts WHERE phase='done' AND task='task1' AND payload IS NULL").Scan(&n); err != nil || n != count {
		t.Fatal("durable evidence", n, err)
	}
}

func TestRecurringRepliesAndApprovalThread(t *testing.T) {
	f := recurringFixture(t)
	f.receive(firing("1"))
	f.receive(firing("2"))
	f.chat.postErr = errors.New("post unavailable")
	f.drain()
	if len(f.chat.posts) != 0 || len(f.p.runs) != 1 || len(f.p.messages) != 1 {
		t.Fatal("link lookup changed dispatch")
	}
	f.restart()
	f.chat.postErr = nil
	f.drain()
	if len(f.chat.posts) != 1 || !strings.Contains(f.chat.posts[0], "/C1/1|") || f.chat.postThreads[0] != "C1:2" {
		t.Fatal(f.chat.posts, f.chat.postThreads)
	}
	for i, thread := range []string{"1", "2"} {
		e := followup(fmt.Sprint(3+i), "U3", "review this sample")
		e.Event.ThreadTS = thread
		f.receive(e)
	}
	f.drain()
	if len(f.p.runs) != 1 || len(f.p.messages) != 3 || f.requester("task1") != "automation:monitor" {
		t.Fatal(f.p.runs, f.p.messages)
	}
	for i, m := range f.p.messages[1:] {
		want := "Current message from U3:\nreview this sample"
		if i == 1 {
			want = "Follow-up in Slack thread T1:C1:2.\n\n" + want
		}
		if m.Task != "task1" || m.Text != want {
			t.Fatal(m)
		}
	}
	refs, err := f.a.Store.accessWatches()
	if err != nil || !reflect.DeepEqual(refs, []TaskRef{{Key: "T1:C1:1", Task: "task1"}}) {
		t.Fatal("approval watch", refs, err)
	}
	f.p.output = func(id, after string) (OutputPage, error) {
		page := OutputPage{TaskID: id, NextCursor: after, Events: []OutputEvent{}}
		if after == "" {
			page.NextCursor = "end"
			page.Events = append(page.Events, OutputEvent{ID: "answer", Type: "message", TurnID: "turn", Phase: "final_answer", Text: "sample answer"})
		}
		return page, nil
	}
	f.poll()
	f.restart()
	f.poll()
	if len(f.chat.events) != 1 || f.chat.events[0].ThreadTS != "1" || f.chat.events[0].Channel != "C1" {
		t.Fatal("output route", f.chat.events)
	}
	e := followup("5", "U2", "use my profile")
	e.Event.ThreadTS = "2"
	f.receive(e)
	f.drain()
	if len(f.p.runs) != 2 || f.p.runs[1].Actor != "U2" || f.p.runs[1].Context["thread_ts"] != "2" {
		t.Fatal("alias handoff", f.p.runs)
	}
}

func TestRecurringFallbackAndScope(t *testing.T) {
	for _, kind := range []string{"missing", "missing group", "duplicate", "body", "unknown state", "overlong", "text-only", "opt-out", "human", "other bot", "other bot trigger", "other group", "other monitor", "repo", "identity", "profile", "agent", "channel", "workspace"} {
		t.Run(kind, func(t *testing.T) {
			f := recurringFixture(t)
			f.receive(firing("1"))
			f.drain()
			e := firing("2")
			switch kind {
			case "missing":
				e.Event.Text = "500"
			case "missing group":
				e.Event.Text = "arnold-alert-v1 firing monitor-7\n500"
			case "duplicate":
				e.Event.Text += "\narnold-alert-v1 firing monitor-7 zone-b"
			case "body":
				e.Event.Text = "500 quoted message\n" + e.Event.Text
			case "unknown state":
				e = occurrence("2", "unknown", "monitor-7", "zone-a")
			case "overlong":
				e = occurrence("2", "firing", "monitor-7", strings.Repeat("a", 129))
			case "text-only":
				e.Event.Text = "Synthetic 500 sample 1"
			case "opt-out":
				f.a.Config.Triggers[0].RecurringAlerts = false
			case "human":
				e.Event.BotID = ""
				e.Event.Subtype = ""
				e.Event.User = "U1"
				e.Event.Text += " <@UA>"
			case "other bot":
				f.a.Config.Channels["C1"] = Route{Repo: "project", AutoSubscribe: true, AutoSubscribeBots: true}
				e.Event.BotID = "B3"
			case "other bot trigger":
				f.a.Config.Triggers[0].BotID = "B3"
				e.Event.BotID = "B3"
			case "other group":
				e = occurrence("2", "firing", "monitor-7", "zone-b")
			case "other monitor":
				e = occurrence("2", "firing", "monitor-8", "zone-a")
			case "repo":
				f.a.Config.Channels["C1"] = Route{Repo: "other-repo"}
			case "identity":
				f.a.Config.Automation.Identity = "other"
			case "profile":
				f.a.Config.Automation.Profile = "investigation"
			case "agent":
				f.a.Config.Agent = "claude"
			case "channel":
				f.a.Config.Channels["C2"] = Route{Repo: "project"}
				f.a.Config.Triggers[0].Channel = "C2"
				e.Event.Channel = "C2"
			case "workspace":
				f.a.Config.TeamID = "T2"
				e.TeamID = "T2"
			}
			if f.receive(e) == "" {
				t.Fatal("fixture was not admitted")
			}
			f.drain()
			if len(f.p.runs) != 2 || len(f.p.messages) != 0 {
				t.Fatal("ambiguous or incompatible occurrence joined", f.p.messages)
			}
		})
	}
}

func TestRecurringLifetime(t *testing.T) {
	for _, closeBy := range []string{"resolved", "stopped", "observed stop then resume"} {
		t.Run(closeBy, func(t *testing.T) {
			f := recurringFixture(t)
			f.receive(firing("1"))
			f.drain()
			task := f.p.tasks["task1"]
			task.LastTurn.State = "completed"
			f.p.tasks["task1"] = task
			if closeBy == "resolved" {
				f.receive(occurrence("2", "resolved", "monitor-7", "zone-a"))
				f.drain()
				if len(f.p.messages) != 1 || f.p.messages[0].Task != "task1" {
					t.Fatal("resolution evidence", f.p.messages)
				}
			} else {
				task.Status = "stopped"
				f.p.tasks["task1"] = task
				if closeBy == "observed stop then resume" {
					f.poll()
					task.Status = "running"
					f.p.tasks["task1"] = task
				}
			}
			f.restart()
			f.receive(firing("3"))
			f.receive(firing("4"))
			f.drain()
			if len(f.p.runs) != 2 || f.p.messages[len(f.p.messages)-1].Task != "task2" {
				t.Fatal("reopening", f.p.runs, f.p.messages)
			}
			f.receive(followup("5", "U3", "old thread"))
			f.drain()
			if f.p.messages[len(f.p.messages)-1].Task != "task1" {
				t.Fatal("old thread moved")
			}
		})
	}
}

// Model a successful external launch whose reply was lost before local Bind.
type lostRunReply struct {
	*fakePaddock
	attempts []RunOptions
}

func (p *lostRunReply) Run(ctx context.Context, o RunOptions) (Task, error) {
	p.attempts = append(p.attempts, o)
	if len(p.attempts) == 1 {
		if _, err := p.fakePaddock.Run(ctx, o); err != nil {
			return Task{}, err
		}
		return Task{}, errors.New("simulated lost response")
	}
	if !reflect.DeepEqual(o, p.attempts[0]) {
		return Task{}, errors.New("different dispatch")
	}
	return p.tasks["task1"], nil
}
func TestRecurringLostLaunchReply(t *testing.T) {
	f := recurringFixture(t)
	p := &lostRunReply{fakePaddock: f.p}
	f.a.Paddock = p
	f.receive(firing("1"))
	f.receive(firing("2"))
	f.drain()
	if len(p.attempts) != 1 || len(p.messages) != 0 {
		t.Fatal("second root raced the pending owner", p.attempts)
	}
	f.restart()
	f.a.Paddock = p
	f.chat.contextErr = errors.New("must use frozen launch")
	f.drain()
	if len(p.runs) != 1 || len(p.attempts) != 2 || len(p.messages) != 1 || p.messages[0].ID != Hash("T1:C1:2") {
		t.Fatal("recovery launched or lost work", p.attempts, p.messages)
	}
}

func TestRecurringUncertainOccurrence(t *testing.T) {
	for _, status := range []string{"uncertain", "claimed"} {
		t.Run(status, func(t *testing.T) {
			f := recurringFixture(t)
			f.receive(firing("1"))
			f.drain()
			f.p.messageStatus = "pending"
			id := f.receive(firing("2"))
			f.receive(firing("3"))
			f.drain()
			if len(f.p.messages) != 1 {
				t.Fatal("pending occurrence overtaken")
			}
			f.restart()
			f.p.messageStatus = status
			f.drain()
			if len(f.p.messages) != 3 || f.p.messages[0] != f.p.messages[1] {
				t.Fatal("pending retry changed", f.p.messages)
			}
			f.restart()
			f.p.messageStatus = ""
			f.drain()
			if f.receive(firing("2")) != "" || len(f.p.messages) != 3 {
				t.Fatal("uncertain replay")
			}
			outcome, err := f.a.Store.Status("uncertain:" + id)
			if err != nil || outcome != "task1" {
				t.Fatal(outcome, err)
			}
			e := followup("4", "U3", "check evidence")
			e.Event.ThreadTS = "2"
			f.receive(e)
			f.drain()
			if len(f.p.runs) != 1 || f.p.messages[len(f.p.messages)-1].Task != "task1" {
				t.Fatal("uncertain occurrence lost its investigation")
			}
		})
	}
}

func TestLateAlertCannotReopenOrCloseNewInvestigation(t *testing.T) {
	f := recurringFixture(t)
	f.receive(firing("10.000001"))
	f.receive(occurrence("10.000004", "resolved", "monitor-7", "zone-a"))
	f.drain()
	f.restart()
	f.receive(firing("10.000003")) // before the previous close
	f.receive(firing("10.000007")) // first event in a fresh investigation
	f.receive(occurrence("10.000006", "resolved", "monitor-7", "zone-a"))
	f.receive(firing("10.000008"))
	f.drain()
	if len(f.p.runs) != 4 || len(f.p.messages) != 2 || f.p.messages[1].Task != "task3" {
		t.Fatal("late evidence altered an investigation", f.p.runs, f.p.messages)
	}
	var open int
	if err := f.a.Store.db.QueryRow("SELECT COUNT(*) FROM alert_investigations WHERE open=1").Scan(&open); err != nil || open != 1 {
		t.Fatal(open, err)
	}
}

func TestRecurringFrozenRoutingAndRevocation(t *testing.T) {
	f := recurringFixture(t)
	f.receive(firing("1"))
	f.drain()
	f.p.messageStatus = "pending"
	f.receive(firing("2"))
	f.drain()
	first := f.p.messages[0]
	f.restart()
	f.a.Config.Triggers[0].RecurringAlerts = false
	f.drain()
	if len(f.p.messages) != 1 || len(f.p.runs) != 1 {
		t.Fatal("revoked recurrence replayed")
	}
	f.a.Config.Triggers[0].RecurringAlerts = true
	task := f.p.tasks["task1"]
	task.Status = "stopped"
	f.p.tasks["task1"] = task
	// Retrying the frozen message observes the stop before it can resume task1.
	f.p.messageStatus = "delivered"
	f.receive(firing("3"))
	f.drain()
	if len(f.p.runs) != 2 || len(f.p.messages) != 2 || first != f.p.messages[1] {
		t.Fatal("retargeted frozen message", f.p.messages, f.p.runs)
	}
}

func TestIndeterminateInvestigationDefersOnlyItsGroup(t *testing.T) {
	f := recurringFixture(t)
	f.receive(firing("1"))
	f.drain()
	task := f.p.tasks["task1"]
	task.Status = "unrecognized"
	f.p.tasks["task1"] = task
	f.receive(firing("2"))
	f.receive(occurrence("3", "firing", "monitor-7", "zone-b"))
	f.drain()
	if len(f.p.runs) != 2 || len(f.p.messages) != 0 {
		t.Fatal("unrelated group blocked or unknown task reused")
	}
	task.Status = "running"
	f.p.tasks["task1"] = task
	f.restart()
	f.drain()
	if len(f.p.runs) != 2 || len(f.p.messages) != 1 || f.p.messages[0].Task != "task1" {
		t.Fatal(f.p.messages)
	}
}

func TestEarlierThreadBindingWinsOverRecurringRoot(t *testing.T) {
	f := recurringFixture(t)
	f.receive(firing("1"))
	f.drain()
	e := followup("3", "U3", "<@UA> investigate")
	e.Event.ThreadTS = "2"
	f.receive(e)
	f.drain()
	f.receive(firing("2"))
	f.receive(firing("4"))
	f.drain()
	if len(f.p.runs) != 2 || len(f.p.messages) != 2 || f.p.messages[0].Task != "task2" || f.p.messages[1].Task != "task1" {
		t.Fatal(f.p.messages)
	}
}

func TestLinkedAlertCannotHostApprovalCard(t *testing.T) {
	f := recurringFixture(t)
	f.receive(firing("1"))
	f.receive(firing("2"))
	f.drain()
	proposal := AccessProposal{
		ID: "example", TaskID: "task1", Revision: "r1", Kind: "network",
		Summary: "Read synthetic probe results", Status: "pending",
		Fresh: true, Actionable: true, CanApprove: true,
	}
	if _, err := f.a.Store.saveAccessProposal(TaskRef{Key: "T1:C1:2", Task: "task1"}, proposal); err == nil {
		t.Fatal("alias admitted an approval card")
	}
	chat := &orchestrationAccessChat{fakeChat: f.chat}
	f.a.Slack = chat
	f.a.Paddock = &orchestrationAccessPaddock{fakePaddock: f.p, proposals: []AccessProposal{proposal}}
	f.a.Config.AccessApprovers = []string{"U1"}
	if err := f.a.PollAccess(testContext); err != nil {
		t.Fatal(err)
	}
	if len(chat.posted) != 1 || chat.posted[0].TS != "1" {
		t.Fatal("approval card routed outside original thread", chat.posted)
	}
}

func TestUncertainNoticeSurvivesMissingPermalink(t *testing.T) {
	f := recurringFixture(t)
	f.receive(firing("1"))
	f.drain()
	f.p.messageStatus = "claimed"
	f.chat.permalinkErr = errors.New("missing root")
	f.receive(firing("2"))
	f.drain()
	if len(f.chat.posts) != 1 || !strings.Contains(f.chat.posts[0], "uncertain") || !strings.Contains(f.chat.posts[0], "timestamp `1`") || f.chat.postThreads[0] != "C1:2" {
		t.Fatal(f.chat.posts, f.chat.postThreads)
	}
}

func TestRecurringAlertsRequireBotTrigger(t *testing.T) {
	c := configFixture()
	c.Triggers[0].BotID = ""
	c.Triggers[0].UserID = "U1"
	c.Triggers[0].RecurringAlerts = true
	if err := c.Validate(); err == nil {
		t.Fatal("human trigger may not assert recurrence")
	}
}

func TestRecurringAlertAfterIdleExpiryAndResolution(t *testing.T) {
	for _, agent := range []string{"codex", "claude"} {
		t.Run(agent, func(t *testing.T) {
			f := recurringFixture(t)
			f.a.Config.Agent = agent
			f.receive(firing("1"))
			f.drain()
			task := f.p.tasks["task1"]
			task.Status = "stopped"
			task.Session.Generation = 2
			task.Terminal.State = "missing"
			task.LastTurn.State = "completed"
			task.Idle = &IdleCheckpoint{Generation: 2, Phase: "draining", DrainConfirmed: true}
			f.p.tasks[task.ID] = task
			f.poll()
			id := f.receive(firing("2"))
			f.drain()
			if len(f.p.runs) != 1 || len(f.p.messages) != 0 {
				t.Fatal("dispatched during idle cleanup", f.p.runs, f.p.messages)
			}

			task.Idle.Phase, task.Idle.PaneClosed = "expired", true
			f.p.tasks[task.ID] = task
			f.poll()
			f.restart()
			f.p.messageStatus = "pending"
			f.drain()
			f.restart()
			f.p.messageStatus = "delivered"
			f.drain()
			if len(f.p.runs) != 1 || len(f.p.messages) != 2 || f.p.messages[0] != f.p.messages[1] ||
				f.p.messages[0].Task != task.ID || f.p.messages[0].ID != id || f.receive(firing("2")) != "" {
				t.Fatal("idle expiry lost the original investigation or receipt", f.p.runs, f.p.messages)
			}

			f.receive(occurrence("3", "resolved", "monitor-7", "zone-a"))
			f.drain()
			if len(f.p.messages) != 3 || f.p.messages[2].Task != task.ID {
				t.Fatal("resolution lost its investigation", f.p.messages)
			}
			f.restart()
			f.receive(firing("4"))
			f.receive(firing("5"))
			f.drain()
			if len(f.p.runs) != 2 || len(f.p.messages) != 4 || f.p.messages[3].Task != "task2" {
				t.Fatal("new firing did not reopen exactly once", f.p.runs, f.p.messages)
			}
		})
	}
}

func TestIdleExpiryRequiresRetainedConversation(t *testing.T) {
	for _, scenario := range []string{"different generation", "missing generation", "missing conversation", "unconfirmed drain", "open pane", "workspace removed", "archived"} {
		t.Run(scenario, func(t *testing.T) {
			task := Task{Status: "stopped", Idle: &IdleCheckpoint{Generation: 1, Phase: "expired", DrainConfirmed: true, PaneClosed: true}}
			task.Session.Generation, task.Session.ConversationID = 1, "conversation"
			want := investigationPending
			switch scenario {
			case "different generation":
				task.Session.Generation++
			case "missing generation":
				task.Session.Generation, task.Idle.Generation = 0, 0
			case "missing conversation":
				task.Session.ConversationID = ""
			case "unconfirmed drain":
				task.Idle.DrainConfirmed = false
			case "open pane":
				task.Idle.PaneClosed = false
			case "workspace removed":
				task.WorkspaceRemovedAt = "2026-01-01T12:00:00Z"
				want = investigationClosed
			case "archived":
				task.Archive.Phase = "archived"
				want = investigationClosed
			}
			if got := investigationLifecycle(task); got != want {
				t.Fatalf("lifecycle = %v, want %v", got, want)
			}
		})
	}
}
