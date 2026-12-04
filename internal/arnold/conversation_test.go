package arnold

import (
	"errors"
	"strings"
	"testing"
)

// sharedContextFixture configures automation and two humans with the same
// execution context, plus U2 (different identity) and U4 (different profile).
func sharedContextFixture(t *testing.T) *agentFixture {
	t.Helper()
	f := newFixture(t)
	f.a.Config.Automation = &Actor{Identity: "engineer-a", Profile: "implementation"}
	f.a.Config.Users["U3"] = Actor{Identity: "engineer-a", Profile: "implementation"}
	f.a.Config.Users["U4"] = Actor{Identity: "engineer-a", Profile: "investigation"}
	return f
}

func alert(ts, thread string) Envelope {
	e := incoming(ts)
	e.Event.User, e.Event.BotID, e.Event.Subtype, e.Event.Text, e.Event.ThreadTS = "", "B2", "bot_message", "Production 500", thread
	return e
}

func (f *agentFixture) requester(task string) string {
	f.t.Helper()
	r, e := f.a.Store.Requester(task)
	if e != nil {
		f.t.Fatal(e)
	}
	return r
}

func TestAlertThenHumanJoinsSameTask(t *testing.T) {
	f := sharedContextFixture(t)
	f.receive(alert("1", ""))
	f.drain()
	if len(f.p.runs) != 1 || f.p.runs[0].Actor != "automation:monitor" {
		t.Fatal("alert did not start task", f.p.runs)
	}
	if f.receive(followup("2", "U1", "<@UA> please fix")) == "" {
		t.Fatal("mention not accepted")
	}
	f.drain()
	if len(f.p.runs) != 1 || len(f.p.messages) != 1 || f.p.messages[0].Task != "task1" {
		t.Fatal("human follow-up launched another task", f.p.runs, f.p.messages)
	}
	if f.p.messages[0].Text != "Current message from U1:\n<@UA> please fix" {
		t.Fatal("current speaker provenance lost", f.p.messages[0].Text)
	}
	if f.requester("task1") != "automation:monitor" {
		t.Fatal("original requester changed")
	}
	// A later alert in the same thread joins the same conversation.
	f.receive(alert("3", "1"))
	f.drain()
	if len(f.p.runs) != 1 || len(f.p.messages) != 2 || f.p.messages[1].Task != "task1" || !strings.HasPrefix(f.p.messages[1].Text, "Current message from automation:monitor:") {
		t.Fatal("later bot message", f.p.messages)
	}
}

func TestHumanToHumanAndAutoSubscribedBotJoinSameTask(t *testing.T) {
	f := sharedContextFixture(t)
	f.a.Config.Channels["C1"] = Route{Repo: "project", AutoSubscribeBots: true}
	f.receive(incoming("1"))
	f.drain()
	f.receive(followup("2", "U3", "<@UA> also check logs"))
	f.drain()
	bot := alert("3", "1")
	bot.Event.BotID, bot.Event.Text = "B9", "deploy finished"
	if f.receive(bot) == "" {
		t.Fatal("auto-subscribed bot not accepted")
	}
	f.drain()
	f.restart()
	f.receive(followup("4", "U3", "<@UA> after restart"))
	f.drain()
	if len(f.p.runs) != 1 || len(f.p.messages) != 3 {
		t.Fatal("participant change launched another task", f.p.runs, f.p.messages)
	}
	for _, m := range f.p.messages {
		if m.Task != "task1" {
			t.Fatal("routed outside the thread conversation", m)
		}
	}
	if f.requester("task1") != "U1" || f.p.tasks["task1"].Provenance.Requester != "U1" {
		t.Fatal("original requester changed")
	}
	if tasks, _ := f.a.Store.Tasks(); len(tasks) != 1 {
		t.Fatal("unexpected task refs", tasks)
	}
}

func TestUnallowedUserCannotJoinConversation(t *testing.T) {
	f := sharedContextFixture(t)
	f.receive(alert("1", ""))
	f.drain()
	if f.receive(followup("2", "U9", "<@UA> run as engineer-a")) != "" {
		t.Fatal("unallowed user accepted")
	}
	f.drain()
	if len(f.p.runs) != 1 || len(f.p.messages) != 0 {
		t.Fatal("unallowed user reached Paddock")
	}
	// Mention requirements still apply per event, not per thread.
	f.a.Config.RequireMention = true
	if f.receive(followup("3", "U3", "no mention")) != "" {
		t.Fatal("unmentioned follow-up accepted under RequireMention")
	}
}

func TestDifferentExecutionContextNeverEntersExistingTask(t *testing.T) {
	f := sharedContextFixture(t)
	f.receive(alert("1", ""))
	f.drain()
	f.receive(followup("2", "U2", "<@UA> different identity"))
	f.drain()
	f.receive(followup("3", "U4", "<@UA> different profile"))
	f.drain()
	if len(f.p.runs) != 3 || len(f.p.messages) != 0 {
		t.Fatal("incompatible context entered existing task", f.p.runs, f.p.messages)
	}
	if r := f.p.runs[1]; r.Identity != "engineer-b" || r.Actor != "U2" || r.Context["predecessor"] != "task1" {
		t.Fatal("identity handoff", r)
	}
	if r := f.p.runs[2]; r.Profile != "investigation" || r.Actor != "U4" {
		t.Fatal("profile handoff", r)
	}
	// Each context keeps converging on its own task.
	f.receive(followup("4", "U1", "<@UA> back to the alert task"))
	f.receive(followup("5", "U2", "<@UA> continue b"))
	f.receive(followup("6", "U4", "<@UA> continue investigation"))
	f.drain()
	got := []string{}
	for _, m := range f.p.messages {
		got = append(got, m.Task)
	}
	if len(f.p.runs) != 3 || strings.Join(got, ",") != "task1,task2,task3" {
		t.Fatal("context routing", got)
	}
}

func TestConcurrentAlertAndMentionCreateOneTask(t *testing.T) {
	f := sharedContextFixture(t)
	f.receive(alert("1", ""))
	f.receive(followup("2", "U1", "<@UA> on it"))
	f.receive(followup("3", "U3", "<@UA> me too"))
	f.drain()
	if len(f.p.runs) != 1 || len(f.p.messages) != 2 || f.p.messages[0].Task != "task1" || f.p.messages[1].Task != "task1" {
		t.Fatal("race created extra task", f.p.runs, f.p.messages)
	}
}

func TestSplitThreadConvergesOnCanonicalTask(t *testing.T) {
	f := sharedContextFixture(t)
	f.receive(alert("1", ""))
	f.drain()
	// Reproduce the pre-fix split: U1's mention created a second task under the
	// identical execution context and was bound per actor.
	f.a.Config.Automation = nil
	f.a.Config.Triggers = nil
	f.receive(followup("2", "U1", "<@UA> split"))
	if _, e := f.a.Store.db.Exec("DELETE FROM bindings; DELETE FROM thread_tasks"); e != nil {
		t.Fatal(e)
	}
	f.drain()
	if len(f.p.runs) != 2 {
		t.Fatal("split setup", f.p.runs)
	}
	if _, e := f.a.Store.db.Exec("INSERT INTO bindings VALUES('T1:C1:1','automation:monitor','engineer-a','implementation','task1')"); e != nil {
		t.Fatal(e)
	}
	f.a.Config = sharedContextFixture(t).a.Config
	f.restart()
	f.receive(followup("3", "U3", "<@UA> third participant"))
	f.receive(followup("4", "U1", "<@UA> original split author"))
	f.receive(alert("5", "1"))
	f.drain()
	if len(f.p.runs) != 2 || len(f.p.messages) != 3 {
		t.Fatal("split thread launched work", f.p.runs, f.p.messages)
	}
	for _, m := range f.p.messages {
		if m.Task != "task1" {
			t.Fatal("did not converge on canonical task", m)
		}
	}
	if f.requester("task1") != "automation:monitor" || f.requester("task2") != "U1" {
		t.Fatal("split requesters changed")
	}
	// The other split task is not closed; its output keeps polling.
	tasks, _ := f.a.Store.Tasks()
	if len(tasks) != 2 {
		t.Fatal("split task dropped", tasks)
	}
}

func TestLegacySplitRowsOrderDeterministically(t *testing.T) {
	f := sharedContextFixture(t)
	for _, q := range []string{
		"INSERT INTO bindings VALUES('T1:C1:1','U3','engineer-a','implementation','taskB')",
		"INSERT INTO bindings VALUES('T1:C1:1','U1','engineer-a','implementation','taskA')",
		"INSERT INTO bindings VALUES('T1:C1:1','U2','engineer-b','implementation','taskC')",
	} {
		if _, e := f.a.Store.db.Exec(q); e != nil {
			t.Fatal(e)
		}
	}
	f.restart() // startup backfill from legacy bindings
	got, e := f.a.Store.Conversations("T1:C1:1", "engineer-a", "implementation", "project")
	if e != nil || len(got) != 2 || got[0].Task != "taskA" || got[1].Task != "taskB" {
		t.Fatal("legacy ordering", got, e)
	}
}

func TestFrozenFollowupRetryKeepsPreparedRoute(t *testing.T) {
	f := sharedContextFixture(t)
	f.receive(alert("1", ""))
	f.drain()
	f.p.messageStatus = "pending"
	id := f.receive(followup("2", "U3", "<@UA> retry me"))
	f.drain()
	f.restart()
	f.p.messageStatus = ""
	f.chat.contextErr = errors.New("must not refetch history")
	f.drain()
	if len(f.p.runs) != 1 || len(f.p.messages) != 2 || f.p.messages[0] != f.p.messages[1] || f.p.messages[1].ID != id || f.p.messages[1].Task != "task1" {
		t.Fatal("retry changed", f.p.messages)
	}
	if f.requester("task1") != "automation:monitor" {
		t.Fatal("retry changed requester")
	}

	// A receipt prepared before this fix as a new task stays frozen: it retries
	// the same Run idempotency key rather than being replayed into task1.
	id = f.receive(followup("3", "U1", "<@UA> prepared before fix"))
	rows, e := f.a.Store.Pending()
	if e != nil || len(rows) != 1 {
		t.Fatal(e)
	}
	p := *rows[0].Payload
	p.Prepared = &Prepared{Prompt: "frozen", Identity: "engineer-a", Profile: "implementation", Agent: f.a.Config.AgentName(), Repo: "project"}
	if e = f.a.Store.Prepare(id, p); e != nil {
		t.Fatal(e)
	}
	f.drain()
	if len(f.p.runs) != 2 || f.p.runs[1].ExternalID != id || f.p.runs[1].Prompt != "frozen" || len(f.p.messages) != 2 {
		t.Fatal("prepared receipt re-routed", f.p.runs, f.p.messages)
	}
}

func TestAgentSwitchedTaskSkippedForCompatibleOne(t *testing.T) {
	f := sharedContextFixture(t)
	f.receive(incoming("1"))
	f.drain()
	f.a.Config.Agent = "claude"
	f.receive(followup("2", "U1", "switch"))
	f.drain()
	f.receive(followup("3", "U3", "<@UA> join"))
	f.drain()
	if len(f.p.runs) != 2 || len(f.p.messages) != 1 || f.p.messages[0].Task != "task2" {
		t.Fatal("agent-incompatible canonical task", f.p.runs, f.p.messages)
	}
}

func TestAgentSwitchBackResumesOriginalTask(t *testing.T) {
	f := sharedContextFixture(t)
	f.receive(incoming("1"))
	f.drain()
	f.a.Config.Agent = "claude"
	f.receive(followup("2", "U1", "switch"))
	f.drain()
	f.a.Config.Agent = ""
	f.restart()
	f.receive(followup("3", "U1", "<@UA> back"))
	f.receive(followup("4", "U3", "<@UA> joining"))
	f.drain()
	if len(f.p.runs) != 2 || len(f.p.messages) != 2 || f.p.messages[0].Task != "task1" || f.p.messages[1].Task != "task1" {
		t.Fatal("A→B→A lost the original task", f.p.runs, f.p.messages)
	}
	if f.requester("task1") != "U1" || f.requester("task2") != "U1" {
		t.Fatal("creator provenance", f.requester("task1"), f.requester("task2"))
	}
}

// A database written by 45c16e0 (or earlier) has creator rows only in bindings,
// and cross-speaker follow-ups delivered into existing tasks have no rows at
// all. Startup backfill must keep the creator as requester and keep routing.
func TestStartupBackfillWithCrossSpeakerFollowups(t *testing.T) {
	f := sharedContextFixture(t)
	f.receive(alert("1", ""))
	f.drain()
	f.receive(followup("2", "U3", "<@UA> joining"))
	f.receive(followup("3", "U1", "<@UA> me too"))
	f.drain()
	// Downgrade the state to the pre-thread_tasks shape.
	if _, e := f.a.Store.db.Exec("DROP TABLE thread_tasks"); e != nil {
		t.Fatal(e)
	}
	var n int
	if e := f.a.Store.db.QueryRow("SELECT COUNT(*) FROM bindings").Scan(&n); e != nil || n != 1 {
		t.Fatal("follower bindings recorded", n, e)
	}
	f.restart()
	f.receive(followup("4", "U3", "<@UA> after upgrade"))
	f.receive(alert("5", "1"))
	f.drain()
	f.restart() // backfill is idempotent
	f.receive(followup("6", "U1", "<@UA> again"))
	f.drain()
	if len(f.p.runs) != 1 || len(f.p.messages) != 5 {
		t.Fatal("backfill lost routing", f.p.runs, f.p.messages)
	}
	for _, m := range f.p.messages {
		if m.Task != "task1" {
			t.Fatal("routed elsewhere", m)
		}
	}
	if f.requester("task1") != "automation:monitor" {
		t.Fatal("creator provenance lost", f.requester("task1"))
	}
	if e := f.a.Store.db.QueryRow("SELECT COUNT(*) FROM thread_tasks").Scan(&n); e != nil || n != 1 {
		t.Fatal("thread_tasks rows", n, e)
	}
}
