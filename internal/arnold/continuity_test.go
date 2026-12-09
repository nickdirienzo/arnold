package arnold

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
)

const fixtureHead = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

type continuityRuntime struct {
	*fakePaddock
	lost                                          bool
	inventoryErr, headErr, ownersErr, launcherErr error
	status, receiptError                          string
	crash                                         bool
	successor                                     string
	launches                                      []RunOptions
}

func (p *continuityRuntime) RepositoryPath(context.Context, string) (string, error) {
	return "/fixture/project", nil
}
func (p *continuityRuntime) SandboxAbsent(context.Context, Task) (bool, error) {
	return p.lost, p.inventoryErr
}
func (p *continuityRuntime) RecoveryBase(context.Context, Task) (string, string, error) {
	return fixtureHead, "https://github.com/example/project/pull/12", p.headErr
}
func (p *continuityRuntime) CheckRecoveryOwners(context.Context, Task, string) error {
	return p.ownersErr
}
func (p *continuityRuntime) CheckRecoveryLauncher(context.Context, Task) error { return p.launcherErr }
func (p *continuityRuntime) Run(ctx context.Context, o RunOptions) (Task, error) {
	p.launches = append(p.launches, o)
	if p.successor == "" {
		next := p.tasks["task1"]
		next.ID = "task2"
		next.Status = "running"
		next.Session.ConversationID = "fresh"
		next.BaseCommit = o.Base
		sb := *next.OpenShell
		sb.ID = "fresh-sandbox"
		next.OpenShell = &sb
		next.Provenance.Context = o.Context
		next.Provenance.ExternalID = o.ExternalID
		next.LastTurn.State = "completed"
		next.LastTurn.ID = "bootstrap"
		p.tasks[next.ID] = next
		p.successor = next.ID
	}
	if p.crash {
		p.crash = false
		return Task{}, context.DeadlineExceeded
	}
	return p.tasks[p.successor], nil
}
func (p *continuityRuntime) Message(ctx context.Context, id, body, key string) (MessageReceipt, error) {
	p.messages = append(p.messages, sentMessage{id, body, key})
	status := "delivered"
	if id == "task1" {
		status = p.status
	}
	return MessageReceipt{Status: status, Error: p.receiptError, TaskID: id, ExternalID: key}, nil
}

type continuityChat struct {
	*fakeChat
	history ThreadContext
	err     error
	reads   int
}

func (c *continuityChat) ContextWithFiles(ctx context.Context, channel, ts, except string) (ThreadContext, error) {
	return ThreadContext{}, nil
}
func (c *continuityChat) DownloadImage(ctx context.Context, f SlackFile) (InputImage, error) {
	return InputImage{}, errors.New("fixture file unavailable")
}
func (c *continuityChat) RecoveryHistory(context.Context, string, string) (ThreadContext, error) {
	c.reads++
	return c.history, c.err
}

func newContinuity(t *testing.T) (*agentFixture, *continuityRuntime, *continuityChat) {
	f := newFixture(t)
	root := f.receive(incoming("1"))
	f.drain()
	old := f.p.tasks["task1"]
	old.Repo = "/fixture/project"
	old.Status = "stopped"
	old.BaseCommit = strings.Repeat("b", 40)
	old.Branch = "paddock/task1"
	old.Session.Generation = 1
	old.Provenance.ExternalID = root
	old.Provenance.Launcher = "implementation"
	old.Provenance.Caller = "test"
	old.Provenance.GitHubActor = "fixture[bot]"
	old.Provenance.Capabilities = []string{"repository.read", "repository.write"}
	old.Provenance.RequesterSource = "arnold-slack"
	old.Provenance.Context = map[string]string{"team": "T1", "channel": "C1", "thread_ts": "1", "message_ts": "1"}
	old.OpenShell = &modelSandbox{ID: "old-sandbox", Repository: "example/project", Provider: "test", Identity: json.RawMessage(`{"name":"fixture"}`), Ready: true}
	f.p.tasks[old.ID] = old
	p := &continuityRuntime{fakePaddock: f.p, lost: true, status: "pending"}
	c := &continuityChat{fakeChat: f.chat}
	for i := 1; i <= 22; i++ {
		c.history.Text += fmt.Sprintf("{\"Text\":\"historical message %d\"}\n", i)
	}
	f.a.Paddock = p
	f.a.Slack = c
	return f, p, c
}

func TestContinuityRestartAfterLaunchAndThreadRouting(t *testing.T) {
	f, p, c := newContinuity(t)
	p.crash = true
	first := f.receive(followup("21", "U1", "review the existing PR"))
	second := f.receive(followup("22", "U1", "consider the retry"))
	if err := f.a.Store.SaveCursor("task1", "old-cursor"); err != nil {
		t.Fatal(err)
	}
	f.p.output = func(id, after string) (OutputPage, error) {
		if id != "task2" || after == "old-cursor" {
			t.Fatalf("polled wrong owner or cursor %s %s", id, after)
		}
		page := OutputPage{TaskID: id, Events: []OutputEvent{}, NextCursor: after}
		switch after {
		case "":
			page.Events = []OutputEvent{public("bootstrap", "old bootstrap output", "final_answer"), {Type: "turn_finished", TurnID: "bootstrap", State: "completed"}}
			page.NextCursor = "new-tail"
		case "new-tail":
			page.Events = []OutputEvent{public("response", "current review", "final_answer")}
			page.NextCursor = "after-review"
		}
		return page, nil
	}
	f.drain()
	if p.successor == "" || len(p.messages) != 1 || p.messages[0].Task != "task1" {
		t.Fatal("launch intent was not reached")
	}
	f.restart()
	f.a.Paddock = p
	f.a.Slack = c
	var wg sync.WaitGroup
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := f.a.Drain(testContext); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if len(p.launches) != 2 || !reflect.DeepEqual(p.launches[0], p.launches[1]) || p.launches[0].Base != fixtureHead || strings.Contains(p.launches[0].Prompt, "historical") || c.reads != 1 {
		t.Fatal("unstable retry or early context disclosure")
	}
	if len(p.messages) != 3 || p.messages[1].Task != "task2" || p.messages[1].ID != first || p.messages[2].ID != second || p.messages[2].Task != "task2" {
		t.Fatal("incorrect receipt ownership", p.messages)
	}
	if !strings.Contains(p.messages[1].Text, "historical message 22") || !strings.Contains(p.messages[1].Text, "review the existing PR") || strings.Contains(p.messages[2].Text, "historical message") {
		t.Fatal("history/instruction boundary lost")
	}
	f.receive(followup("23", "U1", "next request"))
	f.drain()
	f.poll()
	if len(f.chat.events) != 1 || f.chat.events[0].Text != "current review" || f.chat.events[0].ThreadTS != "1" || len(f.chat.posts) != 0 || p.messages[3].Task != "task2" {
		t.Fatal("output or follow-up routed to stale owner")
	}
	var payload any
	if err := f.a.Store.db.QueryRow("SELECT plan FROM continuity WHERE predecessor='task1' AND successor='task2'").Scan(&payload); err != nil || payload != nil {
		t.Fatal("sensitive plan retained")
	}
}

func TestContinuityRequiresConfirmedLossAndOwnership(t *testing.T) {
	for _, name := range []string{"healthy", "present", "lease", "timeout", "outage", "archived", "changed requester", "approval", "unknown owner", "other task", "missing PR", "history denied", "launcher changed", "claimed", "uncertain"} {
		t.Run(name, func(t *testing.T) {
			f, p, c := newContinuity(t)
			old := p.tasks["task1"]
			switch name {
			case "healthy":
				old.Status = "running"
				p.status = "delivered"
			case "present":
				p.lost = false
			case "lease":
				p.receiptError = "active operation lease"
			case "timeout":
				p.receiptError = "timeout"
			case "outage":
				p.inventoryErr = errors.New("unavailable")
			case "archived":
				old.Archive.Phase = "archived"
			case "changed requester":
				old.Provenance.Requester = "U2"
			case "approval":
				old.Blocked = true
			case "unknown owner":
				if _, err := f.a.Store.db.Exec("DELETE FROM managed_tasks"); err != nil {
					t.Fatal(err)
				}
			case "other task":
				p.ownersErr = errors.New("competing owner")
			case "missing PR":
				p.headErr = errors.New("PR head unavailable")
			case "history denied":
				c.err = errors.New("missing scope")
			case "launcher changed":
				p.launcherErr = errors.New("changed")
			case "claimed", "uncertain":
				p.status = name
			}
			p.tasks["task1"] = old
			id := f.receive(followup("2", "U1", "review this"))
			f.drain()
			f.drain()
			var signals int
			if err := f.a.Store.db.QueryRow("SELECT count(*) FROM observations WHERE task LIKE 'operator:%'").Scan(&signals); err != nil {
				t.Fatal(err)
			}
			if len(p.launches) != 0 || len(f.chat.posts) != 0 {
				t.Fatal("unsafe replacement or diagnostic")
			}
			if name == "healthy" {
				if signals != 0 || len(p.messages) != 1 || c.reads != 0 {
					t.Fatal("healthy path changed")
				}
				return
			}
			if signals != 1 {
				t.Fatalf("private actions=%d", signals)
			}
			if name == "claimed" || name == "uncertain" {
				var body string
				if err := f.a.Store.db.QueryRow("SELECT payload FROM held_receipts WHERE id=?", id).Scan(&body); err != nil || !strings.Contains(body, "review this") || len(p.messages) != 1 {
					t.Fatal("uncertain receipt lost or replayed")
				}
				return
			}
			rows, err := f.a.Store.Pending()
			if err != nil || len(rows) != 1 || rows[0].ID != id {
				t.Fatal("pending request lost")
			}
		})
	}
}

func TestManualContinuityCoversOnlyConfirmedReceipts(t *testing.T) {
	for _, covered := range []bool{true, false} {
		t.Run(fmt.Sprint(covered), func(t *testing.T) {
			f, p, c := newContinuity(t)
			old := p.tasks["task1"]
			next := old
			next.ID = "manual"
			next.BaseCommit = fixtureHead
			next.Status = "running"
			next.LastTurn.State = "completed"
			next.LastTurn.ID = "existing"
			sb := *old.OpenShell
			sb.ID = "manual-sandbox"
			next.OpenShell = &sb
			p.tasks[next.ID] = next
			first := f.receive(followup("21", "U1", "review"))
			second := f.receive(followup("22", "U1", "follow up"))
			p.output = func(id, after string) (OutputPage, error) {
				return OutputPage{TaskID: id, Events: []OutputEvent{{Type: "turn_finished", TurnID: "existing", State: "completed"}}, NextCursor: "manual-tail"}, nil
			}
			d := OwnerDecision{Thread: "T1:C1:1", Successor: "manual"}
			if covered {
				d.Covered = []string{first, second}
			}
			f.a.Config.Continuity = map[string]OwnerDecision{"task1": d}
			f.drain()
			f.drain()
			f.receive(followup("23", "U1", "new reply"))
			f.drain()
			want := 4
			if covered {
				want = 2
			}
			if len(p.messages) != want || p.messages[0].Task != "task1" || p.messages[want-1].Task != "manual" || len(p.launches) != 0 || c.reads != 0 {
				t.Fatal("manual owner coverage mismatch", p.messages)
			}
			if !covered && (p.messages[1].ID != first || p.messages[2].ID != second || strings.Contains(p.messages[1].Text, "historical message")) {
				t.Fatal("new instruction lost or history replayed")
			}
		})
	}
}

func TestRecoveryHistoryPaginationAndPrivacy(t *testing.T) {
	f := newSlackFixture(t)
	f.hook = func(method string, args map[string]any) (any, int) {
		if method != "conversations.replies" || args["ts"] != "1" || args["channel"] != "C1" {
			t.Fatal("unexpected request")
		}
		page := len(f.calls)
		m := map[string]any{"ts": fmt.Sprint(page), "thread_ts": "1", "text": fmt.Sprint("message ", page), "files": []any{map[string]any{"id": "F1", "url_private": "https://files.slack.com/private-sentinel"}}, "blocks": []any{map[string]any{"elements": []any{map[string]any{"value": "secret-button-value"}}}}}
		cursor := ""
		if page < 22 {
			cursor = fmt.Sprint(page)
		}
		return map[string]any{"ok": true, "response_metadata": map[string]string{"next_cursor": cursor}, "messages": []any{m}}, 200
	}
	h, err := f.s.RecoveryHistory(testContext, "C1", "1")
	if err != nil || len(f.calls) != 22 || len(h.Files) != 22 || strings.Count(h.Text, "message ") != 22 || strings.Contains(h.Text, "private-sentinel") || strings.Contains(h.Text, "secret-button-value") {
		t.Fatal("partial or unsafe thread transfer", err)
	}
	f.hook = func(string, map[string]any) (any, int) {
		return map[string]any{"ok": true, "messages": []Event{}, "has_more": true}, 200
	}
	if _, err = f.s.RecoveryHistory(testContext, "C1", "1"); err == nil {
		t.Fatal("partial page accepted")
	}
}

func TestSandboxLossRequiresCompletePinnedInventory(t *testing.T) {
	for _, tc := range []struct {
		name, response string
		absent, fail   bool
	}{
		{"absent", `{"sandboxes":[],"next_page_token":""}`, true, false},
		{"later name match", `{"sandboxes":[{"id":"other","name":"old"}],"next_page_token":""}`, false, false},
		{"malformed", `{"sandboxes":[]}`, false, true},
		{"cycle", `{"sandboxes":[],"next_page_token":"page2"}`, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sb := &modelSandbox{ID: "old-id", Name: "old"}
			sb.Config.Binary = filepath.Join(t.TempDir(), "inventory")
			sb.Config.Gateway = "gateway"
			sb.Config.Workspace = "workspace"
			script := "#!/bin/sh\n[ \"$1 $2 $3 $4\" = '--gateway gateway --workspace workspace' ] || exit 1\nif [ \"$9\" = '--page-token' ]; then echo '" + tc.response + "'; else echo '{\"sandboxes\":[],\"next_page_token\":\"page2\"}'; fi\n"
			if err := os.WriteFile(sb.Config.Binary, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			absent, err := (Paddock{}).SandboxAbsent(testContext, Task{ID: "fixture", OpenShell: sb})
			if absent != tc.absent || (err != nil) != tc.fail {
				t.Fatal(absent, err)
			}
		})
	}
}

func TestContinuityReleaseChecksSurviveRestart(t *testing.T) {
	for _, change := range []string{"new conversation", "advanced head", "revoked original requester", "changed trust", "changed image", "worktree remapped"} {
		t.Run(change, func(t *testing.T) {
			f, p, c := newContinuity(t)
			// A second authorized participant shares the original execution profile.
			f.a.Config.Users["U3"] = f.a.Config.Users["U1"]
			id := f.receive(followup("2", "U3", "review"))
			p.output = func(task, after string) (OutputPage, error) {
				return OutputPage{TaskID: task, Events: []OutputEvent{{Type: "turn_finished", TurnID: "bootstrap", State: "completed"}}, NextCursor: "tail"}, nil
			}
			f.drain()
			f.restart()
			f.a.Paddock = p
			f.a.Slack = c
			next := p.tasks[p.successor]
			switch change {
			case "new conversation":
				next.Session.Generation++
			case "advanced head":
				p.headErr = errors.New("head changed")
			case "revoked original requester":
				delete(f.a.Config.Users, "U1")
			case "changed trust":
				next.Session.TrustProject = true
			case "changed image":
				next.OpenShell.Config.Image = "different"
			case "worktree remapped":
				next.Repo = "/different"
			}
			p.tasks[next.ID] = next
			f.drain()
			pending, err := f.a.Store.Pending()
			if err != nil || len(pending) != 1 || pending[0].ID != id || len(p.messages) != 1 || len(f.chat.posts) != 0 {
				t.Fatal("released history after ownership or authority changed")
			}
		})
	}
}

func TestReadOnlyContinuityPreservesPinnedBaseAndGuard(t *testing.T) {
	f, p, _ := newContinuity(t)
	old := p.tasks["task1"]
	old.Launcher.ReadOnly = true
	old.OpenShell.Guard = true
	old.OpenShell.GuardVersion = 2
	old.OpenShell.Image = "sha256:" + strings.Repeat("a", 64)
	old.OpenShell.Config.Image = "sha256:" + strings.Repeat("c", 64)
	next := old
	sb := *old.OpenShell
	next.OpenShell = &sb
	next.ID = "task2"
	sb.ID = "new"
	sb.Image = "sha256:" + strings.Repeat("b", 64)
	prepared := &Prepared{Agent: f.a.Config.AgentName(), Identity: old.Provenance.Identity, Profile: old.Provenance.Launcher}
	if !compatibleSuccessor(old, next, prepared, old.BaseCommit) {
		t.Fatal("rejected per-task read-only image derived from same base")
	}
	next.OpenShell.Config.Policy = "changed"
	if compatibleSuccessor(old, next, prepared, old.BaseCommit) {
		t.Fatal("accepted changed sandbox policy")
	}
}

func TestRecoveryHeadBindsOpenPRRepoRefAndSHA(t *testing.T) {
	const url = "https://github.com/example/project/pull/12"
	for _, change := range []string{"", "closed", "fork", "base", "branch", "sha", "url"} {
		head := map[string]any{"repo": map[string]string{"full_name": "example/project"}, "ref": "paddock/fixture", "sha": fixtureHead}
		pr := map[string]any{"head": head, "base": map[string]any{"repo": map[string]string{"full_name": "example/project"}}, "state": "open", "html_url": url}
		switch change {
		case "closed":
			pr["state"] = "closed"
		case "fork":
			head["repo"] = map[string]string{"full_name": "fork/project"}
		case "base":
			pr["base"] = map[string]any{}
		case "branch":
			head["ref"] = "main"
		case "sha":
			head["sha"] = "abc"
		case "url":
			pr["html_url"] = url + "3"
		}
		b, _ := json.Marshal(pr)
		sha, err := verifiedHead(strings.NewReader(string(b)), "example/project", "paddock/fixture", url)
		if change == "" && (err != nil || sha != fixtureHead) || change != "" && err == nil {
			t.Fatal(change, sha, err)
		}
	}
}

func TestContinuityPrivateOperatorSignal(t *testing.T) {
	f := newFixture(t)
	bin := filepath.Join(t.TempDir(), "notify")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\n[ \"$3\" = '--' ] && [ \"$4\" = 'fixture — inspect the retained receipt' ]\n"), 0700); err != nil {
		t.Fatal(err)
	}
	calls := 0
	f.a.notifyOperator = func(id, action string) error { calls++; return desktopSignal(bin, id, action) }
	notify := f.a.notifyOperator
	for range 2 {
		if err := f.a.operatorSignal("fixture", "pending", "inspect the retained receipt"); err != nil {
			t.Fatal(err)
		}
		f.restart()
		f.a.notifyOperator = notify
	}
	if calls != 1 || len(f.chat.posts) != 0 {
		t.Fatal("operator signal repeated or appeared in Slack")
	}
	if err := desktopSignal(bin, "fixture", "inspect the retained receipt"); err != nil {
		t.Fatal(err)
	}
}
