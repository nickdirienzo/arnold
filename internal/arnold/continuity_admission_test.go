package arnold

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// Exercise the installed CLI wire shape without provisioning a sandbox.
func inventoryFixture(t *testing.T) Paddock {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "paddock")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\ncase \"$*\" in 'artifacts task1 --json') cat \"$0.artifacts\";; 'launcher show investigation --json') cat \"$0.launcher\";; 'tasks --json') cat \"$0.tasks\";; *) exit 1;; esac\n"), 0700); err != nil {
		t.Fatal(err)
	}
	return Paddock{Binary: bin}
}
func fixtureJSON(t *testing.T, path string, v any) {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
}
func otherThreadOwner(t *testing.T, f *agentFixture, old Task, i int) recoveryOwner {
	t.Helper()
	ts := fmt.Sprint(100 + i)
	key := "T1:C1:" + ts
	item := recoveryOwner{ID: fmt.Sprintf("independent-%d", i), Repo: old.Repo, Created: "2026-12-02T00:00:00Z"}
	v := &item.Provenance
	v.Source, v.Caller, v.Requester, v.Identity, v.Launcher = "arnold-slack", old.Provenance.Caller, old.Provenance.Requester, old.Provenance.Identity, old.Provenance.Launcher
	v.Context = ownerThread{Team: "T1", Channel: "C1", ThreadTS: ts, MessageTS: ts}
	v.External = Hash(key)
	if _, err := f.a.Store.db.Exec("INSERT INTO receipts(id,key,task,phase) VALUES(?,?,?,'done')", v.External, key, item.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := f.a.Store.db.Exec("INSERT INTO thread_tasks(key,task,actor,identity,profile) VALUES(?,?,?,?,?)", key, item.ID, v.Requester, v.Identity, v.Launcher); err != nil {
		t.Fatal(err)
	}
	return item
}

// The runtime uses disposable Paddock CLI inventories and recorded native turns.
type morningRuntime struct {
	*waitingInvestigation
	cli       Paddock
	repo      string
	owners    []recoveryOwner
	uncertain bool
}

func (p *morningRuntime) Run(ctx context.Context, o RunOptions) (Task, error) {
	n, err := p.continuityRuntime.Run(ctx, o)
	// The launched task is visible in the registry even if the reply was lost.
	if p.successor != "" {
		actual := p.tasks[p.successor]
		row := recoveryOwner{ID: actual.ID, Repo: actual.Repo, Created: "2026-12-03T00:00:00Z"}
		v := &row.Provenance
		v.External, v.Caller, v.Requester, v.Identity, v.Launcher, v.Source = o.ExternalID, actual.Provenance.Caller, o.Actor, o.Identity, o.Profile, "arnold-slack"
		v.Context = ownerThread{Team: o.Context["team"], Channel: o.Context["channel"], ThreadTS: o.Context["thread_ts"], MessageTS: o.Context["message_ts"], Predecessor: o.Context["predecessor"]}
		b, e := json.Marshal(append(p.owners, row))
		if e != nil {
			return n, e
		}
		if e = os.WriteFile(p.cli.Binary+".tasks", b, 0600); e != nil {
			return n, e
		}
	}
	return n, err
}
func (p *morningRuntime) RepositoryPath(context.Context, string) (string, error) { return p.repo, nil }
func (p *morningRuntime) RecoveryBase(ctx context.Context, t Task) (string, string, error) {
	return p.cli.RecoveryBase(ctx, t)
}
func (p *morningRuntime) CheckRecoveryOwners(ctx context.Context, t Task, key string, db ...*Store) error {
	return p.cli.CheckRecoveryOwners(ctx, t, key, db...)
}
func (p *morningRuntime) Message(ctx context.Context, id, body, receipt string) (MessageReceipt, error) {
	if p.uncertain && id == p.successor {
		r, err := p.continuityRuntime.Message(ctx, id, body, receipt)
		r.Status = "uncertain"
		return r, err
	}
	return p.waitingInvestigation.Message(ctx, id, body, receipt)
}

func TestLegacyWritableInvestigationWithIndependentNewRequest(t *testing.T) {
	for _, mode := range []string{"ordinary question", "lost launch reply", "missing first receipt", "mismatched first receipt", "uncertain delivery", "unauthorized sender", "revoked before release", "missing creation receipt", "competing owner", "competing owner before release", "missing successor before release"} {
		t.Run(mode, func(t *testing.T) {
			f := newFixture(t)
			f.a.Config.Agent = "claude"
			f, p, chat := bindContinuityFixture(f)
			old := p.tasks["task1"]
			old.Repo = t.TempDir()
			git := func(args ...string) string {
				t.Helper()
				out, e := exec.Command("git", append([]string{"-C", old.Repo, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "-c", "commit.gpgSign=false", "-c", "core.hooksPath=" + os.DevNull}, args...)...).CombinedOutput()
				if e != nil {
					t.Fatalf("fixture git: %v %s", e, out)
				}
				return strings.TrimSpace(string(out))
			}
			git("init", "-b", "fixture")
			git("commit", "--allow-empty", "-m", "original base")
			old.BaseCommit = git("rev-parse", "HEAD")
			old.CreatedAt = "2026-12-01T00:00:00Z"
			old.Provenance.Capabilities = append(old.Provenance.Capabilities, "github.read", "github.write", "pull_request.create")
			p.tasks[old.ID] = old
			if _, err := f.a.Store.db.Exec("DELETE FROM managed_tasks"); err != nil {
				t.Fatal(err)
			}
			cli := inventoryFixture(t)
			fixtureJSON(t, cli.Binary+".artifacts", map[string]any{"task_id": old.ID, "branch": old.Branch, "base_commit": old.BaseCommit, "pull_requests": []string{}, "workspace_available": false, "workspace_error": "sandbox absent", "untracked_files": []string{"unpublished.txt"}})
			owners := []recoveryOwner{{ID: old.ID, Repo: old.Repo, Created: old.CreatedAt}}
			for i := range 16 {
				owners = append(owners, otherThreadOwner(t, f, old, i))
			}
			manual := recoveryOwner{ID: "manual", Repo: old.Repo, Created: "2026-12-03T00:00:00Z"}
			if mode == "competing owner" {
				owners = append(owners, manual)
			}
			fixtureJSON(t, cli.Binary+".tasks", owners)
			rt := &morningRuntime{waitingInvestigation: &waitingInvestigation{continuityRuntime: p}, cli: cli, repo: old.Repo, owners: owners, uncertain: mode == "uncertain delivery"}
			f.a.Paddock = rt
			f.a.Config.Users["U3"] = f.a.Config.Users["U1"] // U1 created the thread. U3 is its authorized teammate.
			if mode == "unauthorized sender" {
				delete(f.a.Config.Users, "U3")
			}
			one := followup("21", "U3", "Which checks finished?")
			two := followup("22", "U3", "Where should we look next?")
			first, second := f.receive(one), f.receive(two)
			if mode == "unauthorized sender" {
				f.drain()
				if first != "" || second != "" || len(p.messages)+len(p.launches)+chat.reads != 0 {
					t.Fatal("unadmitted sender triggered recovery")
				}
				return
			}
			if first == "" || second == "" {
				t.Fatal("admission missing")
			}
			if mode == "missing creation receipt" {
				if _, err := f.a.Store.db.Exec("DELETE FROM receipts WHERE id=?", old.Provenance.ExternalID); err != nil {
					t.Fatal(err)
				}
			}
			p.crash = mode == "lost launch reply"
			if err := f.a.Store.SaveCursor(old.ID, "predecessor-tail"); err != nil {
				t.Fatal(err)
			}
			f.drain()
			if mode == "ordinary question" {
				var consistent bool
				err := f.a.Store.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM continuity c JOIN threads t USING(key)
 JOIN output_cursors o ON o.task=c.successor JOIN receipts r ON r.id=c.receipt
 WHERE c.key=? AND c.predecessor=? AND c.successor=t.task AND c.successor=? AND o.cursor=?
 AND r.phase='pending' AND json_extract(r.payload,'$.prepared.target.task')=c.successor)`,
					"T1:C1:1", old.ID, p.successor, "bootstrap-end").Scan(&consistent)
				if err != nil || !consistent || len(p.messages) != 1 {
					t.Fatal("binding and fresh relay cursor did not switch before the first delivery", err)
				}
			}
			switch mode {
			case "lost launch reply":
				if p.successor == "" || len(p.messages) != 1 {
					t.Fatal("launch did not precede failure")
				}
				f.restart()
				f.a.Paddock, f.a.Slack = rt, chat
			case "revoked before release":
				delete(f.a.Config.Users, "U3")
			case "missing successor before release":
				fixtureJSON(t, cli.Binary+".tasks", owners)
			case "competing owner before release":
				var rows []recoveryOwner
				b, e := os.ReadFile(cli.Binary + ".tasks")
				if e != nil {
					t.Fatal(e)
				}
				if e = json.Unmarshal(b, &rows); e != nil {
					t.Fatal(e)
				}
				fixtureJSON(t, cli.Binary+".tasks", append(rows, manual))
			}
			f.drain()
			f.drain()
			rows, err := f.a.Store.Pending()
			if err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "uncertain delivery":
				f.restart()
				f.a.Paddock, f.a.Slack = rt, chat
				f.drain()
				f.poll()
				var held bool
				if err := f.a.Store.db.QueryRow("SELECT EXISTS(SELECT 1 FROM held_receipts WHERE id=? AND task=?)", first, p.successor).Scan(&held); err != nil {
					t.Fatal(err)
				}
				rows, err = f.a.Store.Pending()
				if err != nil {
					t.Fatal(err)
				}
				if !held || len(rows) != 1 || rows[0].ID != second || len(p.messages) != 2 || len(p.launches) != 1 || len(chat.events) != 0 {
					t.Fatal("uncertain receipt replayed or overtaken")
				}
				return
			case "revoked before release":
				var phase string
				if err := f.a.Store.db.QueryRow("SELECT phase FROM receipts WHERE id=?", second).Scan(&phase); err != nil {
					t.Fatal(err)
				}
				if len(rows) != 1 || rows[0].ID != first || phase != "done" || len(p.messages) != 1 || len(p.launches) != 1 || len(rt.answers) != 0 {
					t.Fatal("revoked sender reached the successor or lost the reserved first receipt")
				}
				return
			case "ordinary question", "lost launch reply", "missing first receipt", "mismatched first receipt":
			default:
				if len(rows) != 2 || rows[0].ID != first || rows[1].ID != second || len(p.messages) < 1 || len(rt.answers) != 0 {
					t.Fatal("pending receipt or unverified turn changed")
				}
				if strings.HasSuffix(mode, "before release") && (len(p.launches) != 1 || len(p.messages) != 1) || !strings.HasSuffix(mode, "before release") && len(p.launches) != 0 {
					t.Fatal("incorrect launch after ownership or admission failure")
				}
				return
			}
			wantRuns := 1
			if mode == "lost launch reply" {
				wantRuns = 2
			}
			if len(p.launches) != wantRuns || len(rows) != 0 || chat.reads != 1 || len(p.messages) != 3 {
				t.Fatalf("launch calls %d, pending %d, history reads %d, messages %d", len(p.launches), len(rows), chat.reads, len(p.messages))
			}
			o := p.launches[0]
			if !reflect.DeepEqual(o, p.launches[wantRuns-1]) || o.Actor != "U1" || o.Profile != old.Provenance.Launcher || o.Identity != old.Provenance.Identity || o.Agent != "claude" || o.Base != old.BaseCommit || o.IdleTTL != old.IdleTTL || old.Launcher.ReadOnly || strings.Contains(o.Prompt, "historical") {
				t.Fatal("changed execution authority or unstable launch")
			}
			body := p.messages[1].Text
			if !strings.HasPrefix(body, bootstrapRelease) || !strings.Contains(body, "historical message 22") || !strings.Contains(body, "unpublished work is unknown") || !strings.Contains(body, one.Event.Text) || !strings.Contains(body, "Current message from U3") || strings.Contains(p.messages[2].Text, "historical message") {
				t.Fatal("incorrect history or admitted instruction")
			}
			f.poll()
			f.restart()
			f.a.Paddock, f.a.Slack = rt, chat
			if f.receive(one) != "" || f.receive(two) != "" {
				t.Fatal("duplicate admission")
			}
			switch mode {
			case "missing first receipt":
				if _, err := f.a.Store.db.Exec("DELETE FROM receipts WHERE id=?", first); err != nil {
					t.Fatal(err)
				}
			case "mismatched first receipt":
				if _, err := f.a.Store.db.Exec("UPDATE receipts SET task=? WHERE id=?", old.ID, first); err != nil {
					t.Fatal(err)
				}
			}
			third := f.receive(followup("23", "U3", "Please update the fixture and explain the change."))
			f.drain()
			if mode == "missing first receipt" || mode == "mismatched first receipt" {
				rows, err := f.a.Store.Pending()
				if err != nil || len(rows) != 1 || rows[0].ID != third || len(p.messages) != 3 || len(p.launches) != 1 {
					t.Fatal("follow-up overtook an unproven handoff receipt")
				}
				return
			}
			f.poll()
			f.poll()
			if len(p.launches) != wantRuns || len(p.messages) != 4 || len(chat.events) != 6 || len(chat.posts) != 0 {
				t.Fatal("unexpected duplicate, missing follow-up or replay")
			}
			for i, id := range []string{first, second, third} {
				m, ev := p.messages[i+1], chat.events[2*i]
				if m.Task != p.successor || m.ID != id || bound(f, id) != p.successor || ev.Task != p.successor || ev.Channel != "C1" || ev.ThreadTS != "1" || ev.Text != "Result for "+id || chat.events[2*i+1].Event.TurnID != id {
					t.Fatal("incorrect receipt, owner, output order or thread", i)
				}
			}
		})
	}
}

func TestRecoveryOwnerInventoryRequiresProofOfDisjointOwnership(t *testing.T) {
	for _, mode := range []string{"independent", "foreign reservation", "unreserved launch", "same thread", "forged foreign receipt", "partial coordinates", "different caller", "manual", "claims predecessor", "alias of this thread", "exact retry", "duplicate retry"} {
		t.Run(mode, func(t *testing.T) {
			f, p, _ := newContinuity(t)
			old := p.tasks["task1"]
			old.CreatedAt = "2026-12-01T00:00:00Z"
			key := "T1:C1:1"
			external := recoveryLaunchID(key, old.ID)
			own := recoveryOwner{ID: old.ID, Repo: old.Repo, Created: old.CreatedAt}
			other := otherThreadOwner(t, f, old, 1)
			v := &other.Provenance
			foreignKey := "T1:C1:101"
			switch mode {
			case "foreign reservation", "unreserved launch":
				parent := other.ID
				other.ID = "fresh-foreign"
				v.Context.Predecessor = parent
				v.External = recoveryLaunchID(foreignKey, parent)
				if mode == "foreign reservation" {
					receipt := Hash("T1:C1:111")
					data := Payload{Prepared: &Prepared{Target: &Binding{Task: parent}}}
					b, e := json.Marshal(data)
					if e != nil {
						t.Fatal(e)
					}
					if _, e = f.a.Store.db.Exec("INSERT INTO receipts(id,key,payload) VALUES(?,?,?)", receipt, foreignKey, string(b)); e != nil {
						t.Fatal(e)
					}
					plan, e := json.Marshal(continuityPlan{ExternalID: v.External})
					if e != nil {
						t.Fatal(e)
					}
					if _, e = f.a.Store.db.Exec("INSERT INTO continuity(predecessor,receipt,key,plan) VALUES(?,?,?,?)", parent, receipt, foreignKey, string(plan)); e != nil {
						t.Fatal(e)
					}
				}
			case "same thread":
				v.Context.ThreadTS = "1"
			case "forged foreign receipt":
				other.ID = "different-id"
			case "partial coordinates":
				v.Context = ownerThread{ThreadTS: "different-thread"}
			case "different caller":
				v.Caller = "other"
			case "manual":
				v.Source = ""
				v.Context = ownerThread{}
				v.External = ""
			case "claims predecessor":
				v.Context.Predecessor = old.ID
			case "alias of this thread":
				if _, err := f.a.Store.db.Exec("INSERT INTO thread_tasks VALUES(?,?,?,?,?)", key, other.ID, v.Requester, v.Identity, v.Launcher); err != nil {
					t.Fatal(err)
				}
			case "exact retry", "duplicate retry":
				other.ID = "launched"
				v.Context = ownerThread{Predecessor: old.ID, Team: "T1", Channel: "C1", ThreadTS: "1", MessageTS: "1"}
				v.External = external
			}
			owners := []recoveryOwner{own, other}
			if mode == "duplicate retry" {
				other.ID = "duplicate"
				owners = append(owners, other)
			}
			cli := inventoryFixture(t)
			fixtureJSON(t, cli.Binary+".tasks", owners)
			err := cli.CheckRecoveryOwners(testContext, old, external, f.a.Store)
			want := mode == "independent" || mode == "foreign reservation" || mode == "exact retry"
			if (err == nil) != want {
				t.Fatalf("expected accepted=%t got %v", want, err)
			}
		})
	}
}
