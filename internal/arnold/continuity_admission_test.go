package arnold

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// Exercise the installed CLI wire shape without provisioning a sandbox.
func inventoryFixture(t *testing.T) Paddock {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "paddock")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\ncase \"$*\" in 'artifacts task1 --json') cat \"$0.artifacts\";; 'tasks --json') cat \"$0.tasks\";; *) exit 1;; esac\n"), 0700); err != nil {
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

type morningRuntime struct {
	*continuityRuntime
	cli    Paddock
	repo   string
	owners []recoveryOwner
}

func (p *morningRuntime) Run(ctx context.Context, o RunOptions) (Task, error) {
	n, err := p.continuityRuntime.Run(ctx, o)
	if err != nil {
		return n, err
	}
	row := recoveryOwner{ID: n.ID, Repo: n.Repo, Created: "2026-12-03T00:00:00Z"}
	v := &row.Provenance
	v.External, v.Caller, v.Requester, v.Identity, v.Launcher, v.Source, v.Context = o.ExternalID, n.Provenance.Caller, o.Actor, o.Identity, o.Profile, "arnold-slack", ownerThread{Team: o.Context["team"], Channel: o.Context["channel"], ThreadTS: o.Context["thread_ts"], MessageTS: o.Context["message_ts"], Predecessor: o.Context["predecessor"]}
	b, err := json.Marshal(append(p.owners, row))
	if err == nil {
		err = os.WriteFile(p.cli.Binary+".tasks", b, 0600)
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

func TestLegacyWritableInvestigationWithIndependentNewRequest(t *testing.T) {
	for _, mode := range []string{"scoped receipt", "creator instruction", "ordinary question", "different receipt", "different creator", "missing creation receipt", "approval revoked before release", "changed owner before release", "missing successor before release", "competitor before release"} {
		t.Run(mode, func(t *testing.T) {
			f, p, _ := newContinuity(t)
			old := p.tasks["task1"]
			old.Repo = t.TempDir()
			git := func(args ...string) string {
				t.Helper()
				b, e := exec.Command("git", append([]string{"-C", old.Repo, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "-c", "commit.gpgSign=false", "-c", "core.hooksPath=" + os.DevNull}, args...)...).CombinedOutput()
				if e != nil {
					t.Fatalf("git fixture: %v %s", e, b)
				}
				return strings.TrimSpace(string(b))
			}
			git("init", "-b", "fixture")
			git("commit", "--allow-empty", "-m", "base")
			old.BaseCommit = git("rev-parse", "HEAD")
			old.CreatedAt = "2026-12-01T00:00:00Z"
			p.tasks[old.ID] = old
			cli := inventoryFixture(t)
			if _, err := f.a.Store.db.Exec("DELETE FROM managed_tasks"); err != nil {
				t.Fatal(err)
			}
			fixtureJSON(t, cli.Binary+".artifacts", map[string]any{"task_id": old.ID, "branch": old.Branch, "base_commit": old.BaseCommit, "pull_requests": []string{}})
			owners := []recoveryOwner{{ID: old.ID, Repo: old.Repo, Created: old.CreatedAt}}
			for i := range 16 {
				owners = append(owners, otherThreadOwner(t, f, old, i))
			}
			fixtureJSON(t, cli.Binary+".tasks", owners)
			f.a.Paddock = &morningRuntime{p, cli, old.Repo, owners}
			f.a.Config.RequireMention = true
			f.a.Config.Users["U3"] = f.a.Config.Users["U1"]
			text, who := "<@UA> Latest count?", "U1"
			if mode == "creator instruction" || mode == "different creator" || mode == "changed owner before release" || mode == "missing successor before release" || mode == "competitor before release" {
				text = "<@UA> start fresh at " + old.BaseCommit + "\nCompute the latest count."
			}
			if mode == "different creator" {
				who = "U3"
			}
			first := f.receive(followup("21", who, text))
			second := f.receive(followup("22", "U1", "<@UA> Check the example domain."))
			decision := OwnerDecision{Thread: "T1:C1:1", FreshRequest: &FreshRequest{Receipt: first, Base: old.BaseCommit}}
			switch mode {
			case "different receipt":
				decision.FreshRequest.Receipt = second
				fallthrough
			case "scoped receipt", "approval revoked before release", "missing creation receipt":
				f.a.Config.Continuity = map[string]OwnerDecision{old.ID: decision}
			}
			if mode == "missing creation receipt" {
				if _, err := f.a.Store.db.Exec("DELETE FROM receipts WHERE id=?", old.Provenance.ExternalID); err != nil {
					t.Fatal(err)
				}
			}
			p.output = func(id, after string) (OutputPage, error) {
				return OutputPage{TaskID: id, Events: []OutputEvent{{Type: "turn_finished", State: "completed", TurnID: "bootstrap"}}, NextCursor: "tail"}, nil
			}
			f.drain()
			if mode == "approval revoked before release" {
				delete(f.a.Config.Continuity, old.ID)
			}
			switch mode {
			case "changed owner before release":
				f.a.Config.Continuity = map[string]OwnerDecision{old.ID: {Thread: decision.Thread, Successor: "different"}}
			case "missing successor before release":
				fixtureJSON(t, cli.Binary+".tasks", owners)
			case "competitor before release":
				var rows []recoveryOwner
				b, err := os.ReadFile(cli.Binary + ".tasks")
				if err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal(b, &rows); err != nil {
					t.Fatal(err)
				}
				fixtureJSON(t, cli.Binary+".tasks", append(rows, recoveryOwner{ID: "manual", Repo: old.Repo, Created: "2026-12-03T00:00:00Z"}))
			}
			f.drain()
			f.drain()
			if mode == "scoped receipt" || mode == "creator instruction" {
				if len(p.launches) != 1 || p.launches[0].Base != old.BaseCommit || p.launches[0].Profile != old.Provenance.Launcher || len(p.messages) != 3 || p.messages[1].Task != p.successor || p.messages[2].Task != p.successor || p.messages[1].ID != first || p.messages[2].ID != second || !strings.HasPrefix(p.messages[1].Text, bootstrapRelease) || !strings.Contains(p.messages[1].Text, "unpublished work is unknown") {
					t.Fatalf("new request recovery failed: launches=%d messages=%v", len(p.launches), p.messages)
				}
				third := f.receive(followup("23", "U1", "<@UA> Explain the result."))
				f.drain()
				if bound(f, third) != p.successor || len(p.launches) != 1 || len(p.messages) != 4 {
					t.Fatal("ordinary follow-up missed its verified owner")
				}
				return
			}
			rows, err := f.a.Store.Pending()
			if err != nil || len(rows) != 2 || rows[0].ID != first || rows[1].ID != second {
				t.Fatal("pending work lost", err)
			}
			if strings.HasSuffix(mode, "before release") {
				if len(p.launches) != 1 || len(p.messages) != 1 {
					t.Fatal("released revoked scope")
				}
			} else if len(p.launches) != 0 {
				t.Fatal("unproven handoff launched")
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
