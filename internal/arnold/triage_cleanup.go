package arnold

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

type expiryReport struct {
	Task     string `json:"task_id"`
	Eligible bool   `json:"eligible"`
	Removed  bool   `json:"removed"`
	Reason   string `json:"reason"`
}
type workerLifecycle interface {
	PreviewExpiry(context.Context, string) (expiryReport, error)
}

func (p Paddock) PreviewExpiry(ctx context.Context, task string) (expiryReport, error) {
	args := []string{"lifecycle", "expire", task}
	var r expiryReport
	err := p.call(ctx, args, &r, 64<<10)
	if err == nil && r.Task != task {
		err = fmt.Errorf("expiry report belongs to a different task")
	}
	return r, err
}

type retiredWorker struct{ task, canonical, root, identity, profile, scope, signal string }

func (s *Store) nextRetiredWorker() (retiredWorker, error) {
	var w retiredWorker
	err := s.db.QueryRow(`SELECT c.task,c.handed_to,i.root,b.identity,b.profile,c.scope,c.stop_receipt
	FROM triage_cases c JOIN alert_investigations i USING(task)
	JOIN thread_tasks b ON b.task=c.task AND b.key=i.root
	WHERE c.handed_to!='' AND c.cleanup!='archived' AND c.next_check<=unixepoch()
	ORDER BY c.next_check,c.rowid LIMIT 1`).Scan(&w.task, &w.canonical, &w.root, &w.identity, &w.profile, &w.scope, &w.signal)
	return w, err
}

// Only confirmed canonical delivery creates a retirement. Paddock retains
// authority over idle shutdown, review/PR verification, archive and expiry.
func (a *Agent) reconcileHandoff(ctx context.Context) error {
	client, ok := a.Paddock.(workerLifecycle)
	if !ok {
		return nil
	}
	w, err := a.Store.nextRetiredWorker()
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	team, channel, _, err := splitKey(w.root)
	if err != nil {
		return err
	}
	state := func(status string, seconds int) error {
		_, err := a.Store.db.Exec("UPDATE triage_cases SET cleanup=?,next_check=unixepoch()+? WHERE task=?", bounded(status, 512), seconds, w.task)
		return err
	}
	b, err := a.Store.ThreadBinding(w.root, w.task)
	if err != nil {
		return err
	}
	if b == nil || a.executionScope(team, channel, b.Actor) != w.scope {
		return state("retained: execution scope changed", 3600)
	}
	t, err := a.Paddock.Show(ctx, w.task)
	if err != nil || t.ID != w.task || VerifyTask(t, w.identity, w.profile, a.Config.AgentName()) != nil {
		return state("retained: cannot verify worker", 3600)
	}
	if resolver, ok := a.Paddock.(repoResolver); ok {
		path, err := resolver.RepositoryPath(ctx, a.Config.ChannelRoute(channel).Repo)
		if err != nil || path == "" || !matchesRepository(t, path) {
			return state("retained: repository unavailable or changed", 3600)
		}
	}
	if t.WorkspaceRemovedAt != "" && t.Archive.Phase == "archived" {
		return state("archived", 0)
	}
	if t.Session.ConversationID != "" {
		if err := relayOutput(ctx, w.task, channel, "", a.Paddock, nil, a.Store, Recipient{}, true); err != nil {
			return state("retained: final worker output unconfirmed", 300)
		}
	}
	var pending bool
	if err = a.Store.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM access_actions WHERE task=? AND phase!='done'
	UNION ALL SELECT 1 FROM receipts WHERE phase='pending' AND (key=? OR json_extract(payload,'$.prepared.target.task')=?)
	UNION ALL SELECT 1 FROM observations o WHERE o.task LIKE 'uncertain:%' AND (o.status=? OR EXISTS(SELECT 1 FROM receipts r WHERE 'uncertain:'||r.id=o.task AND r.key=?)))`, w.task, w.root, w.task, w.task, w.root).Scan(&pending); err != nil {
		return err
	}
	if t.Blocked || pending {
		return state("retained: pending activity or access", 300)
	}
	if t.Status == "running" {
		if t.Idle != nil && (t.Idle.Phase == "idle" || t.Idle.Phase == "draining" || t.Idle.Phase == "releasing") {
			return state("awaiting idle shutdown", 300)
		}
		if w.signal == "" || w.signal == "pending" {
			body := fmt.Sprintf("Arnold confirmed handoff to Paddock task %s. Stop new debugging on this duplicate and finish the current turn. Preserve all files, commits and pull requests in place. Report any unique artifacts, outstanding work, or PR ownership. Do not delete work or close PRs.", w.canonical)
			r, err := a.Paddock.Message(ctx, w.task, body, jsonHash([]string{"handoff-stop", w.task, w.canonical}))
			if err != nil {
				return state("retained: stop-work receipt unavailable", 300)
			}
			switch r.Status {
			case "delivered", "pending", "claimed", "uncertain":
				if _, err = a.Store.db.Exec("UPDATE triage_cases SET stop_receipt=? WHERE task=?", r.Status, w.task); err != nil {
					return err
				}
			default:
				return state("retained: unrecognized stop-work receipt", 300)
			}
		}
		if t.IdleTTL == "" {
			return state("retained: no idle TTL; operator release required", 3600)
		}
		return state("retained: awaiting verified idle shutdown", 300)
	}
	if t.Status != "stopped" || w.signal == "pending" || w.signal == "uncertain" || w.signal == "claimed" {
		return state("retained: stopped worker and settled input required", 3600)
	}
	// The scheduler holds Paddock's operation/process leases and checks
	// additional refs, worktrees, PRs and pending activity before removal.
	// Targeted expiry on implementation profiles omits some of those checks.
	r, err := client.PreviewExpiry(ctx, w.task)
	if err != nil || r.Task != w.task {
		return state("retained: expiry preview unavailable", 3600)
	}
	if !r.Eligible {
		return state("retained: "+r.Reason, 3600)
	}
	return state("awaiting scheduled archive and verified workspace removal", 3600)
}

// Inventory records references and counts only. The original worker remains
// the system of record for diffs, untracked files and PR ownership.
type handoffInventory struct {
	Complete           bool
	Commits, Untracked int
	HasPatch           bool
	PullRequests       []string
}
type artifactInspector interface {
	HandoffInventory(context.Context, string) handoffInventory
}

func (p Paddock) HandoffInventory(ctx context.Context, id string) handoffInventory {
	var v struct {
		Task           string   `json:"task_id"`
		Commits        []string `json:"commit_ids"`
		Untracked      []string `json:"untracked_files"`
		Patch          string   `json:"patch"`
		PRs            []string `json:"pull_requests"`
		Available      bool     `json:"workspace_available"`
		WorkspaceError string   `json:"workspace_error"`
		PatchError     string   `json:"patch_error"`
		PRsError       string   `json:"pull_requests_error"`
	}
	if err := p.call(ctx, []string{"artifacts", id, "--json"}, &v, 8<<20); err != nil || v.Task != id {
		return handoffInventory{}
	}
	inv := handoffInventory{Complete: v.Available && v.WorkspaceError == "" && v.PatchError == "" && v.PRsError == "", Commits: len(v.Commits), Untracked: len(v.Untracked), HasPatch: v.Patch != ""}
	for _, pr := range v.PRs[:min(len(v.PRs), 8)] {
		inv.PullRequests = append(inv.PullRequests, bounded(pr, 256))
	}
	return inv
}
