package arnold

import (
	"context"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"strings"
)

type repoResolver interface {
	RepositoryPath(context.Context, string) (string, error)
}

// Paddock records the canonical repository path on each task. Resolve the
// current alias independently so reassigning an alias cannot disclose history.
func (p Paddock) RepositoryPath(ctx context.Context, repo string) (string, error) {
	if !filepath.IsAbs(repo) {
		var aliases map[string]string
		if err := p.call(ctx, []string{"repo", "list", "--json"}, &aliases, 1<<20); err != nil {
			return "", err
		}
		if resolved := aliases[repo]; resolved != "" {
			repo = resolved
		}
	}
	full, err := filepath.Abs(repo)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(full)
}

func matchesRepository(task Task, resolved string) bool {
	return resolved == "" || (filepath.IsAbs(task.Repo) && filepath.Clean(task.Repo) == resolved)
}

// Index only recent roots with local bindings. The originating Slack receipt
// and immutable Paddock dispatch provenance must agree before any historical
// text enters the model. Imported tasks can receive work but are never retired.
func (a *Agent) indexPreviousRoots(ctx context.Context, p Payload, resolved string) error {
	if resolved == "" {
		return nil
	}
	selected, ok := a.executionActor(p.Actor)
	if !ok {
		return nil
	}
	prefix := a.Config.TeamID + ":" + p.Event.Channel + ":"
	rows, err := a.Store.db.Query(`SELECT b.key,b.task,b.actor,b.identity,b.profile FROM thread_tasks b
		LEFT JOIN alert_investigations i ON i.task=b.task
		WHERE b.identity=? AND b.profile=? AND substr(b.key,1,length(?))=? AND CAST(substr(b.key,length(?)+1) AS REAL) BETWEEN unixepoch()-604800 AND unixepoch()+60
		AND (i.task IS NULL OR (i.root=b.key AND i.open=1 AND i.repo=?))
		AND NOT EXISTS(SELECT 1 FROM continuity WHERE predecessor=b.task AND successor IS NOT NULL)
 AND NOT EXISTS(SELECT 1 FROM triage_cases c WHERE c.task=b.task)
		ORDER BY b.rowid DESC LIMIT ?`, selected.Identity, selected.Profile, prefix, prefix, prefix, a.Config.ChannelRoute(p.Event.Channel).Repo, candidateLimit)
	if err != nil {
		return err
	}
	var roots []Binding
	for rows.Next() {
		var b Binding
		if err = rows.Scan(&b.Key, &b.Task, &b.Actor, &b.Identity, &b.Profile); err != nil {
			rows.Close()
			return err
		}
		roots = append(roots, b)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, b := range roots {
		if a.executionScope(a.Config.TeamID, p.Event.Channel, b.Actor) != p.RouteScope {
			continue
		}
		t, err := a.showRoutingTask(ctx, b.Task)
		if err != nil || !matchesRepository(t, resolved) || investigationLifecycle(t) != investigationOpen || VerifyTask(t, b.Identity, b.Profile, a.Config.AgentName()) != nil {
			continue
		}
		v := t.Provenance
		msg := v.Context["message_ts"]
		if v.RequesterSource != "arnold-slack" || v.Requester != b.Actor || !slackTimestamp.MatchString(msg) ||
			v.Context["team"] != a.Config.TeamID || v.Context["channel"] != p.Event.Channel || prefix+v.Context["thread_ts"] != b.Key || v.ExternalID != Hash(prefix+msg) {
			continue
		}
		marker := "\n\nCurrent message from " + b.Actor + ":\n"
		if strings.Count(t.Prompt, marker) != 1 {
			continue
		}
		_, body, _ := strings.Cut(t.Prompt, marker)
		// The old prompt appended attachment notices and sandbox file paths.
		body, _, _ = strings.Cut(body, "\n\n")
		body = bounded(body, evidenceLimit)
		if body == "" {
			continue
		}
		source := Payload{Actor: b.Actor, RouteScope: p.RouteScope, Event: Event{Type: "message", Channel: p.Event.Channel, TS: msg, ThreadTS: v.Context["thread_ts"], Text: body}}
		raw, err := json.Marshal(source)
		if err != nil {
			return err
		}
		if err = a.Store.tx(func(tx *sql.Tx) error {
			var valid bool
			if err := tx.QueryRow("SELECT EXISTS(SELECT 1 FROM receipts WHERE id=? AND key=? AND task=? AND phase IN ('accepted','done'))", v.ExternalID, b.Key, t.ID).Scan(&valid); err != nil || !valid {
				return err
			}
			if _, err := tx.Exec("INSERT OR IGNORE INTO alert_investigations VALUES(?,?,?,?,0,1)", t.ID, "legacy:"+v.ExternalID, b.Key, a.Config.ChannelRoute(p.Event.Channel).Repo); err != nil {
				return err
			}
			_, err := tx.Exec("INSERT OR IGNORE INTO triage_cases(task,scope,original,source,updated) VALUES(?,?,?,?,CAST(? AS INTEGER))", t.ID, p.RouteScope, body, raw, msg)
			return err
		}); err != nil {
			return err
		}
	}
	return nil
}
