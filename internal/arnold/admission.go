package arnold

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
)

var correctionWords = regexp.MustCompile(`^(?:actually[, ]+)?(?:please )?(?:let['’]s )?(?:continue|keep)(?: (?:working|investigating|debugging|the (?:work|investigation)))? (?:here|in this thread)(?: instead)?(?:,? please)?[.!]?$`)

func continueHere(message, bot string) bool {
	s := strings.TrimSpace(message)
	mention := "<@" + bot + ">"
	for _, greeting := range []string{"hey, ", "hey ", "yo, ", "yo "} {
		if strings.HasPrefix(strings.ToLower(s), greeting+strings.ToLower(mention)) {
			s = s[len(greeting):]
			break
		}
	}
	if strings.HasPrefix(s, mention) {
		s = strings.TrimLeft(strings.TrimPrefix(s, mention), ",: ")
	}
	return correctionWords.MatchString(strings.ToLower(strings.Join(strings.Fields(s), " ")))
}
func foreignDelivery(r Receipt) bool {
	return r.Payload != nil && r.Payload.Prepared != nil && r.Payload.Prepared.Target != nil && r.Payload.Prepared.Target.Key != r.Key
}

func (s *Store) pin(key, scope string) (bool, string, error) {
	var evidence, actor, finding string
	err := s.db.QueryRow("SELECT r.evidence,r.actor,COALESCE((SELECT c.finding FROM triage_cases c JOIN alert_investigations i USING(task) WHERE c.scope=p.scope AND i.root=p.key AND c.finding!='' ORDER BY c.rowid DESC LIMIT 1),'') FROM thread_pins p JOIN alert_roots r USING(key,scope) WHERE p.key=? AND p.scope=?", key, scope).Scan(&evidence, &actor, &finding)
	if errors.Is(err, sql.ErrNoRows) {
		return false, "", nil
	}
	if finding != "" {
		evidence += "\nLatest finding from this investigation: " + finding
	}
	return err == nil, actor + ":\n" + evidence, err
}
func (a *Agent) pendingCandidates(scope, key, receipt string) ([]triageCandidate, error) {
	rows, err := a.Store.db.Query(`SELECT a.receipt,a.key,a.actor,a.evidence,json_remove(r.payload,'$.prepared','$.decision') FROM alert_roots a JOIN receipts r ON r.id=a.receipt
 WHERE a.scope=? AND a.key!=? AND r.phase='pending' AND r.rowid<(SELECT rowid FROM receipts WHERE id=?)
 AND json_extract(r.payload,'$.prepared.target') IS NULL
 ORDER BY r.rowid LIMIT ?`, scope, key, receipt, candidateLimit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []triageCandidate
	for rows.Next() {
		var c triageCandidate
		var raw []byte
		var p Payload
		if err := rows.Scan(&c.ID, &c.root, &c.creator, &c.Original, &raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, err
		}
		if !a.alertAdmitted(p) {
			continue
		}
		c.ID = "arrival-" + c.ID
		out = append(out, c)
	}
	return out, rows.Err()
}

var errAwaitingAdmission = errors.New("awaiting selected earlier alert admission")

// PR5 cleared delivered payloads. Recover an old exact-group root only from
// its own creation receipt, verified task, and authenticated Slack message.
func (a *Agent) recoverExactPin(ctx context.Context, r Receipt, p Payload, selected Actor, resolved string) (bool, error) {
	var task, scope string
	err := a.Store.db.QueryRow(`SELECT b.task,i.scope FROM thread_tasks b JOIN alert_investigations i USING(task)
	JOIN receipts r ON r.key=b.key AND r.task=b.task
	WHERE b.key=? AND r.id=? AND b.identity=? AND b.profile=? AND i.repo=?
	AND i.scope NOT LIKE '%:%' AND r.phase IN ('accepted','done')`, r.Key, Hash(r.Key), selected.Identity, selected.Profile, a.Config.ChannelRoute(p.Event.Channel).Repo).Scan(&task, &scope)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	detail, err := a.showRoutingTask(ctx, task)
	if err != nil {
		return false, err
	}
	if VerifyTask(detail, selected.Identity, selected.Profile, a.Config.AgentName()) != nil || !matchesRepository(detail, resolved) {
		return false, nil
	}
	chat, ok := a.Slack.(interface {
		AlertRoot(context.Context, string, string) (Event, error)
	})
	if !ok {
		return false, nil
	}
	_, channel, ts, err := splitKey(r.Key)
	if err != nil {
		return false, err
	}
	event, err := chat.AlertRoot(ctx, channel, ts)
	if err != nil {
		return false, err
	}
	trigger := a.matchTrigger(event)
	alert := a.recurringAlert(event, trigger)
	if event.TS != ts || event.Channel != channel || alert == nil || alert.Scope != scope {
		return false, nil
	}
	err = a.Store.tx(func(tx *sql.Tx) error {
		if _, err := tx.Exec("INSERT OR IGNORE INTO alert_roots(key,scope,receipt,actor,evidence,physical) VALUES(?,?,?,?,?,?)", r.Key, p.RouteScope, Hash(r.Key), "automation:"+trigger.ID, displayEvidence(event), resolved); err != nil {
			return err
		}
		_, err := tx.Exec("INSERT OR IGNORE INTO thread_pins VALUES(?,?,?)", r.Key, p.RouteScope, r.ID)
		return err
	})
	return err == nil, err
}
