package arnold

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"strings"
	"unicode"
	"unicode/utf8"
)

const evidenceLimit = 2048
const candidateLimit = 8

func bounded(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) <= n {
		return s
	}
	for !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func displayEvidence(e Event) string {
	var b strings.Builder
	add := func(s string) {
		if b.Len() >= evidenceLimit || strings.TrimSpace(s) == "" {
			return
		}
		if b.Len() > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(bounded(s, evidenceLimit-b.Len()))
	}
	add(e.Text)
	var text func(AlertText)
	text = func(v AlertText) {
		add(string(v.Text))
		for _, el := range v.Elements {
			text(el)
		}
	}
	blocks := func(items []AlertBlock) {
		for _, block := range items {
			if block.Text != nil {
				text(*block.Text)
			}
			for _, f := range block.Fields {
				text(f)
			}
			for _, el := range block.Elements {
				text(el)
			}
		}
	}
	blocks(e.Blocks)
	for _, item := range e.Attachments {
		add(item.Title)
		add(item.Pretext)
		add(item.Text)
		for _, f := range item.Fields {
			add(f.Title + " " + f.Value)
		}
		blocks(item.Blocks)
		add(item.Fallback)
	}
	return b.String()
}

type triageCandidate struct {
	ID            string `json:"id"`
	Original      string `json:"original"`
	Recent        string `json:"recent,omitempty"`
	Finding       string `json:"finding,omitempty"`
	root, creator string
}
type inferenceWorker struct {
	Task, Model string
	Sandbox     modelSandbox
}
type triageInput struct {
	profile    string            // trusted launcher for the optional dedicated router
	runtime    *inferenceWorker  // verified host metadata, excluded from the model input and audit
	Thread     string            `json:"thread"`
	Timestamp  string            `json:"message_ts"`
	Bot        string            `json:"bot_id,omitempty"`
	User       string            `json:"user,omitempty"`
	App        string            `json:"app_id,omitempty"`
	Occurrence string            `json:"occurrence"`
	Source     string            `json:"source"`
	Worker     string            `json:"finding_task,omitempty"`
	Candidates []triageCandidate `json:"candidates"`
}
type triageAnswer struct {
	Candidate     string `json:"candidate"`
	Shared        string `json:"shared"`
	Disposition   string `json:"disposition"`
	OtherEvidence string `json:"other_evidence"`
	Reason        string `json:"reason"`
	Question      string `json:"question"`
}
type alertTriager interface {
	Classify(context.Context, triageInput) (triageAnswer, error)
}
type triageDecision struct {
	Input     triageInput
	Answer    triageAnswer
	Outcome   string
	Inventory *handoffInventory `json:",omitempty"`
	LinkRoot  string            `json:",omitempty"`
	From      string            // temporary investigation if this delivery is a handoff
}

// This key contains only trusted routing configuration and authenticated Slack
// coordinates. Source/monitor is evidence; different publishers can share a cause.
func (a *Agent) executionActor(actor string) (Actor, bool) {
	if strings.HasPrefix(actor, "automation:") {
		if a.Config.Automation == nil {
			return Actor{}, false
		}
		return *a.Config.Automation, true
	}
	selected, ok := a.Config.Users[actor]
	return selected, ok
}
func (a *Agent) executionScope(team, channel, actor string) string {
	selected, ok := a.executionActor(actor)
	repo := a.Config.ChannelRoute(channel).Repo
	if team != a.Config.TeamID || !ok || repo == "" {
		return ""
	}
	return jsonHash([]string{team, channel, repo, selected.Identity, selected.Profile, a.Config.AgentName()})
}
func (a *Agent) alertAdmitted(p Payload) bool {
	e := p.Event
	if humanEvent(e) {
		if _, ok := a.Config.Users[e.User]; !ok {
			return false
		}
		if a.Config.RequireMention && !strings.Contains(e.Text, "<@"+a.BotUserID+">") {
			return false
		}
	}
	trigger := a.matchTrigger(e)
	if p.FindingTask != "" && humanEvent(e) && p.Actor == e.User {
		return true
	}
	if trigger != nil && (p.Actor == "automation:"+trigger.ID || (p.Actor == e.User && humanEvent(e))) {
		return true
	}
	return !humanEvent(e) && p.Actor == "automation:channel:"+e.Channel && a.Config.ChannelRoute(e.Channel).AutoSubscribeBots
}
func (s *Store) triageCandidates(scope, source, before string) ([]triageCandidate, error) {
	rows, err := s.db.Query(`SELECT c.task,i.root,b.actor,c.original,c.recent,c.finding FROM triage_cases c
	JOIN alert_investigations i ON i.task=c.task AND i.open=1
	JOIN thread_tasks b ON b.key=i.root AND b.task=c.task
	WHERE c.scope=? AND c.handed_to='' AND c.updated>=unixepoch()-604800
	AND (?='' OR COALESCE((SELECT MIN(r.rowid) FROM receipts r WHERE r.task=c.task),0)<(SELECT rowid FROM receipts WHERE id=?))
	AND (?='' OR (SELECT MIN(r.rowid) FROM receipts r WHERE r.task=c.task AND r.key=i.root)<(SELECT MIN(r.rowid) FROM receipts r JOIN alert_investigations owner ON owner.task=r.task AND owner.root=r.key WHERE r.task=?))
	ORDER BY c.updated DESC,c.rowid LIMIT ?`, scope, before, before, source, source, candidateLimit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []triageCandidate{}
	for rows.Next() {
		var c triageCandidate
		if err := rows.Scan(&c.ID, &c.root, &c.creator, &c.Original, &c.Recent, &c.Finding); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}
func (s *Store) sourceCase(task, scope, key string) (triageCandidate, bool, error) {
	var c triageCandidate
	err := s.db.QueryRow(`SELECT c.task,i.root,c.original,c.recent,c.finding FROM triage_cases c
	JOIN alert_investigations i ON i.task=c.task WHERE c.task=? AND c.scope=? AND i.root=? AND i.open=1 AND c.handed_to=''
	AND i.scope LIKE 'ai:%' AND NOT EXISTS(SELECT 1 FROM thread_tasks b WHERE b.task=c.task AND b.key!=i.root)
	AND NOT EXISTS(SELECT 1 FROM receipts r WHERE r.phase='pending' AND json_extract(r.payload,'$.prepared.target.task')=c.task AND r.key!=i.root)`, task, scope, key).Scan(&c.ID, &c.root, &c.Original, &c.Recent, &c.Finding)
	if errors.Is(err, sql.ErrNoRows) {
		return c, false, nil
	}
	return c, err == nil, err
}

func validQuote(quote, text string) bool {
	return len(quote) >= 4 && len(quote) <= 160 && strings.TrimSpace(quote) == quote && strings.IndexFunc(quote, unicode.IsControl) < 0 && strings.Contains(text, quote)
}
func (c triageCandidate) containsQuote(quote string) bool {
	return validQuote(quote, c.Original) || validQuote(quote, c.Recent) || validQuote(quote, c.Finding)
}
func validExplanation(s string, limit int) bool {
	return len(strings.Fields(s)) >= 3 && len(s) <= limit && strings.IndexFunc(s, unicode.IsControl) < 0
}
func (a *Agent) decideRoute(ctx context.Context, p *Payload, receipt, key string, existing *Binding, task Task, resolved string, repoAvailable, pinned bool) (*Binding, Task, error) {
	source := ""
	evidence := displayEvidence(p.Event)
	if p.Finding != "" {
		evidence = p.Finding
	}
	canMove := existing == nil
	if existing != nil {
		// A normal same-thread instruction should reach its stopped or recovered
		// owner. New alert occurrences and explicit triage corrections keep their
		// existing classification and admission rules.
		if existing.Key == key && !p.TriageAlert && p.FindingTask == "" && !p.Correction {
			var recovered bool
			if err := a.Store.db.QueryRow("SELECT EXISTS(SELECT 1 FROM continuity WHERE successor=? AND key=?)", existing.Task, key).Scan(&recovered); err != nil {
				return nil, Task{}, err
			}
			if recovered || task.Status == "stopped" {
				return existing, task, nil
			}
		}
		c, ok, err := a.Store.sourceCase(existing.Task, p.RouteScope, key)
		if err != nil {
			return nil, Task{}, err
		}
		if ok && VerifyTask(task, existing.Identity, existing.Profile, a.Config.AgentName()) != nil {
			return nil, Task{}, fmt.Errorf("source investigation provenance changed")
		}
		if ok {
			source = c.ID
			canMove = true
			evidence = bounded(evidence+"\nOriginal occurrence: "+c.Original+"\nInvestigation finding: "+c.Finding+"\nRecent occurrence: "+c.Recent, 4*evidenceLimit)
		}
		if !p.TriageAlert && (!ok || p.FindingTask != "" && p.FindingTask != source) {
			return existing, task, nil
		}
	}
	if resolved != "" && repoAvailable && p.TriageAlert {
		if err := a.indexPreviousRoots(ctx, *p, resolved); err != nil {
			return nil, Task{}, err
		}
	}
	// Capture earlier unbound arrivals first. If one binds between queries,
	// its verified task below replaces its provisional ID.
	var pending []triageCandidate
	if existing == nil && p.TriageAlert && repoAvailable {
		var err error
		pending, err = a.pendingCandidates(p.RouteScope, key, receipt)
		if err != nil {
			return nil, Task{}, err
		}
	}
	before := ""
	if existing == nil {
		before = receipt
	}
	candidates, err := a.Store.triageCandidates(p.RouteScope, source, before)
	if err != nil {
		return nil, Task{}, err
	}
	var runtime *inferenceWorker
	if existing != nil && repoAvailable && matchesRepository(task, resolved) && VerifyTask(task, existing.Identity, existing.Profile, a.Config.AgentName()) == nil && task.Status == "running" && task.Session.Agent == "claude" && task.OpenShell != nil && task.OpenShell.Ready {
		runtime = &inferenceWorker{task.ID, task.Launcher.Model, *task.OpenShell}
	}
	compatible := candidates[:0]
	for _, c := range candidates {
		if !repoAvailable || a.executionScope(a.Config.TeamID, p.Event.Channel, c.creator) != p.RouteScope {
			continue
		}
		b, err := a.Store.ThreadBinding(c.root, c.ID)
		if err != nil {
			return nil, Task{}, err
		}
		detail, err := a.showRoutingTask(ctx, c.ID)
		if err == nil && b != nil && matchesRepository(detail, resolved) && investigationLifecycle(detail) == investigationOpen && VerifyTask(detail, b.Identity, b.Profile, a.Config.AgentName()) == nil {
			compatible = append(compatible, c)
			if runtime == nil && detail.Status == "running" && detail.Session.Agent == "claude" && detail.OpenShell != nil && detail.OpenShell.Ready {
				runtime = &inferenceWorker{detail.ID, detail.Launcher.Model, *detail.OpenShell}
			}
		}
	}
	for _, c := range pending {
		duplicate := false
		for _, active := range compatible {
			if active.root == c.root {
				duplicate = true
				break
			}
		}
		if !duplicate && a.executionScope(a.Config.TeamID, p.Event.Channel, c.creator) == p.RouteScope {
			compatible = append(compatible, c)
		}
	}
	candidates = compatible
	if !p.TriageAlert && len(candidates) == 0 {
		return existing, task, nil
	}
	d := &triageDecision{Input: triageInput{runtime: runtime, Thread: key, Timestamp: p.Event.TS, Bot: p.Event.BotID, User: p.Event.User, App: p.Event.AppID, Occurrence: evidence, Source: p.Actor, Worker: p.FindingTask, Candidates: candidates}, Outcome: "separate"}
	if actor, ok := a.executionActor(p.Actor); ok && a.Config.AgentName() == "claude" {
		d.Input.profile = actor.Profile
	}
	p.Decision = d
	answer, err := a.Triage.Classify(ctx, d.Input)
	if ctx.Err() != nil {
		return nil, Task{}, ctx.Err()
	}
	// An explicitly authenticated PR #5 lifecycle remains authoritative.
	// Classify every occurrence, including those on this older contract.
	if pinned {
		d.Answer = answer
		d.Outcome = "pinned here"
		return existing, task, nil
	}
	if p.Alert != nil && existing == nil {
		d.Answer = answer
		d.Outcome = "trusted alert group"
		b, t, err := a.recurringTarget(ctx, p.Alert.Scope)
		if err != nil {
			return nil, Task{}, err
		}
		stale, err := a.Store.staleAlert(p.Alert)
		if stale {
			d.Outcome = "stale alert"
			p.Alert = nil
			return nil, Task{}, err
		}
		return b, t, err
	}
	if err != nil {
		d.Outcome = "model unavailable"
		return existing, task, nil
	}
	d.Answer = answer
	if p.Alert != nil || !canMove {
		d.Outcome = "existing thread"
		return existing, task, nil
	}
	if answer.Candidate == "" || (answer.Disposition != "related" && answer.Disposition != "tentative") {
		return existing, task, nil
	}
	for _, c := range candidates {
		if answer.Candidate != c.ID {
			continue
		}
		other := answer.OtherEvidence
		if !validQuote(answer.Shared, evidence) || !c.containsQuote(other) || !validExplanation(answer.Reason, 300) {
			break
		}
		if answer.Disposition == "tentative" && (!validExplanation(answer.Question, 250) || !strings.HasSuffix(answer.Question, "?")) {
			break
		}
		if strings.HasPrefix(c.ID, "arrival-") && answer.Disposition == "related" {
			d.Outcome = "awaiting earlier alert"
			err := a.Store.tx(func(tx *sql.Tx) error {
				if err := writeDecision(tx, receipt, *p); err != nil {
					return err
				}
				_, err := tx.Exec("INSERT OR REPLACE INTO triage_waits VALUES(?,?)", receipt, strings.TrimPrefix(c.ID, "arrival-"))
				return err
			})
			if err != nil {
				return nil, Task{}, err
			}
			return nil, Task{}, errAwaitingAdmission
		}
		if answer.Disposition == "tentative" && strings.HasPrefix(c.ID, "arrival-") {
			d.Outcome = "tentative"
			d.LinkRoot = c.root
			return existing, task, nil
		}
		for _, otherCandidate := range candidates {
			if answer.Disposition == "related" && !strings.HasPrefix(otherCandidate.ID, "arrival-") && otherCandidate.ID != c.ID && otherCandidate.containsQuote(other) {
				d.Outcome = "ambiguous evidence"
				return existing, task, nil
			}
		}
		detail, err := a.showRoutingTask(ctx, c.ID)
		if err != nil || !matchesRepository(detail, resolved) || investigationLifecycle(detail) != investigationOpen {
			d.Outcome = "candidate unavailable"
			return existing, task, nil
		}
		b, err := a.Store.ThreadBinding(c.root, c.ID)
		if err != nil {
			return nil, Task{}, err
		}
		if b == nil || a.executionScope(a.Config.TeamID, p.Event.Channel, b.Actor) != p.RouteScope || VerifyTask(detail, b.Identity, b.Profile, a.Config.AgentName()) != nil {
			break
		}
		if answer.Disposition == "tentative" {
			d.Outcome = "tentative"
			d.LinkRoot = c.root
			return existing, task, nil
		}
		d.Outcome = "related"
		d.From = source
		if source != "" {
			if inspector, ok := a.Paddock.(artifactInspector); ok {
				inventory := inspector.HandoffInventory(ctx, source)
				d.Inventory = &inventory
			}
		}
		return b, detail, nil
	}
	d.Outcome = "unsupported decision"
	return existing, task, nil
}

func (s *Store) ThreadBinding(key, task string) (*Binding, error) {
	return s.binding("SELECT key,task,actor,identity,profile FROM thread_tasks WHERE key=? AND task=?", key, task)
}

func writeDecision(tx *sql.Tx, id string, p Payload) error {
	if p.Decision == nil {
		return nil
	}
	raw, err := json.Marshal(p.Decision)
	if err != nil {
		return err
	}
	_, err = tx.Exec("INSERT OR REPLACE INTO triage_audit(receipt,scope,actor,decision) VALUES(?,?,?,?)", id, p.RouteScope, p.Actor, raw)
	return err
}
func (s *Store) reviewed(id string, p Payload) error {
	return s.tx(func(tx *sql.Tx) error {
		if err := writeDecision(tx, id, p); err != nil {
			return err
		}
		_, err := tx.Exec("UPDATE receipts SET phase='done',payload=NULL WHERE id=?", id)
		return err
	})
}

func indexTriageCase(tx *sql.Tx, r Receipt, task string) error {
	p := r.Payload
	// Keep a bounded copy of the original authorized event for a later
	// finding. Never retain downloaded images or attachment URLs.
	source := Payload{Actor: p.Actor, RouteScope: p.RouteScope, Event: p.Event}
	source.Event.Files = nil
	source.Event.Blocks = nil
	source.Event.Attachments = nil
	source.Event.Text = bounded(source.Event.Text, evidenceLimit)
	raw, err := json.Marshal(source)
	if err != nil {
		return err
	}
	scope, latest, open := "ai:"+r.ID, int64(0), true
	if !p.TriageAlert {
		scope = "thread:" + r.ID
	}
	if d := p.Decision; d != nil {
		open = d.Outcome != "stale alert"
	}
	if p.Alert != nil && p.Decision != nil && p.Decision.Outcome == "trusted alert group" {
		scope, latest, open = p.Alert.Scope, p.Alert.Timestamp, !p.Alert.Resolved
	}
	if _, err := tx.Exec("INSERT INTO alert_investigations VALUES(?,?,?,?,?,?)", task, scope, r.Key, p.Prepared.Repo, latest, open); err != nil {
		return err
	}
	original := displayEvidence(p.Event)
	if p.Correction {
		if err := tx.QueryRow("SELECT evidence FROM alert_roots WHERE key=? AND scope=?", r.Key, p.RouteScope).Scan(&original); err != nil {
			return err
		}
	}
	_, err = tx.Exec("INSERT INTO triage_cases(task,scope,original,source) VALUES(?,?,?,?)", task, p.RouteScope, original, raw)
	return err
}
func bindTriage(tx *sql.Tx, r Receipt, task string) (string, error) {
	p := r.Payload
	d := p.Decision
	if p.Prepared.Target == nil {
		if err := indexTriageCase(tx, r, task); err != nil {
			return "", err
		}
		if p.Correction {
			return "I’ll continue the investigation in this thread.", nil
		}
		if d.Outcome != "tentative" {
			return "", nil
		}
	}
	if d.Outcome == "tentative" {
		_, err := tx.Exec("INSERT OR REPLACE INTO triage_links VALUES(?,?,1)", r.ID, d.LinkRoot)
		return "I’m investigating here in parallel. " + html.EscapeString(d.Answer.Reason) + " " + html.EscapeString(d.Answer.Question), err
	}
	if p.Correction {
		return "I’ll continue the investigation in this thread.", nil
	}

	_, err := tx.Exec("UPDATE triage_cases SET recent=?,updated=unixepoch() WHERE task=?", bounded(d.Input.Occurrence, evidenceLimit), task)
	if err == nil && p.Alert != nil && d.Outcome == "trusted alert group" {
		_, err = tx.Exec("UPDATE alert_investigations SET open=open AND ?,latest=MAX(latest,?) WHERE task=? AND scope=?", !p.Alert.Resolved, p.Alert.Timestamp, task, p.Alert.Scope)
		return "This occurrence belongs to the same authenticated alert group.", err
	}
	if err != nil || d.Outcome != "related" {
		return "", err
	}
	if d.From != "" {
		if _, err = tx.Exec("UPDATE triage_cases SET handed_to=?,cleanup='awaiting worker',next_check=0 WHERE task=? AND handed_to=''", task, d.From); err != nil {
			return "", err
		}
		if _, err = tx.Exec("UPDATE alert_investigations SET open=0 WHERE task=?", d.From); err != nil {
			return "", err
		}
		if _, err = tx.Exec("DELETE FROM access_watches WHERE task=?", d.From); err != nil {
			return "", err
		}
	}
	if validExplanation(d.Answer.Reason, 300) {
		return html.EscapeString(d.Answer.Reason), nil
	}
	return fmt.Sprintf("Both alerts reference %s.", html.EscapeString(d.Answer.Shared)), nil
}

// Queue a stronger-evidence review in the same transaction as the bounded
// public finding. Re-reading a page cannot enqueue a second delivery.
func (s *Store) queueFinding(task, event, finding string) error {
	return s.tx(func(tx *sql.Tx) error {
		var raw []byte
		var root, canonical string
		err := tx.QueryRow(`SELECT c.source,i.root,c.handed_to FROM triage_cases c JOIN alert_investigations i USING(task)
		WHERE c.task=? AND (i.open=1 OR c.handed_to!='')`, task).Scan(&raw, &root, &canonical)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		var p Payload
		if err = json.Unmarshal(raw, &p); err != nil {
			return err
		}
		p.FindingTask, p.Finding, p.HandoffTarget = task, bounded(finding, evidenceLimit), canonical
		raw, err = json.Marshal(p)
		if err != nil {
			return err
		}
		if _, err = tx.Exec("UPDATE triage_cases SET finding=?,updated=unixepoch() WHERE task=?", p.Finding, task); err != nil {
			return err
		}
		id := jsonHash([]string{"triage-finding", task, event})
		if canonical != "" {
			_, err = tx.Exec("INSERT OR IGNORE INTO receipts(id,key,payload) VALUES(?,?,?)", id, root, string(raw))
			return err
		}
		// A finding on the older task can also explain a newer independent
		// worker. Reconsider the newer worker's own evidence against the
		// updated candidate. Never attribute the older finding to that worker.
		_, err = tx.Exec(`INSERT OR IGNORE INTO receipts(id,key,payload)
			SELECT ? || '-' || c.task,i.root,json_set(c.source,'$.findingTask',c.task)
			FROM triage_cases c JOIN alert_investigations i USING(task)
			WHERE c.scope=? AND (SELECT MIN(r.rowid) FROM receipts r WHERE r.task=c.task AND r.key=i.root)>(SELECT MIN(r.rowid) FROM receipts r JOIN alert_investigations owner ON owner.task=r.task AND owner.root=r.key WHERE r.task=?)
			AND c.handed_to='' AND i.open=1 AND i.scope LIKE 'ai:%' AND c.updated>=unixepoch()-604800
			AND NOT EXISTS(SELECT 1 FROM thread_tasks b WHERE b.task=c.task AND b.key!=i.root)
			ORDER BY c.updated DESC,c.rowid LIMIT ?`, id, p.RouteScope, task, candidateLimit)
		if err != nil {
			return err
		}
		_, err = tx.Exec(`INSERT OR IGNORE INTO receipts(id,key,payload)
		SELECT ?,?,? WHERE EXISTS(SELECT 1 FROM triage_cases c JOIN alert_investigations i USING(task)
		WHERE c.scope=? AND (SELECT MIN(r.rowid) FROM receipts r WHERE r.task=c.task AND r.key=i.root)<(SELECT MIN(r.rowid) FROM receipts r JOIN alert_investigations owner ON owner.task=r.task AND owner.root=r.key WHERE r.task=?) AND c.handed_to='' AND i.open=1 AND c.updated>=unixepoch()-604800)`, id, root, string(raw), p.RouteScope, task)
		return err
	})
}
