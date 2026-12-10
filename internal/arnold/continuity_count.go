package arnold

import (
	"context"
	"database/sql"
	"errors"
	"regexp"
	"slices"
	"strings"
)

// Paddock resolves this service-selected launcher independently of the App
// identity. Verify its effective settings before launch and its native guard
// before sharing the thread. The Slack message never supplies a launcher.
const countLauncher = "investigation"
const countInstructions = "Answer only the current independent count from evidence accessible under this read-only investigation. Use history only to identify the subject. The predecessor's unpublished work is unknown. Do not resume its work or infer a result from missing files. If the subject or evidence is insufficient, say what is missing."

// Paddock advertises analysis for its guarded mode and repository.write for
// its implementation mode. Restrict this transition to that known App pair.
func knownImplementation(t Task) bool {
	return !t.Launcher.ReadOnly && slices.Equal(t.Provenance.Capabilities, []string{"repository.read", "repository.write", "github.read", "github.write", "pull_request.create"})
}

// Limit automatic admission to a count or a simple domain filter on a count
// already admitted in this thread. Compound requests stay with the operator.
const domainLabel = `[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?`
const domainName = domainLabel + `(?:\.` + domainLabel + `)*`
const countSubject = `(?:(?:active|current|matching|total) )?(?:users|accounts|records|entries|files|rows|items)`
const domainFilter = `(?: (?:for|in) (?:the )?(?:` + domainName + ` domain|` + domainLabel + `(?:\.` + domainLabel + `)+))?`

var countRequest = regexp.MustCompile(`^(?:(?:(?:what(?:'s| is)|can you (?:check|get|give me)) (?:the )?)?(?:(?:latest|current|total) )?count(?: of ` + countSubject + `)?|how many ` + countSubject + `(?: are there| do we have)?)` + domainFilter + `\?$`)
var errCountScope = errors.New("count-only investigation requires a verified independent count request")
var countDomain = regexp.MustCompile(`^check (?:the )?` + domainName + ` domain[.?]?$`)

func (a *Agent) independentHumanRequest(row Receipt) bool {
	p := row.Payload
	team, ch, thread, err := splitKey(row.Key)
	return err == nil && team == a.Config.TeamID && humanEvent(p.Event) && p.Event.ThreadTS == thread && p.Event.Channel == ch && p.Event.User == p.Actor && row.ID == Hash(team+":"+ch+":"+p.Event.TS) && p.Alert == nil && !p.TriageAlert && p.FindingTask == "" && !p.Correction && p.HandoffTarget == "" && (p.Decision == nil || p.Decision.From == "")
}

func (a *Agent) countQuestion(row Receipt, followup bool) bool {
	if !a.independentHumanRequest(row) {
		return false
	}
	text := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(row.Payload.Event.Text), "<@"+a.BotUserID+">")))
	return countRequest.MatchString(text) || followup && countDomain.MatchString(text)
}

func (a *Agent) checkCountLauncher(ctx context.Context, old Task, p *Prepared) error {
	// Check both the authenticated actor configuration (at dispatch) and the
	// App's permission for the narrower launcher. Keep the original runtime.
	if err := a.Paddock.Check(ctx, Config{Users: map[string]Actor{old.Provenance.Requester: {Identity: p.Identity, Profile: countLauncher}}}); err != nil {
		return err
	}
	client, ok := a.Paddock.(interface {
		CheckCountLauncher(context.Context, Task) error
	})
	if !ok {
		return errors.New("guarded investigation launcher unavailable")
	}
	return client.CheckCountLauncher(ctx, old)
}

// Verify every delivery to an installed count-only successor, including after
// restart. thread_tasks.profile remains the original Slack admission scope.
func (a *Agent) verifyDeliveryTask(ctx context.Context, row Receipt, next Task, selected Actor, agent string) error {
	var c recoveryCheckpoint
	var first, key string
	err := a.Store.db.QueryRow(`SELECT h.key,h.predecessor,h.receipt,q.base,q.conversation,q.generation FROM count_continuations q JOIN continuity h ON h.successor=q.task WHERE q.task=?`, next.ID).Scan(&key, &c.Predecessor, &first, &c.Base, &c.Conversation, &c.Generation)
	if errors.Is(err, sql.ErrNoRows) {
		return VerifyTask(next, selected.Identity, selected.Profile, agent)
	}
	if err != nil {
		return err
	}
	c.CountOnly = true
	followup := row.ID != first
	if followup {
		var settled bool
		err := a.Store.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM receipts WHERE id=? AND key=? AND task=? AND phase IN ('accepted','done'))
		AND NOT EXISTS(SELECT 1 FROM observations WHERE task LIKE 'uncertain:%' AND status=?)`, first, key, next.ID, next.ID).Scan(&settled)
		if err != nil {
			return err
		}
		if !settled {
			return errCountScope
		}
	}
	if key != row.Key || row.Payload.Prepared.Target.Key != row.Key || !a.countQuestion(row, followup) {
		return errCountScope
	}
	if followup {
		if !a.verifyRecoveryCheckpoint(ctx, row, next, &c, true) {
			return errCountScope
		}
	} else if firstCheckpoint := row.Payload.Prepared.Recovery; firstCheckpoint == nil || !firstCheckpoint.CountOnly || firstCheckpoint.Base != c.Base || firstCheckpoint.Conversation != c.Conversation || firstCheckpoint.Generation != c.Generation || firstCheckpoint.Predecessor != c.Predecessor {
		return errCountScope
	}
	return nil
}
