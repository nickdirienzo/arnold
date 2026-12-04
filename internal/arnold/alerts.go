package arnold

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"time"
)

// Slack's bot ID authenticates the configured source. Only that sender's
// reserved, sender-generated first line can supply recurrence identifiers.
type alertOccurrence struct {
	Scope     string `json:"scope"`
	Monitor   string `json:"monitor"`
	Group     string `json:"group"`
	Timestamp int64  `json:"timestamp"` // Slack timestamp in microseconds
	Resolved  bool   `json:"resolved,omitempty"`
}

const alertHeader = "arnold-alert-v1 "

var slackTimestamp = regexp.MustCompile(`^[0-9]{1,10}([.][0-9]{1,6})?$`)
var alertLine = regexp.MustCompile(`^arnold-alert-v1 (firing|resolved) ([A-Za-z0-9][A-Za-z0-9_.:-]{0,127}) ([A-Za-z0-9][A-Za-z0-9_.:-]{0,127})$`)

func (a *Agent) alertScope(e Event, t Trigger, monitor, group string) string {
	c := a.Config
	return jsonHash([]string{c.TeamID, e.Channel, c.ChannelRoute(e.Channel).Repo, c.Automation.Identity, c.Automation.Profile, c.AgentName(), t.ID, t.BotID, monitor, group})
}

func (a *Agent) recurringAlert(e Event, trigger *Trigger) *alertOccurrence {
	if trigger == nil || !trigger.RecurringAlerts || trigger.BotID == "" || trigger.BotID != e.BotID || a.Config.Automation == nil || (e.ThreadTS != "" && e.ThreadTS != e.TS) {
		return nil
	}
	line, body, _ := strings.Cut(e.Text, "\n")
	fields := alertLine.FindStringSubmatch(line)
	if fields == nil || strings.HasPrefix(body, alertHeader) || strings.Contains(body, "\n"+alertHeader) {
		return nil
	}
	if !slackTimestamp.MatchString(e.TS) {
		return nil
	}
	stamp, err := time.ParseDuration(e.TS + "s")
	if err != nil {
		return nil
	}
	state, monitor, group := fields[1], fields[2], fields[3]
	return &alertOccurrence{Timestamp: stamp.Microseconds(), Scope: a.alertScope(e, *trigger, monitor, group), Monitor: monitor, Group: group, Resolved: state == "resolved"}
}

func (s *Store) openInvestigation(scope string) (*Binding, error) {
	return s.binding(`SELECT b.key,b.task,b.actor,b.identity,b.profile FROM alert_investigations i
 JOIN thread_tasks b ON b.task=i.task AND b.key=i.root WHERE i.scope=? AND i.open=1`, scope)
}

func (a *Agent) alertAuthorized(p Payload, team string) bool {
	trigger := a.matchTrigger(p.Event)
	if team != a.Config.TeamID || trigger == nil || p.Actor != "automation:"+trigger.ID {
		return false
	}
	current := a.recurringAlert(p.Event, trigger)
	return current != nil && *current == *p.Alert
}

type investigationState int

const (
	investigationPending investigationState = iota
	investigationOpen
	investigationClosed
)

func investigationLifecycle(t Task) investigationState {
	// Workspace expiry/revival ends the original investigation even if the
	// stopped task still carries its previous idle checkpoint.
	if t.WorkspaceRemovedAt != "" || t.Archive.Phase != "" {
		return investigationClosed
	}
	if idle := t.Idle; idle != nil {
		switch idle.Phase {
		case "releasing", "draining":
			// The supervisor can record process exit before the idle poller
			// finishes reconciling that exit and closing the pane.
			return investigationPending
		case "expired":
			if t.Status == "stopped" && t.Session.ConversationID != "" &&
				idle.Generation > 0 && idle.Generation == t.Session.Generation &&
				idle.DrainConfirmed && idle.PaneClosed {
				return investigationOpen
			}
			return investigationPending
		}
	}
	switch t.Status {
	case "preparing", "running":
		return investigationOpen
	case "stopped", "failed", "completed":
		return investigationClosed
	default:
		return investigationPending
	}
}

func (s *Store) observeInvestigation(task Task) error {
	if investigationLifecycle(task) == investigationClosed {
		_, err := s.db.Exec("UPDATE alert_investigations SET open=0 WHERE task=? AND open=1", task.ID)
		return err
	}
	return nil
}

// Capture an observed closure before a same-thread message can resume the
// stopped task, including retries whose destination was already prepared.
func (a *Agent) showRoutingTask(ctx context.Context, id string) (Task, error) {
	task, err := a.Paddock.Show(ctx, id)
	if err != nil {
		return Task{}, err
	}
	if task.ID != id {
		return Task{}, fmt.Errorf("Paddock returned a different task")
	}
	return task, a.Store.observeInvestigation(task)
}

func (a *Agent) recurringTarget(ctx context.Context, scope string) (*Binding, Task, error) {
	b, err := a.Store.openInvestigation(scope)
	if err != nil || b == nil {
		return nil, Task{}, err
	}
	t, err := a.showRoutingTask(ctx, b.Task)
	if err != nil {
		return nil, Task{}, err
	}
	if err := VerifyTask(t, b.Identity, b.Profile, a.Config.AgentName()); err != nil {
		return nil, Task{}, err
	}
	switch investigationLifecycle(t) {
	case investigationOpen:
		return b, t, nil
	case investigationClosed:
		return nil, Task{}, nil
	default:
		return nil, Task{}, fmt.Errorf("cannot confirm investigation lifecycle for task %s (status %q)", t.ID, t.Status)
	}
}

func (s *Store) staleAlert(alert *alertOccurrence) (bool, error) {
	var stale bool
	err := s.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM alert_investigations WHERE scope=?
		AND ((open=0 AND latest>=?) OR (? AND latest>?)))`, alert.Scope, alert.Timestamp, alert.Resolved, alert.Timestamp).Scan(&stale)
	return stale, err
}

func (s *Store) incompatibleInvestigation(task, repo string) (bool, error) {
	var incompatible bool
	err := s.db.QueryRow("SELECT EXISTS(SELECT 1 FROM alert_investigations WHERE task=? AND repo!=?)", task, repo).Scan(&incompatible)
	return incompatible, err
}
