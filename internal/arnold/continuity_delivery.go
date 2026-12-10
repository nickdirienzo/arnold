package arnold

import (
	"context"
	"database/sql"
	"errors"
	"slices"
)

// Pre-existing reservations must retry their frozen launch under the same
// launcher. New handoffs always inherit the predecessor's launcher.
const countLauncher = "investigation"

// Paddock advertises analysis for its guarded mode and repository.write for
// its implementation mode. Restrict this transition to that known App pair.
func knownImplementation(t Task) bool {
	return !t.Launcher.ReadOnly && slices.Equal(t.Provenance.Capabilities, []string{"repository.read", "repository.write", "github.read", "github.write", "pull_request.create"})
}

var errRecoveryScope = errors.New("cannot verify the installed successor or settle its earlier receipt")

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

// A later request cannot overtake an uncertain first handoff receipt. For an
// older scoped launch, also verify its actual, narrower runtime on delivery.
func (a *Agent) verifyDeliveryTask(ctx context.Context, row Receipt, next Task, selected Actor, agent string) error {
	var c recoveryCheckpoint
	var first, key string
	var scoped bool
	err := a.Store.db.QueryRow(`SELECT h.key,h.predecessor,h.receipt,q.task IS NOT NULL,
 COALESCE(q.base,''),COALESCE(q.conversation,''),COALESCE(q.generation,0) FROM continuity h
 LEFT JOIN count_continuations q ON q.task=h.successor WHERE h.successor=?`, next.ID).Scan(&key, &c.Predecessor, &first, &scoped, &c.Base, &c.Conversation, &c.Generation)
	if errors.Is(err, sql.ErrNoRows) {
		return VerifyTask(next, selected.Identity, selected.Profile, agent)
	}
	if err != nil {
		return err
	}
	if row.ID != first {
		var unresolved bool
		err = a.Store.db.QueryRow(`SELECT NOT EXISTS(SELECT 1 FROM receipts WHERE id=? AND key=? AND task=? AND phase IN ('accepted','done'))
 OR EXISTS(SELECT 1 FROM observations WHERE task LIKE 'uncertain:%' AND status=?)`, first, key, next.ID, next.ID).Scan(&unresolved)
		if err != nil {
			return err
		}
		if unresolved {
			return errRecoveryScope
		}
	}
	if !scoped {
		return VerifyTask(next, selected.Identity, selected.Profile, agent)
	}
	c.CountOnly = true
	if row.Key != key || row.Payload.Prepared.Target.Key != key || !a.verifyRecoveryCheckpoint(ctx, row, next, &c) {
		return errRecoveryScope
	}
	return nil
}
