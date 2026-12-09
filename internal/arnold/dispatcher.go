package arnold

import (
	"context"
	"sync"
	"time"
)

// The SQLite lease admits one scheduler per database. Keep external I/O off
// its scheduling loop. Receipts in one root or authenticated exact group
// retain intake order. Different new roots can classify and launch in parallel.
// Once a destination is selected, Prepare reserves its durable delivery order.
func (a *Agent) schedule(ctx context.Context, active map[string]bool, start func(Receipt) (bool, error)) error {
	rows, err := a.Store.Pending()
	if err != nil {
		return err
	}
	held := map[string]bool{}
	for _, r := range rows {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		team, _, _, err := splitKey(r.Key)
		if err != nil {
			return err
		}
		if team != a.Config.TeamID || r.Payload == nil {
			continue
		}
		p := r.Payload
		if humanEvent(p.Event) {
			if _, ok := a.Config.Users[p.Event.User]; !ok && !active[r.ID] {
				if protected, err := a.holdChangedRecovery(r.ID); err != nil {
					return err
				} else if protected {
					held["root:"+r.Key] = true
					continue
				}
				if err := a.Store.Cancel(r.ID); err != nil {
					return err
				}
				continue
			}
		}
		root := "root:" + r.Key
		if foreignDelivery(r) {
			pin, _, err := a.Store.pin(r.Key, p.RouteScope)
			if err != nil {
				return err
			}
			if pin {
				root = "superseded:" + r.ID
			}
		}
		keys := []string{root}
		if p.Alert != nil {
			keys = append(keys, "exact:"+p.Alert.Scope)
		}
		blocked := active[r.ID]
		for _, key := range keys {
			blocked = blocked || held[key]
		}
		if !blocked {
			var waiting bool
			if err := a.Store.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM triage_waits w JOIN receipts r ON r.id=w.dependency WHERE w.receipt=? AND r.phase='pending' AND NOT EXISTS(SELECT 1 FROM thread_pins WHERE key=? AND scope=?))`, r.ID, r.Key, p.RouteScope).Scan(&waiting); err != nil {
				return err
			}
			if !waiting {
				if p.Prepared == nil {
					if err := a.reserveKnownDestination(r); err != nil {
						return err
					}
				}
				done, err := start(r)
				if err != nil {
					return err
				}
				if done {
					continue
				}
			}
		}
		for _, key := range keys {
			held[key] = true
		}
	}
	return nil
}

// Reserve a known binding before a slow classification. Unbound arrivals
// reserve their destination at Prepare. Only the head of each root reserves:
// a future reply must never take a slot ahead of its own predecessor.
func (a *Agent) reserveKnownDestination(r Receipt) error {
	p := r.Payload
	selected, ok := a.executionActor(p.Actor)
	if !ok {
		return nil
	}
	bindings, err := a.Store.Conversations(r.Key, selected.Identity, selected.Profile, a.Config.ChannelRoute(p.Event.Channel).Repo)
	if err != nil {
		return err
	}
	if len(bindings) == 0 {
		return nil
	}
	pin, _, err := a.Store.pin(r.Key, p.RouteScope)
	if err != nil {
		return err
	}
	for _, b := range bindings {
		if pin && b.Key != r.Key {
			continue
		}
		_, err = a.Store.db.Exec("INSERT OR IGNORE INTO delivery_order SELECT id,? FROM receipts WHERE id=? AND phase='pending'", b.Task, r.ID)
		return err
	}
	return nil
}

// Drain performs one synchronous pass, useful for deterministic recovery checks.
func (a *Agent) Drain(ctx context.Context) error {
	a.drainMu.Lock()
	defer a.drainMu.Unlock()
	if err := a.schedule(ctx, nil, func(r Receipt) (bool, error) { return a.attempt(ctx, r) }); err != nil {
		return err
	}
	return a.maintain(ctx)
}

func (a *Agent) runDispatcher(ctx context.Context, interval time.Duration) {
	const concurrency = 8
	tick := time.NewTicker(interval)
	defer tick.Stop()
	type completion struct {
		id   string
		done bool
		err  error
	}
	completed := make(chan completion, concurrency)
	active := map[string]bool{}
	retry := map[string]time.Time{}
	var workers sync.WaitGroup
	defer workers.Wait()
	for ctx.Err() == nil {
		err := a.schedule(ctx, active, func(r Receipt) (bool, error) {
			if len(active) >= concurrency || time.Now().Before(retry[r.ID]) {
				return false, nil
			}
			active[r.ID] = true
			workers.Add(1)
			go func() {
				defer workers.Done()
				done, err := a.attempt(ctx, r)
				completed <- completion{r.ID, done, err}
			}()
			return false, nil
		})
		if err != nil && ctx.Err() == nil {
			a.logError("receipt scheduling deferred", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			for id, at := range retry {
				if !time.Now().Before(at) {
					delete(retry, id)
				}
			}
		case result := <-completed:
			delete(active, result.id)
			delete(retry, result.id)
			if !result.done {
				retry[result.id] = time.Now().Add(interval)
			}
			if result.err != nil && ctx.Err() == nil {
				a.logError("receipt worker deferred", result.err)
			}
		}
	}
}
