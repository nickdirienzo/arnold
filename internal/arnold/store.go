package arnold

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	_ "modernc.org/sqlite"
)

type Store struct {
	db, leaseDB *sql.DB
	lease       *sql.Conn
}

func OpenStore(path string) (s *Store, err error) {
	if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	s = &Store{}
	defer func() {
		if err != nil {
			s.Close()
		}
	}()
	// Set modes before SQLite creates its WAL/journal sidecars. Pending Slack
	// delivery payloads can contain private conversation context.
	for _, file := range []string{path, path + ".lock"} {
		f, e := os.OpenFile(file, os.O_CREATE|os.O_RDWR, 0600)
		if e != nil {
			return nil, e
		}
		e = f.Chmod(0600)
		f.Close()
		if e != nil {
			return nil, e
		}
	}
	s.leaseDB, err = sql.Open("sqlite", path+".lock")
	if err != nil {
		return nil, err
	}
	s.leaseDB.SetMaxOpenConns(1)
	s.lease, err = s.leaseDB.Conn(context.Background())
	if err != nil {
		return nil, err
	}
	if _, err = s.lease.ExecContext(context.Background(), `CREATE TABLE IF NOT EXISTS lease (id INTEGER); BEGIN EXCLUSIVE;`); err != nil {
		return nil, fmt.Errorf("another Arnold instance owns the state: %w", err)
	}
	s.db, err = sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	s.db.SetMaxOpenConns(1)
	_, err = s.db.Exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
 CREATE TABLE IF NOT EXISTS threads (key TEXT PRIMARY KEY,task TEXT,actor TEXT,identity TEXT,profile TEXT);
 CREATE TABLE IF NOT EXISTS bindings (key TEXT,actor TEXT,identity TEXT,profile TEXT,task TEXT,PRIMARY KEY(key,actor,identity,profile));
 CREATE TABLE IF NOT EXISTS alert_investigations (
 task TEXT PRIMARY KEY, scope TEXT NOT NULL, root TEXT NOT NULL, repo TEXT NOT NULL, latest INTEGER NOT NULL, open INTEGER NOT NULL);
 CREATE TABLE IF NOT EXISTS triage_cases(task TEXT PRIMARY KEY,scope TEXT NOT NULL,original TEXT NOT NULL,source TEXT NOT NULL,
 recent TEXT NOT NULL DEFAULT '',finding TEXT NOT NULL DEFAULT '',updated INTEGER NOT NULL DEFAULT (unixepoch()),handed_to TEXT NOT NULL DEFAULT '',
 cleanup TEXT NOT NULL DEFAULT '',stop_receipt TEXT NOT NULL DEFAULT '',next_check INTEGER NOT NULL DEFAULT 0);
 CREATE INDEX IF NOT EXISTS triage_scope_time ON triage_cases(scope,updated);
 CREATE TABLE IF NOT EXISTS alert_roots(key TEXT,scope TEXT,receipt TEXT,actor TEXT,evidence TEXT,physical TEXT NOT NULL DEFAULT '',PRIMARY KEY(key,scope));
 CREATE TABLE IF NOT EXISTS thread_pins(key TEXT,scope TEXT,receipt TEXT,PRIMARY KEY(key,scope,receipt));
 CREATE TABLE IF NOT EXISTS triage_waits(receipt TEXT PRIMARY KEY,dependency TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS delivery_order(receipt TEXT PRIMARY KEY,task TEXT NOT NULL);
 CREATE INDEX IF NOT EXISTS delivery_task ON delivery_order(task);
 CREATE TABLE IF NOT EXISTS triage_links(receipt TEXT PRIMARY KEY,root TEXT NOT NULL,tentative INTEGER NOT NULL);
 CREATE TABLE IF NOT EXISTS triage_audit(receipt TEXT PRIMARY KEY,scope TEXT NOT NULL,actor TEXT NOT NULL,decision TEXT NOT NULL);
 CREATE INDEX IF NOT EXISTS alert_scope_time ON alert_investigations(scope,latest);
 CREATE UNIQUE INDEX IF NOT EXISTS open_alert_scope ON alert_investigations(scope) WHERE open=1;
 CREATE TABLE IF NOT EXISTS task_images (task TEXT,file_id TEXT,PRIMARY KEY(task,file_id));
 CREATE TABLE IF NOT EXISTS receipts (id TEXT PRIMARY KEY,key TEXT,payload TEXT,phase TEXT DEFAULT 'pending',task TEXT,notice TEXT);
 CREATE TABLE IF NOT EXISTS held_receipts(id TEXT PRIMARY KEY,task TEXT NOT NULL,payload TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS managed_tasks(task TEXT PRIMARY KEY);
 CREATE TABLE IF NOT EXISTS count_continuations(task TEXT PRIMARY KEY,base TEXT NOT NULL,conversation TEXT NOT NULL,generation INTEGER NOT NULL);
 CREATE TABLE IF NOT EXISTS continuity(predecessor TEXT PRIMARY KEY,receipt TEXT NOT NULL UNIQUE,key TEXT NOT NULL,plan TEXT,successor TEXT UNIQUE);
 CREATE TABLE IF NOT EXISTS observations (task TEXT PRIMARY KEY,status TEXT);
 CREATE TABLE IF NOT EXISTS output_cursors (task TEXT PRIMARY KEY,cursor TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS output_receipts (task TEXT,event TEXT,chunk INTEGER,PRIMARY KEY(task,event,chunk));
 CREATE TABLE IF NOT EXISTS slack_streams (task TEXT,turn TEXT,metadata TEXT,PRIMARY KEY(task,turn));
 CREATE TABLE IF NOT EXISTS message_reactions (receipt TEXT PRIMARY KEY,channel TEXT,ts TEXT,task TEXT,after_turn TEXT DEFAULT '',state TEXT DEFAULT 'add');
 CREATE TABLE IF NOT EXISTS access_watches (key TEXT NOT NULL,task TEXT NOT NULL,PRIMARY KEY(key,task));
 CREATE TABLE IF NOT EXISTS access_cards (id TEXT PRIMARY KEY,key TEXT NOT NULL,task TEXT NOT NULL,request TEXT NOT NULL,revision TEXT NOT NULL,snapshot TEXT NOT NULL,message_ts TEXT NOT NULL DEFAULT '',phase TEXT NOT NULL DEFAULT 'new',token_hash TEXT NOT NULL DEFAULT '',render_hash TEXT NOT NULL DEFAULT '',active INTEGER NOT NULL DEFAULT 1);
 CREATE UNIQUE INDEX IF NOT EXISTS access_card_revision ON access_cards(key,task,request,revision);
 CREATE INDEX IF NOT EXISTS access_card_token ON access_cards(token_hash);
 CREATE TABLE IF NOT EXISTS access_actions (id TEXT PRIMARY KEY,card TEXT NOT NULL UNIQUE,task TEXT NOT NULL,request TEXT NOT NULL,payload TEXT NOT NULL,phase TEXT NOT NULL DEFAULT 'pending',result TEXT NOT NULL DEFAULT '',error TEXT NOT NULL DEFAULT '');
 CREATE TRIGGER IF NOT EXISTS settle_delivery_order AFTER UPDATE OF phase ON receipts
 WHEN OLD.phase='pending' AND NEW.phase!='pending' BEGIN
 DELETE FROM delivery_order WHERE receipt=NEW.id;
 END;
 CREATE INDEX IF NOT EXISTS receipts_task ON receipts(task);
 INSERT OR IGNORE INTO alert_roots(key,scope,receipt,actor,evidence)
 SELECT r.key,a.scope,r.id,a.actor,json_extract(a.decision,'$.Input.occurrence') FROM triage_audit a JOIN receipts r ON r.id=a.receipt
 WHERE json_extract(a.decision,'$.Input.finding_task') IS NULL AND r.key=json_extract(a.decision,'$.Input.thread') AND r.key LIKE '%:'||json_extract(a.decision,'$.Input.message_ts')
 ORDER BY r.rowid;
 INSERT OR IGNORE INTO delivery_order SELECT id,json_extract(payload,'$.prepared.target.task') FROM receipts
 WHERE phase='pending' AND json_extract(payload,'$.prepared.target.task') IS NOT NULL ORDER BY rowid;
 INSERT OR IGNORE INTO bindings SELECT key,actor,identity,profile,task FROM threads;
 CREATE TABLE IF NOT EXISTS thread_tasks (key TEXT NOT NULL,task TEXT NOT NULL,actor TEXT NOT NULL,identity TEXT NOT NULL,profile TEXT NOT NULL,PRIMARY KEY(key,task));
 INSERT OR IGNORE INTO thread_tasks(key,task,actor,identity,profile) SELECT key,task,actor,identity,profile FROM bindings WHERE task IS NOT NULL AND task!='' ORDER BY rowid;`)
	if err != nil {
		return nil, err
	}
	err = os.Chmod(path, 0600)
	return s, err
}
func (s *Store) Close() {
	if s == nil {
		return
	}
	if s.db != nil {
		s.db.Close()
	}
	if s.lease != nil {
		s.lease.ExecContext(context.Background(), "ROLLBACK")
		s.lease.Close()
	}
	if s.leaseDB != nil {
		s.leaseDB.Close()
	}
}
func (s *Store) tx(fn func(*sql.Tx) error) error {
	tx, e := s.db.Begin()
	if e != nil {
		return e
	}
	defer tx.Rollback()
	if e = fn(tx); e != nil {
		return e
	}
	return tx.Commit()
}
func (s *Store) binding(query string, args ...any) (*Binding, error) {
	b := &Binding{}
	e := s.db.QueryRow(query, args...).Scan(&b.Key, &b.Task, &b.Actor, &b.Identity, &b.Profile)
	if e == sql.ErrNoRows {
		return nil, nil
	}
	return b, e
}
func (s *Store) Thread(key string) (*Binding, error) {
	return s.binding("SELECT key,task,actor,identity,profile FROM threads WHERE key=?", key)
}
func (s *Store) Binding(key, actor, identity, profile string) (*Binding, error) {
	return s.binding("SELECT key,task,actor,identity,profile FROM bindings WHERE key=? AND actor=? AND identity=? AND profile=?", key, actor, identity, profile)
}

// Conversations returns the tasks in a Slack thread that run under exactly the
// given identity and profile, regardless of which participant created them.
// A Slack thread is one conversation: followers from other authorized humans or
// automation join the canonical task instead of starting another one. Order is
// deterministic so threads split by earlier per-actor routing converge: the
// task first recorded by a receipt in the thread wins, then legacy rows without
// receipts, then task ID.
//
// thread_tasks keeps one append-only row per created task with its creator, so
// an agent switch (A→B→A) cannot hide an earlier task. The per-actor bindings
// table is still written for rollback compatibility but is no longer read.
func (s *Store) Conversations(key, identity, profile, repo string) ([]Binding, error) {
	rows, e := s.db.Query(`SELECT COALESCE(i.root,b.key),b.task,b.actor,b.identity,b.profile FROM thread_tasks b
 LEFT JOIN alert_investigations i ON i.task=b.task
 WHERE NOT EXISTS(SELECT 1 FROM continuity c WHERE c.predecessor=b.task AND c.successor IS NOT NULL) AND b.key=? AND b.identity=? AND b.profile=? AND (i.task IS NULL OR i.repo=?) AND NOT EXISTS(SELECT 1 FROM triage_cases c WHERE c.task=b.task AND c.handed_to!='')
 ORDER BY COALESCE((SELECT MIN(r.rowid) FROM receipts r WHERE r.task=b.task AND r.key=b.key),9223372036854775807),b.task`, key, identity, profile, repo)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	var out []Binding
	seen := map[string]bool{}
	for rows.Next() {
		var b Binding
		if e = rows.Scan(&b.Key, &b.Task, &b.Actor, &b.Identity, &b.Profile); e != nil {
			return nil, e
		}
		if !seen[b.Task] {
			seen[b.Task] = true
			out = append(out, b)
		}
	}
	return out, rows.Err()
}
func (s *Store) Active(key string) (bool, error) {
	var n int
	e := s.db.QueryRow("SELECT EXISTS(SELECT 1 FROM threads WHERE key=? UNION ALL SELECT 1 FROM receipts WHERE key=? AND phase='pending')", key, key).Scan(&n)
	return n != 0, e
}
func (s *Store) Accept(id, key string, p Payload) (inserted bool, err error) {
	b, e := json.Marshal(p)
	if e != nil {
		return false, e
	}
	err = s.tx(func(tx *sql.Tx) error {
		r, e := tx.Exec("INSERT OR IGNORE INTO receipts(id,key,payload) VALUES(?,?,?)", id, key, string(b))
		if e != nil {
			return e
		}
		n, e := r.RowsAffected()
		if e != nil {
			return e
		}
		inserted = n > 0
		if inserted {
			if p.TriageAlert && (p.Event.ThreadTS == "" || p.Event.ThreadTS == p.Event.TS) {
				if _, e = tx.Exec("INSERT OR IGNORE INTO alert_roots(key,scope,receipt,actor,evidence) VALUES(?,?,?,?,?)", key, p.RouteScope, id, p.Actor, displayEvidence(p.Event)); e != nil {
					return e
				}
			}
			if p.Correction {
				if _, e = tx.Exec("INSERT OR IGNORE INTO thread_pins SELECT key,scope,? FROM alert_roots WHERE key=? AND scope=?", id, key, p.RouteScope); e != nil {
					return e
				}
			}
			_, e = tx.Exec("INSERT INTO message_reactions(receipt,channel,ts) VALUES(?,?,?)", id, p.Event.Channel, p.Event.TS)
		}
		return e
	})
	return
}
func (s *Store) Prepare(id string, p Payload) error {
	b, e := json.Marshal(p)
	if e != nil {
		return e
	}
	return s.tx(func(tx *sql.Tx) error {
		if p.Prepared.Target != nil {
			var reserved bool
			if err := tx.QueryRow("SELECT EXISTS(SELECT 1 FROM continuity WHERE predecessor=?)", p.Prepared.Target.Task).Scan(&reserved); err != nil {
				return err
			}
			if reserved {
				return errAwaitingAdmission
			}
		}
		if _, err := tx.Exec("UPDATE alert_roots SET physical=? WHERE receipt=? AND physical=''", p.Prepared.PhysicalRepo, id); err != nil {
			return err
		}
		if d := p.Decision; d != nil && d.Outcome == "related" {
			// Compare and reserve both ends before any external side effect.
			// An in-flight merge cannot acquire a new alias or transfer an
			// investigation which already owns another root.
			var eligible bool
			if err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM alert_investigations i WHERE i.task=? AND i.open=1)
			AND NOT EXISTS(SELECT 1 FROM receipts WHERE phase='pending' AND json_extract(payload,'$.decision.From')=? AND json_extract(payload,'$.prepared') IS NOT NULL)
			AND NOT EXISTS(SELECT 1 FROM thread_pins WHERE key=(SELECT key FROM receipts WHERE id=?) AND scope=?)
			AND (?='' OR (EXISTS(SELECT 1 FROM triage_cases WHERE task=? AND handed_to='') AND
			NOT EXISTS(SELECT 1 FROM thread_tasks b JOIN alert_investigations i USING(task) WHERE b.task=? AND b.key!=i.root)
			AND NOT EXISTS(SELECT 1 FROM delivery_order q JOIN receipts r ON q.receipt=r.id WHERE q.task=? AND r.phase='pending' AND json_extract(r.payload,'$.prepared.target.key')!=r.key)))`, p.Prepared.Target.Task, p.Prepared.Target.Task, id, p.RouteScope, d.From, d.From, d.From, d.From).Scan(&eligible); err != nil {
				return err
			}
			if !eligible {
				return errAwaitingAdmission
			}
		}
		dest := ""
		if p.Prepared.Target != nil {
			dest = p.Prepared.Target.Task
		}
		if _, err := tx.Exec("DELETE FROM delivery_order WHERE receipt=? AND task!=?", id, dest); err != nil {
			return err
		}
		if p.Prepared.Target != nil {
			if _, err := tx.Exec("INSERT OR IGNORE INTO delivery_order VALUES(?,?)", id, p.Prepared.Target.Task); err != nil {
				return err
			}
		}
		if err := writeDecision(tx, id, p); err != nil {
			return err
		}
		_, err := tx.Exec("UPDATE receipts SET payload=? WHERE id=?", string(b), id)
		return err
	})
}
func (s *Store) receipts(phase string) ([]Receipt, error) {
	rows, e := s.db.Query("SELECT id,key,COALESCE(payload,''),phase,COALESCE(task,''),COALESCE(notice,''),COALESCE((SELECT root FROM triage_links WHERE receipt=receipts.id),(SELECT root FROM alert_investigations WHERE task=receipts.task),''),EXISTS(SELECT 1 FROM triage_audit a WHERE a.receipt=receipts.id AND receipts.task IS NOT NULL AND NOT EXISTS(SELECT 1 FROM observations WHERE task='uncertain:'||receipts.id))  ,EXISTS(SELECT 1 FROM triage_links WHERE receipt=receipts.id AND tentative=1) FROM receipts WHERE phase=? ORDER BY rowid", phase)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	var out []Receipt
	for rows.Next() {
		var r Receipt
		var raw string
		if e = rows.Scan(&r.ID, &r.Key, &raw, &r.Phase, &r.Task, &r.Notice, &r.AlertRoot, &r.RequirePermalink, &r.Tentative); e != nil {
			return nil, e
		}
		if raw != "" {
			r.Payload = &Payload{}
			if e = json.Unmarshal([]byte(raw), r.Payload); e != nil {
				return nil, e
			}
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
func (s *Store) Pending() ([]Receipt, error) { return s.receipts("pending") }
func (s *Store) Notices() ([]Receipt, error) { return s.receipts("accepted") }
func (s *Store) Bind(r Receipt, task, actor, identity, profile, afterTurn string) error {
	return s.bind(r, task, actor, identity, profile, afterTurn, "")
}

func (s *Store) bind(r Receipt, task, actor, identity, profile, afterTurn, uncertain string) error {
	return s.tx(func(tx *sql.Tx) error {
		notice := ""
		if foreignDelivery(r) {
			var pinned bool
			if err := tx.QueryRow("SELECT EXISTS(SELECT 1 FROM thread_pins WHERE key=? AND scope=?)", r.Key, r.Payload.RouteScope).Scan(&pinned); err != nil {
				return err
			}
			if pinned {
				// Preserve the actual delivery receipt. The destination may already
				// have the evidence, but its acknowledgement cannot move this root.
				_, err := tx.Exec("UPDATE receipts SET task=?,phase='accepted',payload=NULL,notice=NULL WHERE id=?", task, r.ID)
				if err == nil {
					_, err = tx.Exec("UPDATE message_reactions SET state='remove' WHERE receipt=?", r.ID)
				}
				return err
			}
		}
		if r.Payload != nil && r.Payload.Decision != nil {
			if uncertain == "" {
				var err error
				notice, err = bindTriage(tx, r, task)
				if err != nil {
					return err
				}
			} else if r.Payload.Decision.From != "" {
				return fmt.Errorf("cannot commit an uncertain worker handoff")
			}
		} else if r.Payload != nil && r.Payload.RouteScope != "" && r.Payload.Prepared != nil && r.Payload.Prepared.Target == nil && r.Payload.Alert == nil {
			if err := indexTriageCase(tx, r, task); err != nil {
				return err
			}
		} else if r.Payload != nil && r.Payload.Alert != nil {
			alert := r.Payload.Alert
			prepared := r.Payload.Prepared
			if prepared.Target == nil {
				if _, err := tx.Exec("INSERT INTO alert_investigations(task,scope,root,repo,latest,open) VALUES(?,?,?,?,?,?)", task, alert.Scope, r.Key, prepared.Repo, alert.Timestamp, !alert.Resolved); err != nil {
					return err
				}
			} else {
				// A pending external message can settle after Poll observed closure.
				// Updating evidence must never reopen that generation.
				if _, err := tx.Exec("UPDATE alert_investigations SET open=open AND ?,latest=MAX(latest,?) WHERE scope=? AND task=?", !alert.Resolved, alert.Timestamp, alert.Scope, task); err != nil {
					return err
				}
				if notice == "" {
					notice = "This occurrence was added to the investigation."
				}
			}
		}
		if uncertain != "" {
			notice = ""
			if _, err := tx.Exec("INSERT OR IGNORE INTO held_receipts SELECT id,?,payload FROM receipts WHERE id=? AND payload IS NOT NULL", task, r.ID); err != nil {
				return err
			}
			// Preserve the attempted target for follow-ups and retain the
			// disposition after the one-time operator notice is delivered.
			if _, err := tx.Exec("INSERT OR REPLACE INTO observations VALUES(?,?)", "uncertain:"+r.ID, task); err != nil {
				return err
			}
			if _, err := tx.Exec("UPDATE message_reactions SET state='remove' WHERE receipt=?", r.ID); err != nil {
				return err
			}
		}
		if uncertain == "" && r.Payload != nil && r.Payload.Prepared != nil {
			if r.Payload.Prepared.Target == nil {
				if _, err := tx.Exec("INSERT OR IGNORE INTO managed_tasks VALUES(?)", task); err != nil {
					return err
				}
			}
			for _, image := range r.Payload.Prepared.Images {
				if _, err := tx.Exec("INSERT OR IGNORE INTO task_images VALUES(?,?)", task, image.FileID); err != nil {
					return err
				}
			}
		}
		for _, q := range []struct {
			sql  string
			args []any
		}{
			{"INSERT OR REPLACE INTO threads VALUES(?,?,?,?,?)", []any{r.Key, task, actor, identity, profile}},
			// Each linked root records the original task creator. Later speakers
			// in that thread never replace the creator or hide earlier tasks.
			{"INSERT INTO bindings(key,actor,identity,profile,task) SELECT ?,?,?,?,? WHERE NOT EXISTS(SELECT 1 FROM thread_tasks WHERE key=? AND task=?) AND NOT EXISTS(SELECT 1 FROM bindings WHERE key=? AND task=?) ON CONFLICT(key,actor,identity,profile) DO UPDATE SET task=excluded.task", []any{r.Key, actor, identity, profile, task, r.Key, task, r.Key, task}},
			{"INSERT OR IGNORE INTO thread_tasks(key,task,actor,identity,profile) VALUES(?,?,?,?,?)", []any{r.Key, task, actor, identity, profile}},
			{"INSERT OR IGNORE INTO access_watches(key,task) SELECT ?,? WHERE NOT EXISTS (SELECT 1 FROM alert_investigations WHERE task=? AND root!=?)", []any{r.Key, task, task, r.Key}},
			{"UPDATE receipts SET task=?,phase='accepted',payload=NULL,notice=NULLIF(?, '') WHERE id=?", []any{task, notice, r.ID}},
			{"UPDATE message_reactions SET task=?,after_turn=? WHERE receipt=?", []any{task, afterTurn, r.ID}},
		} {
			if _, e := tx.Exec(q.sql, q.args...); e != nil {
				return e
			}
		}
		return nil
	})
}

func (s *Store) ImageDelivered(task, fileID string) (bool, error) {
	var exists bool
	err := s.db.QueryRow("SELECT EXISTS(SELECT 1 FROM task_images WHERE task=? AND file_id=?)", task, fileID).Scan(&exists)
	return exists, err
}

// Cancel discards a revoked request without activating its thread or posting a notice.
func (s *Store) Cancel(id string) error {
	return s.tx(func(tx *sql.Tx) error {
		if _, err := tx.Exec("DELETE FROM thread_pins WHERE EXISTS(SELECT 1 FROM alert_roots a WHERE a.receipt=? AND a.key=thread_pins.key AND a.scope=thread_pins.scope)", id); err != nil {
			return err
		}
		if _, err := tx.Exec("DELETE FROM alert_roots WHERE receipt=?", id); err != nil {
			return err
		}
		if _, err := tx.Exec("DELETE FROM thread_pins WHERE receipt=?", id); err != nil {
			return err
		}
		if _, err := tx.Exec("UPDATE message_reactions SET state=CASE WHEN state='active' THEN 'remove' ELSE 'done' END WHERE receipt=? AND state IN ('add','active')", id); err != nil {
			return err
		}
		_, err := tx.Exec("UPDATE receipts SET phase='done',payload=NULL,notice=NULL WHERE id=? AND phase='pending'", id)
		return err
	})
}
func (s *Store) uncertainDelivery(id, task, notice string) error {
	return s.tx(func(tx *sql.Tx) error {
		if _, err := tx.Exec("INSERT OR IGNORE INTO held_receipts SELECT id,?,payload FROM receipts WHERE id=? AND payload IS NOT NULL", task, id); err != nil {
			return err
		}
		if _, err := tx.Exec("INSERT OR REPLACE INTO observations VALUES(?,?)", "uncertain:"+id, task); err != nil {
			return err
		}
		if _, err := tx.Exec("UPDATE message_reactions SET state='remove' WHERE receipt=? AND state!='done'", id); err != nil {
			return err
		}
		_, err := tx.Exec("UPDATE receipts SET phase='accepted',payload=NULL,notice=? WHERE id=?", notice, id)
		return err
	})
}
func (s *Store) Finish(id, notice string) error {
	_, e := s.db.Exec("UPDATE receipts SET phase='accepted',payload=NULL,notice=? WHERE id=?", notice, id)
	return e
}
func (s *Store) Done(id string) error {
	return s.tx(func(tx *sql.Tx) error {
		if _, e := tx.Exec("UPDATE message_reactions SET state='remove' WHERE receipt=? AND state!='done' AND EXISTS(SELECT 1 FROM receipts WHERE id=? AND task IS NULL AND notice IS NOT NULL AND notice!='')", id, id); e != nil {
			return e
		}
		_, e := tx.Exec("UPDATE receipts SET phase='done',notice=NULL WHERE id=?", id)
		return e
	})
}
func (s *Store) Tasks() ([]TaskRef, error) {
	rows, e := s.db.Query(`WITH owners AS (
 SELECT key,task,rowid AS n FROM receipts WHERE task IS NOT NULL
 UNION ALL SELECT key,successor,9223372036854775807 FROM continuity WHERE successor IS NOT NULL)
 SELECT COALESCE(i.root,r.key),r.task FROM owners r LEFT JOIN alert_investigations i ON i.task=r.task
 WHERE NOT EXISTS(SELECT 1 FROM continuity WHERE predecessor=r.task AND successor IS NOT NULL)
 AND NOT EXISTS(SELECT 1 FROM triage_cases c WHERE c.task=r.task AND c.handed_to!='')
 GROUP BY COALESCE(i.root,r.key),r.task ORDER BY MIN(r.n),r.task`)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	var out []TaskRef
	for rows.Next() {
		var r TaskRef
		if e = rows.Scan(&r.Key, &r.Task); e != nil {
			return nil, e
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
func (s *Store) Requester(task string) (string, error) {
	var a string
	e := s.db.QueryRow("SELECT actor FROM (SELECT actor,0 AS src,rowid AS n FROM thread_tasks WHERE task=? UNION ALL SELECT actor,1,rowid FROM bindings WHERE task=?) ORDER BY src,n LIMIT 1", task, task).Scan(&a)
	if e == sql.ErrNoRows {
		return "", nil
	}
	return a, e
}
func (s *Store) Status(key string) (string, error) {
	var v string
	e := s.db.QueryRow("SELECT status FROM observations WHERE task=?", key).Scan(&v)
	if e == sql.ErrNoRows {
		return "", nil
	}
	return v, e
}
func (s *Store) Observed(key, value string) error {
	_, e := s.db.Exec("INSERT OR REPLACE INTO observations VALUES(?,?)", key, value)
	return e
}
func (s *Store) Cursor(task string) (string, error) {
	var v string
	e := s.db.QueryRow("SELECT cursor FROM output_cursors WHERE task=?", task).Scan(&v)
	if e == sql.ErrNoRows {
		return "", nil
	}
	return v, e
}
func (s *Store) SaveCursor(task, cursor string) error {
	_, e := s.db.Exec("INSERT OR REPLACE INTO output_cursors VALUES(?,?)", task, cursor)
	return e
}
func (s *Store) Delivered(task, event string, chunk int) (bool, error) {
	var n int
	e := s.db.QueryRow("SELECT EXISTS(SELECT 1 FROM output_receipts WHERE task=? AND event=? AND chunk=?)", task, event, chunk).Scan(&n)
	return n != 0, e
}
func (s *Store) RecordOutput(task, event string, chunk int) error {
	_, e := s.db.Exec("INSERT OR IGNORE INTO output_receipts VALUES(?,?,?)", task, event, chunk)
	return e
}
func (s *Store) Stream(task, turn string) (*Stream, error) {
	var raw string
	e := s.db.QueryRow("SELECT metadata FROM slack_streams WHERE task=? AND turn=?", task, turn).Scan(&raw)
	if e == sql.ErrNoRows {
		return nil, nil
	}
	if e != nil {
		return nil, e
	}
	var m Stream
	e = json.Unmarshal([]byte(raw), &m)
	return &m, e
}
func (s *Store) SaveStream(task, turn string, m Stream) error {
	b, e := json.Marshal(m)
	if e != nil {
		return e
	}
	_, e = s.db.Exec("INSERT OR REPLACE INTO slack_streams VALUES(?,?,?)", task, turn, string(b))
	return e
}
func (s *Store) CommitStream(task, turn string, m Stream, event string, chunk int) error {
	b, e := json.Marshal(m)
	if e != nil {
		return e
	}
	return s.tx(func(tx *sql.Tx) error {
		if _, e := tx.Exec("INSERT OR REPLACE INTO slack_streams VALUES(?,?,?)", task, turn, string(b)); e != nil {
			return e
		}
		_, e := tx.Exec("INSERT OR IGNORE INTO output_receipts VALUES(?,?,?)", task, event, chunk)
		return e
	})
}
func (s *Store) ActiveStreams(task string) ([]StreamRef, error) {
	rows, e := s.db.Query("SELECT turn,metadata FROM slack_streams WHERE task=?", task)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	var out []StreamRef
	for rows.Next() {
		var r StreamRef
		var raw string
		if e = rows.Scan(&r.Turn, &raw); e != nil {
			return nil, e
		}
		if e = json.Unmarshal([]byte(raw), &r.Stream); e != nil {
			return nil, e
		}
		if r.TS != "" && !r.Finished {
			out = append(out, r)
		}
	}
	return out, rows.Err()
}
func scanReaction(row interface{ Scan(...any) error }) (*Reaction, error) {
	r := &Reaction{}
	e := row.Scan(&r.ID, &r.Channel, &r.TS, &r.Task, &r.AfterTurn, &r.State, &r.Key)
	if e == sql.ErrNoRows {
		return nil, nil
	}
	return r, e
}

const reactionFields = "receipt,channel,ts,COALESCE(task,''),COALESCE(after_turn,''),state,(SELECT key FROM receipts WHERE id=receipt)"

func (s *Store) Reaction(id string) (*Reaction, error) {
	return scanReaction(s.db.QueryRow("SELECT "+reactionFields+" FROM message_reactions WHERE receipt=?", id))
}
func (s *Store) Reactions() ([]Reaction, error) {
	rows, e := s.db.Query("SELECT " + reactionFields + " FROM message_reactions WHERE state IN ('add','remove')")
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	var out []Reaction
	for rows.Next() {
		r, e := scanReaction(rows)
		if e != nil {
			return nil, e
		}
		out = append(out, *r)
	}
	return out, rows.Err()
}
func (s *Store) Reacted(id, before, after string) error {
	_, e := s.db.Exec("UPDATE message_reactions SET state=? WHERE receipt=? AND state=?", after, id, before)
	return e
}
func (s *Store) TurnFinished(task, turn string) error {
	return s.tx(func(tx *sql.Tx) error {
		marker := "reaction-turn:" + task + ":" + turn
		var v string
		e := tx.QueryRow("SELECT status FROM observations WHERE task=?", marker).Scan(&v)
		if e != nil && e != sql.ErrNoRows {
			return e
		}
		if v == "done" {
			return nil
		}
		for _, q := range []struct {
			sql  string
			args []any
		}{
			{"UPDATE message_reactions SET state='remove' WHERE task=? AND after_turn='' AND state IN ('add','active')", []any{task}},
			{"UPDATE message_reactions SET after_turn='' WHERE task=? AND after_turn=?", []any{task, turn}},
			{"INSERT OR REPLACE INTO observations VALUES(?,?)", []any{"turn-seen:" + task, turn}},
			{"INSERT OR REPLACE INTO observations VALUES(?,?)", []any{marker, "done"}},
		} {
			if _, e := tx.Exec(q.sql, q.args...); e != nil {
				return e
			}
		}
		return nil
	})
}
