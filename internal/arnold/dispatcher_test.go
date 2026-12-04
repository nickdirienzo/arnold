package arnold

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

type routingModel func(context.Context, triageInput) (triageAnswer, error)

func (m routingModel) Classify(ctx context.Context, in triageInput) (triageAnswer, error) {
	return m(ctx, in)
}

// Synchronize the in-memory transports only. Admission, preparation, delivery
// ordering, acknowledgement, pinning and restart all use the real SQLite store.
type concurrentNative struct {
	*fakePaddock
	mu            sync.Mutex
	beforeMessage func(context.Context, string, string)
}

func (p *concurrentNative) Run(ctx context.Context, o RunOptions) (Task, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.fakePaddock.Run(ctx, o)
}
func (p *concurrentNative) Show(ctx context.Context, id string) (Task, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.fakePaddock.Show(ctx, id)
}
func (p *concurrentNative) Message(ctx context.Context, id, body, external string) (MessageReceipt, error) {
	if p.beforeMessage != nil {
		p.beforeMessage(ctx, id, external)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.fakePaddock.Message(ctx, id, body, external)
}

type concurrentChat struct {
	*fakeChat
	mu sync.Mutex
}

func (c *concurrentChat) Context(ctx context.Context, ch, thread, ts string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.fakeChat.Context(ctx, ch, thread, ts)
}
func (c *concurrentChat) Post(ctx context.Context, ch, thread, body, id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.fakeChat.Post(ctx, ch, thread, body, id)
}
func startWorker(f *agentFixture) func() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); f.a.runDispatcher(ctx, 5*time.Millisecond) }()
	stop := func() { cancel(); <-done }
	f.t.Cleanup(stop)
	return stop
}
func await(t *testing.T, check func() bool) {
	t.Helper()
	end := time.Now().Add(5 * time.Second)
	for !check() {
		if time.Now().After(end) {
			t.Fatal("timed out waiting for receipt state")
		}
		time.Sleep(3 * time.Millisecond)
	}
}
func bound(f *agentFixture, id string) string {
	var task string
	if err := f.a.Store.db.QueryRow("SELECT COALESCE(task,'') FROM receipts WHERE id=?", id).Scan(&task); err != nil {
		f.t.Fatal(err)
	}
	return task
}
func exactAnswer(in triageInput) triageAnswer {
	for _, c := range in.Candidates {
		if strings.Contains(in.Occurrence, sampleDeploy) && strings.Contains(c.Original, sampleDeploy) {
			return rolloutAssessment(c.ID)
		}
	}
	return triageAnswer{Disposition: "separate"}
}
func reply(ts, thread, actor, body string) Envelope {
	e := followup(ts, actor, body)
	e.Event.ThreadTS = thread
	return e
}

func TestWorkerSlowModelAllowsIndependentAdmissions(t *testing.T) {
	f, _ := triageFixture(t)
	native := &concurrentNative{fakePaddock: f.p}
	f.a.Paddock = native
	f.a.Slack = &concurrentChat{fakeChat: f.chat}
	entered, release := make(chan struct{}), make(chan struct{})
	f.a.Triage = routingModel(func(ctx context.Context, in triageInput) (triageAnswer, error) {
		if in.Timestamp == "1" {
			close(entered)
			select {
			case <-ctx.Done():
				return triageAnswer{}, ctx.Err()
			case <-release:
			}
		}
		return exactAnswer(in), nil
	})
	first := f.receive(webhook("1", sampleDeploy))
	stop := startWorker(f)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("model not called")
	}
	repeat := f.receive(pager("2", sampleDeploy))
	independent := f.receive(webhook("3", "unrelated archive filesystem"))
	if f.receive(pager("2", sampleDeploy)) != "" {
		t.Fatal("duplicate accepted")
	}
	await(t, func() bool { return bound(f, independent) != "" })
	if bound(f, first) != "" || bound(f, repeat) != "" {
		t.Fatal("pending matching launch overtaken")
	}
	close(release)
	await(t, func() bool { return bound(f, repeat) != "" })
	stop()
	if bound(f, repeat) != bound(f, first) || len(f.p.runs) != 2 || len(f.p.messages) != 1 {
		t.Fatal(f.p.runs, f.p.messages)
	}
}

func TestWorkerCorrectionDuringOutstandingHandoff(t *testing.T) {
	f, _ := triageFixture(t)
	f.a.Triage = routingModel(func(_ context.Context, in triageInput) (triageAnswer, error) { return exactAnswer(in), nil })
	f.receive(webhook("1", sampleDeploy))
	f.receive(pager("2", "synthetic backlog original"))
	f.drain()
	native := &concurrentNative{fakePaddock: f.p}
	f.a.Paddock = native
	f.a.Slack = &concurrentChat{fakeChat: f.chat}
	moving := f.receive(reply("3", "2", "U3", "traced this backlog to "+sampleDeploy))
	entered, release := make(chan struct{}), make(chan struct{})
	native.beforeMessage = func(ctx context.Context, task, id string) {
		if id == moving {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
	}
	stop := startWorker(f)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("handoff not dispatched")
	}
	separate := f.receive(webhook("4", "other disk quota incident"))
	correction := f.receive(reply("5", "2", "U3", "<@UA>, please continue working in this thread."))
	await(t, func() bool { return bound(f, separate) != "" && bound(f, correction) != "" })
	if bound(f, correction) != "task2" {
		t.Fatal("correction lost local worker")
	}
	close(release)
	await(t, func() bool { return bound(f, moving) != "" })
	stop()
	f.restart()
	f.a.Triage = routingModel(func(_ context.Context, in triageInput) (triageAnswer, error) { return exactAnswer(in), nil })
	f.receive(reply("6", "2", "U3", "continue looking at "+sampleDeploy))
	f.drain()
	var to string
	if err := f.a.Store.db.QueryRow("SELECT handed_to FROM triage_cases WHERE task='task2'").Scan(&to); err != nil || to != "" {
		t.Fatal(to, err)
	}
	for _, m := range f.p.messages {
		if m.ID == correction && (!strings.Contains(m.Text, "synthetic backlog original") || !strings.Contains(m.Text, "Current message from U3:")) {
			t.Fatal(m)
		}
	}
	if len(f.p.runs) != 3 || f.p.messages[len(f.p.messages)-1].Task != "task2" || len(f.chat.posts) != 1 || !strings.Contains(f.chat.posts[0], "this thread") {
		t.Fatal(f.p.messages, f.chat.posts)
	}
}

func TestWorkerTentativeInvestigationAndCorrectionAfterRedirect(t *testing.T) {
	f, _ := triageFixture(t)
	const incoming = "queue wait climbed"
	const other = "database lock waits"
	const question = "Did the queue backlog begin before the database lock waits?"
	f.a.Triage = routingModel(func(_ context.Context, in triageInput) (triageAnswer, error) {
		if a := exactAnswer(in); a.Candidate != "" {
			return a, nil
		}
		if len(in.Candidates) > 0 && strings.Contains(in.Occurrence, incoming) {
			return triageAnswer{Disposition: "tentative", Candidate: in.Candidates[0].ID, Shared: incoming, OtherEvidence: other, Reason: "Both symptoms could follow database contention.", Question: question}, nil
		}
		return triageAnswer{Disposition: "separate"}, nil
	})
	f.receive(webhook("1", other+" "+sampleDeploy))
	f.drain()
	tentative := f.receive(pager("2", incoming))
	f.drain()
	if bound(f, tentative) != "task2" || len(f.chat.posts) != 1 || !strings.Contains(f.chat.posts[0], question) || !strings.Contains(f.chat.posts[0], "/C1/1|") || strings.Contains(f.chat.posts[0], "Continue in") || !strings.Contains(f.p.runs[1].Prompt, question) {
		t.Fatal(f.chat.posts, f.p.runs)
	}
	handoff := f.receive(reply("3", "2", "U3", "evidence "+sampleDeploy))
	f.drain()
	if bound(f, handoff) != "task1" {
		t.Fatal("stronger evidence did not merge")
	}
	correction := f.receive(reply("4", "2", "U3", "<@UA> continue here"))
	f.drain()
	if bound(f, correction) != "task3" || !strings.Contains(f.p.runs[2].Prompt, incoming) || f.p.runs[2].Actor != "U3" {
		t.Fatal(f.p.runs)
	}
	f.restart()
	f.a.Triage = routingModel(func(_ context.Context, in triageInput) (triageAnswer, error) { return exactAnswer(in), nil })
	a := pager("5", sampleDeploy)
	a.Event.ThreadTS = "2"
	f.receive(a)
	f.receive(reply("6", "2", "U3", "still "+sampleDeploy))
	f.receive(reply("7", "1", "U3", "original thread"))
	f.drain()
	n := len(f.p.messages)
	if f.p.messages[n-3].Task != "task3" || f.p.messages[n-2].Task != "task3" || f.p.messages[n-1].Task != "task1" || f.requester("task1") != "automation:webhook" {
		t.Fatal(f.p.messages)
	}
}
func TestCorrectionRequiresAuthenticatedIntentAndScope(t *testing.T) {
	f, _ := triageFixture(t)
	f.receive(webhook("1", sampleDeploy))
	f.receive(pager("2", sampleDeploy))
	f.drain()
	for i, e := range []Envelope{reply("3", "2", "U3", "Someone said <@UA> continue here"), reply("4", "2", "unlisted", "<@UA> continue here"), reply("5", "2", "U2", "<@UA> continue here"), pager("6", "<@UA> continue here")} {
		if i == 3 {
			e.Event.ThreadTS = "2"
		}
		f.receive(e)
		f.drain()
		var n int
		if err := f.a.Store.db.QueryRow("SELECT COUNT(*) FROM thread_pins").Scan(&n); err != nil || n != 0 {
			t.Fatal("unauthorized pin", i, n, err)
		}
	}
}

func TestWorkerPendingDestinationKeepsOrderAcrossRoots(t *testing.T) {
	f, _ := triageFixture(t)
	f.a.Triage = routingModel(func(_ context.Context, in triageInput) (triageAnswer, error) { return exactAnswer(in), nil })
	first := f.receive(webhook("1", sampleDeploy))
	f.drain()
	earlier := f.receive(pager("2", sampleDeploy))
	native := &concurrentNative{fakePaddock: f.p}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	native.beforeMessage = func(ctx context.Context, _ string, id string) {
		if id == earlier {
			once.Do(func() { close(entered) })
			select {
			case <-ctx.Done():
			case <-release:
			}
		}
	}
	f.a.Paddock = native
	f.a.Slack = &concurrentChat{fakeChat: f.chat}
	stop := startWorker(f)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first message did not reach native delivery")
	}
	later := f.receive(webhook("3", sampleDeploy))
	other := f.receive(pager("4", "cache lease expired"))
	await(t, func() bool { return bound(f, other) != "" })
	var claim string
	await(t, func() bool {
		return f.a.Store.db.QueryRow("SELECT task FROM delivery_order WHERE receipt=?", later).Scan(&claim) == nil
	})
	if claim != bound(f, first) || bound(f, later) != "" {
		t.Fatal("later canonical message overtook pending delivery")
	}
	close(release)
	await(t, func() bool { return bound(f, later) != "" })
	stop()
	if len(f.p.messages) != 2 || f.p.messages[0].ID != earlier || f.p.messages[1].ID != later {
		t.Fatal(f.p.messages)
	}
}

func TestPinnedRedirectRecoversBeforeLocalLaunch(t *testing.T) {
	f, m := triageFixture(t)
	f.receive(webhook("1", sampleDeploy))
	f.receive(pager("2", "second monitor "+sampleDeploy))
	f.drain()
	correction := f.receive(reply("3", "2", "U3", "<@UA> continue debugging here"))
	f.p.runErr = context.DeadlineExceeded
	f.drain()
	pending, err := f.a.Store.Pending()
	if err != nil || len(pending) != 1 || pending[0].Payload.Prepared == nil {
		t.Fatal(pending, err)
	}
	prompt := pending[0].Payload.Prepared.Prompt
	f.restart()
	f.a.Triage = m
	f.p.runErr = nil
	f.drain()
	if bound(f, correction) != "task2" || f.p.runs[1].Prompt != prompt || !strings.Contains(prompt, "second monitor") || f.p.runs[1].Actor != "U3" {
		t.Fatal(f.p.runs)
	}
	if f.receive(reply("3", "2", "U3", "<@UA> continue debugging here")) != "" {
		t.Fatal("correction replay")
	}
}

type legacyRootChat struct {
	*fakeChat
	original Event
}

func (c *legacyRootChat) AlertRoot(context.Context, string, string) (Event, error) {
	return c.original, nil
}
func TestPR5LegacyRedirectCanBeCorrected(t *testing.T) {
	f := recurringFixture(t)
	f.receive(firing("1"))
	f.receive(firing("2"))
	f.drain()
	f.restart()
	f.a.Triage = routingModel(func(context.Context, triageInput) (triageAnswer, error) { return triageAnswer{}, nil })
	f.a.Slack = &legacyRootChat{f.chat, firing("2").Event}
	id := f.receive(reply("3", "2", "U3", "Hey <@UA>, actually, let's continue the work here instead."))
	f.drain()
	if bound(f, id) != "task2" || !strings.Contains(f.p.runs[1].Prompt, firing("2").Event.Text) {
		t.Fatal(f.p.runs, f.chat.posts)
	}
	f.receive(firing("4"))
	f.drain()
	if len(f.p.runs) != 2 || f.p.messages[len(f.p.messages)-1].Task != "task1" {
		t.Fatal("changed exact group owner")
	}
}

func TestWorkerIncomingAliasRacesHandoff(t *testing.T) {
	f, _ := triageFixture(t)
	const shard = "shard-wombat-51"
	f.a.Triage = routingModel(func(_ context.Context, in triageInput) (triageAnswer, error) { return exactAnswer(in), nil })
	f.receive(webhook("1", sampleDeploy))
	f.receive(pager("2", shard))
	f.drain()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	f.a.Triage = routingModel(func(ctx context.Context, in triageInput) (triageAnswer, error) {
		if in.Timestamp == "3" {
			once.Do(func() {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
				}
			})
			return exactAnswer(in), nil
		}
		if in.Timestamp == "4" {
			for _, c := range in.Candidates {
				if strings.Contains(c.Original, shard) {
					return triageAnswer{Candidate: c.ID, Disposition: "related", Shared: shard, OtherEvidence: shard, Reason: "Both traces identify the same unhealthy shard."}, nil
				}
			}
		}
		return triageAnswer{Disposition: "separate"}, nil
	})
	f.a.Paddock = &concurrentNative{fakePaddock: f.p}
	f.a.Slack = &concurrentChat{fakeChat: f.chat}
	moving := f.receive(reply("3", "2", "U3", "investigation found "+sampleDeploy))
	stop := startWorker(f)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("no classification")
	}
	incoming := f.receive(webhook("4", shard))
	await(t, func() bool {
		var target string
		return f.a.Store.db.QueryRow("SELECT json_extract(payload,'$.prepared.target.task') FROM receipts WHERE id=?", incoming).Scan(&target) == nil && target == "task2"
	})
	close(release)
	await(t, func() bool { return bound(f, moving) != "" && bound(f, incoming) != "" })
	stop()
	if bound(f, moving) != "task2" || bound(f, incoming) != "task2" || len(f.p.runs) != 2 {
		t.Fatal("lost original owner", f.p.messages)
	}
}

func TestWorkerSimultaneousRootsLaunchOnce(t *testing.T) {
	for _, mode := range []string{"ordinary", "trusted exact"} {
		t.Run(mode, func(t *testing.T) {
			f, _ := triageFixture(t)
			event := func(ts string) Envelope { return pager(ts, sampleDeploy) }
			if mode == "trusted exact" {
				f = recurringFixture(t)
				event = firing
			}
			f.a.Triage = routingModel(func(_ context.Context, in triageInput) (triageAnswer, error) { return exactAnswer(in), nil })
			f.a.Paddock = &concurrentNative{fakePaddock: f.p}
			f.a.Slack = &concurrentChat{fakeChat: f.chat}
			stop := startWorker(f)
			const total = 10
			var wg sync.WaitGroup
			for n := 1; n <= total; n++ {
				e := event(fmt.Sprint(n))
				wg.Add(1)
				go func() {
					defer wg.Done()
					for range 2 {
						if _, err := f.a.Receive(e); err != nil {
							t.Error(err)
						}
					}
				}()
			}
			wg.Wait()
			await(t, func() bool {
				var n int
				return f.a.Store.db.QueryRow("SELECT COUNT(*) FROM receipts WHERE task IS NOT NULL").Scan(&n) == nil && n == total
			})
			stop()
			if len(f.p.runs) != 1 || len(f.p.messages) != total-1 {
				t.Fatal(len(f.p.runs), len(f.p.messages))
			}
		})
	}
}

func TestWorkerTentativeParallelThenMergeIntoEarlierArrival(t *testing.T) {
	f, _ := triageFixture(t)
	f.a.Paddock = &concurrentNative{fakePaddock: f.p}
	f.a.Slack = &concurrentChat{fakeChat: f.chat}
	entered, release := make(chan struct{}), make(chan struct{})
	const question = "Did queue pressure rise before database wait time increased?"
	f.a.Triage = routingModel(func(ctx context.Context, in triageInput) (triageAnswer, error) {
		if in.Timestamp == "1" {
			close(entered)
			select {
			case <-ctx.Done():
				return triageAnswer{}, ctx.Err()
			case <-release:
			}
		}
		if in.Timestamp == "2" {
			for _, c := range in.Candidates {
				if strings.Contains(c.Original, sampleDeploy) {
					return triageAnswer{Candidate: c.ID, Disposition: "tentative", Shared: "queue pressure", OtherEvidence: "database wait", Reason: "A database slowdown could explain increasing queue pressure.", Question: question}, nil
				}
			}
		}
		return exactAnswer(in), nil
	})
	first := f.receive(webhook("1", "database wait on "+sampleDeploy))
	stop := startWorker(f)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("no initial triage")
	}
	second := f.receive(pager("2", "queue pressure increasing"))
	await(t, func() bool { return bound(f, second) != "" })
	if err := f.a.notifyReceipts(testContext); err != nil {
		t.Fatal(err)
	}
	if len(f.chat.posts) != 1 || !strings.Contains(f.chat.posts[0], question) || !strings.Contains(f.chat.posts[0], "/C1/1|") {
		t.Fatal(f.chat.posts)
	}
	close(release)
	await(t, func() bool { return bound(f, first) != "" })
	if bound(f, first) == bound(f, second) {
		t.Fatal("tentative workers must run independently")
	}
	later := f.receive(reply("3", "2", "U3", "traced queue pressure to "+sampleDeploy))
	await(t, func() bool { return bound(f, later) != "" })
	stop()
	if bound(f, later) != bound(f, first) || len(f.p.runs) != 2 || !strings.Contains(f.p.runs[0].Prompt, question) {
		t.Fatal(f.p.runs, f.p.messages)
	}
}
