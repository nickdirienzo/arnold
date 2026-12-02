package arnold

import (
	"errors"
	"testing"
)

func TestHumanAllowlistIntake(t *testing.T) {
	for _, mode := range []string{"mention", "subscription", "human-trigger", "active-human", "active-bot"} {
		t.Run(mode, func(t *testing.T) {
			f := newFixture(t)
			if mode == "subscription" {
				r := f.a.Config.Channels["C1"]
				r.AutoSubscribe = true
				f.a.Config.Channels["C1"] = r
			}
			if mode == "human-trigger" {
				f.a.Config.Triggers = append(f.a.Config.Triggers, Trigger{ID: "human", Channel: "C1", UserID: "U3", Contains: "alert"})
			}
			if mode == "active-human" || mode == "active-bot" {
				root := incoming("1")
				if mode == "active-bot" {
					root.Event.User = ""
					root.Event.BotID = "B2"
					root.Event.Text = "500"
				}
				f.receive(root)
				if err := f.a.Drain(testContext); err != nil {
					t.Fatal(err)
				}
			}
			beforeRuns, beforeMessages, beforeReactions := len(f.p.runs), len(f.p.messages), len(f.chat.reactions)
			e := incoming("2")
			e.Event.User = "U3"
			if mode == "subscription" {
				e.Event.Text = "hello"
			}
			if mode == "human-trigger" {
				e.Event.Text = "alert"
			}
			if mode == "active-human" || mode == "active-bot" {
				e.Event.ThreadTS = "1"
				e.Event.Text = "continue"
			}
			id, err := f.a.Receive(e)
			if err != nil || id != "" {
				t.Fatalf("unauthorized intake: %q %v", id, err)
			}
			if err := f.a.Drain(testContext); err != nil {
				t.Fatal(err)
			}
			if len(f.p.runs) != beforeRuns || len(f.p.messages) != beforeMessages || len(f.chat.reactions) != beforeReactions || len(f.chat.posts) != 0 {
				t.Fatal("unauthorized event caused side effects")
			}
		})
	}
}

func TestAllowedHumanAndBotRoutes(t *testing.T) {
	f := newFixture(t)
	f.receive(incoming("1"))
	bot := incoming("2")
	bot.Event.User = ""
	bot.Event.BotID = "B2"
	bot.Event.Text = "500"
	f.receive(bot)
	if err := f.a.Drain(testContext); err != nil {
		t.Fatal(err)
	}
	if len(f.p.runs) != 2 || f.p.runs[0].Identity != "engineer-a" || f.p.runs[1].Identity != "automation" {
		t.Fatalf("unexpected routes: %+v", f.p.runs)
	}
}

func TestRevokedPendingHumanDelivery(t *testing.T) {
	for _, retry := range []bool{false, true} {
		t.Run(map[bool]string{false: "before dispatch", true: "prepared retry"}[retry], func(t *testing.T) {
			f := newFixture(t)
			f.receive(incoming("1"))
			if retry {
				f.p.runErr = errors.New("unavailable")
				if err := f.a.Drain(testContext); err != nil {
					t.Fatal(err)
				}
				f.p.runErr = nil
			}
			delete(f.a.Config.Users, "U1")
			f.restart()
			posts, reactions := len(f.chat.posts), len(f.chat.reactions)
			if err := f.a.Drain(testContext); err != nil {
				t.Fatal(err)
			}
			pending, err := f.a.Store.Pending()
			if err != nil || len(pending) != 0 {
				t.Fatalf("pending: %v %v", pending, err)
			}
			active, err := f.a.Store.Active("T1:C1:1")
			if err != nil || active {
				t.Fatalf("active: %v %v", active, err)
			}
			if len(f.p.runs) != 0 || len(f.p.messages) != 0 || len(f.chat.posts) != posts {
				t.Fatal("revoked request dispatched or posted")
			}
			if !retry && len(f.chat.reactions) != reactions {
				t.Fatal("revoked request reacted")
			}
		})
	}
}

func TestRevokedPendingFollowup(t *testing.T) {
	f := newFixture(t)
	f.receive(incoming("1"))
	f.drain()
	f.p.messageStatus = "pending"
	f.receive(followup("2", "U1", "continue"))
	f.drain()
	if len(f.p.messages) != 1 {
		t.Fatal("followup was not attempted")
	}
	delete(f.a.Config.Users, "U1")
	f.restart()
	f.p.messageStatus = "delivered"
	f.drain()
	if len(f.p.messages) != 1 {
		t.Fatal("revoked followup retried")
	}
	pending, err := f.a.Store.Pending()
	if err != nil || len(pending) != 0 {
		t.Fatalf("pending: %v %v", pending, err)
	}
}

func TestAllowedHumanTriggerAndRevocation(t *testing.T) {
	f := newFixture(t)
	f.a.Config.Triggers = append(f.a.Config.Triggers, Trigger{ID: "human", Channel: "C1", UserID: "U1", Contains: "alert"})
	e := incoming("1")
	e.Event.Text = "alert"
	f.receive(e)
	f.drain()
	if len(f.p.runs) != 1 || f.p.runs[0].Actor != "automation:human" {
		t.Fatalf("human trigger: %+v", f.p.runs)
	}
	e.Event.TS = "2"
	f.receive(e)
	delete(f.a.Config.Users, "U1")
	f.drain()
	if len(f.p.runs) != 1 {
		t.Fatal("revoked human trigger dispatched")
	}
}
