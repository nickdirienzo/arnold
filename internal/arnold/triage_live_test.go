package arnold

import (
	"os"
	"strings"
	"testing"
)

// Explicit opt-in. Only synthetic alert data goes on stdin. The existing
// task supplies the authenticated sandbox coordinates and model selection.
func TestLiveSyntheticTriage(t *testing.T) {
	id := os.Getenv("ARNOLD_TRIAGE_LIVE_TASK")
	if id == "" {
		t.Skip("requires an explicitly selected running Arnold Claude investigation")
	}
	p := Paddock{Binary: os.Getenv("ARNOLD_PADDOCK_TEST_BIN")}
	task, err := p.Show(testContext, id)
	if err != nil || task.ID != id || task.Status != "running" || task.Session.Agent != "claude" || task.Provenance.RequesterSource != "arnold-slack" || task.OpenShell == nil || !task.OpenShell.Ready {
		t.Fatal("selected investigation unavailable")
	}
	for _, tc := range []struct{ disposition, incoming, original string }{
		{"related", vaultRenewals, vaultCheckout},
		{"tentative", ledgerQueue, ledgerReads},
	} {
		t.Run(tc.disposition, func(t *testing.T) {
			c := triageCandidate{ID: "invented-a", Original: tc.original}
			in := triageInput{runtime: &inferenceWorker{task.ID, task.Launcher.Model, *task.OpenShell}, Occurrence: tc.incoming, Candidates: []triageCandidate{c}}
			a, err := p.Classify(testContext, in)
			if err != nil {
				t.Fatal(err)
			}
			if a.Candidate != c.ID || a.Disposition != tc.disposition || !validQuote(a.Shared, in.Occurrence) || !validQuote(a.OtherEvidence, c.Original) || !validExplanation(a.Reason, 300) {
				t.Fatalf("unexpected model assessment: %+v", a)
			}
			if a.Disposition == "tentative" && (!validExplanation(a.Question, 250) || !strings.HasSuffix(a.Question, "?")) {
				t.Fatalf("missing independent question: %+v", a)
			}
			t.Logf("live synthetic assessment: %+v", a)
		})
	}
}
