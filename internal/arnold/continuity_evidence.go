package arnold

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"
)

type recoveryEvidence interface {
	repoResolver
	CheckRecoveryLauncher(context.Context, Task) error
	CheckRecoveryOwners(context.Context, Task, string, ...*Store) error
	SandboxAbsent(context.Context, Task) (bool, error)
	RecoveryBase(context.Context, Task) (string, string, error)
}

// Match Paddock's absence proof against the original gateway, workspace and
// identity. A failed get, a missing checkout or a partial list proves nothing.
func (p Paddock) SandboxAbsent(ctx context.Context, t Task) (bool, error) {
	sb := t.OpenShell
	if sb == nil || sb.ID == "" || sb.Name == "" {
		return false, errors.New("missing sandbox identity")
	}
	c := sb.Config
	if !filepath.IsAbs(c.Binary) || c.Gateway == "" || c.Workspace == "" {
		return false, errors.New("missing sandbox route")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	seen := map[string]bool{}
	token := ""
	for range 1000 {
		args := []string{"--gateway", c.Gateway, "--workspace", c.Workspace, "sandbox", "list", "--output", "json"}
		if token != "" {
			args = append(args, "--page-token", token)
		}
		cmd := exec.CommandContext(ctx, c.Binary, args...)
		cmd.Env = []string{"NO_COLOR=1"}
		for _, key := range []string{"HOME", "PATH", "TMPDIR"} {
			if val := os.Getenv(key); val != "" {
				cmd.Env = append(cmd.Env, key+"="+val)
			}
		}
		for key, val := range map[string]string{"XDG_CONFIG_HOME": c.ConfigHome, "XDG_STATE_HOME": c.StateHome, "OPENSHELL_LOCAL_TLS_DIR": c.TLSDir} {
			if val != "" {
				cmd.Env = append(cmd.Env, key+"="+val)
			}
		}
		out := &limitedBuffer{limit: 4 << 20, overflow: cancel}
		cmd.Stdout = out
		var page struct {
			Sandboxes *[]struct {
				ID, Name string
				Labels   map[string]string
			} `json:"sandboxes"`
			Next *string `json:"next_page_token"`
		}
		if cmd.Run() != nil || json.Unmarshal(out.Bytes(), &page) != nil || page.Sandboxes == nil || page.Next == nil {
			return false, errors.New("sandbox inventory unavailable")
		}
		for _, item := range *page.Sandboxes {
			if item.ID == "" || item.Name == "" {
				return false, errors.New("incomplete sandbox identity")
			}
			if item.ID == sb.ID || item.Name == sb.Name || item.Labels["paddock.task"] == t.ID {
				return false, nil
			}
		}
		token = *page.Next
		if token == "" {
			return true, nil
		}
		if seen[token] {
			break
		}
		seen[token] = true
	}
	return false, errors.New("incomplete sandbox inventory")
}

var imageDigest = regexp.MustCompile("^sha256:[0-9a-f]{64}$")
var commitID = regexp.MustCompile("^[0-9a-f]{40}$")
var githubName = regexp.MustCompile("^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
var prNumber = regexp.MustCompile("^[1-9][0-9]*$")

// Paddock records guard version 5 and the derived image digest after verifying
// the seeded, root-owned repository and enforcing the investigation sandbox.
func guardedInvestigation(t Task) bool {
	sb := t.OpenShell
	if t.Runtime != "openshell" || !t.Launcher.ReadOnly || sb == nil || !sb.Ready || !sb.Guard || sb.GuardVersion != 5 || !imageDigest.MatchString(sb.Image) {
		return false
	}
	_, digest, named := strings.Cut(sb.Config.Image, "@")
	if !named {
		digest = sb.Config.Image
	}
	return imageDigest.MatchString(digest) && slices.Equal(t.Provenance.Capabilities, []string{"repository.read", "analysis", "github.read"})
}

// Resolve only objects already present in the authenticated physical repo.
func recoveryGit(ctx context.Context, repo string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "git", append([]string{"--no-replace-objects", "-C", repo}, args...)...)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "GIT_NO_LAZY_FETCH=1", "GIT_ALLOW_PROTOCOL=", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull}
	return cmd
}

// cat-file reports a missing object separately from a command failure or a
// non-commit object. Only confirmed absence permits choosing an older commit.
func availableTaskCommits(ctx context.Context, repo string, ids []string) (map[string]bool, error) {
	present := make(map[string]bool)
	var query []string
	for _, id := range ids {
		if id == "" {
			continue
		}
		if !commitID.MatchString(id) {
			return nil, errors.New("invalid recorded task commit")
		}
		query = append(query, id)
	}
	cmd := recoveryGit(ctx, repo, "cat-file", "--batch-check=%(objecttype)")
	cmd.Stdin = strings.NewReader(strings.Join(query, "\n") + "\n")
	out, err := cmd.Output()
	if err != nil {
		return nil, errors.New("cannot inspect recorded task commits")
	}
	types := strings.Split(strings.TrimSuffix(string(out), "\n"), "\n")
	if len(types) != len(query) {
		return nil, errors.New("incomplete task commit inventory")
	}
	for i, id := range query {
		switch types[i] {
		case "commit":
			present[id] = true
		case id + " missing":
		default:
			return nil, errors.New("recorded object is not a task commit")
		}
	}
	return present, nil
}

// A missing sandbox can leave only the original base. Prefer surviving commits
// attributable to this task. Never adopt the repository's current default HEAD.
func retainedRecoveryBase(ctx context.Context, t Task, commits []string) (string, string, error) {
	if !filepath.IsAbs(t.Repo) {
		return "", "", errors.New("original repository unavailable")
	}
	candidates := []string{t.BaseCommit, t.ShippedCommit, t.WorkspaceCommit}
	// A sandbox may have pushed its branch without opening a PR. A cached
	// remote-tracking ref is evidence only for the task's pinned repository.
	local, remote := "refs/heads/"+t.Branch, "refs/remotes/origin/"+t.Branch
	refs, err := recoveryGit(ctx, t.Repo, "for-each-ref", "--format=%(refname) %(objectname)", local, remote).Output()
	if err != nil {
		return "", "", errors.New("cannot inspect retained task branches")
	}
	for line := range strings.SplitSeq(strings.TrimSpace(string(refs)), "\n") {
		ref, head, _ := strings.Cut(line, " ")
		switch ref {
		case local:
			candidates = append(candidates, head)
		case remote:
			url, e := recoveryGit(ctx, t.Repo, "remote", "get-url", "origin").Output()
			source := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(string(url)), ".git"))
			repo := strings.ToLower(t.OpenShell.Repository)
			if e == nil && (source == "https://github.com/"+repo || source == "git@github.com:"+repo || source == "ssh://git@github.com/"+repo) {
				candidates = append(candidates, head)
			}
		}
	}
	present, err := availableTaskCommits(ctx, t.Repo, append(slices.Clone(candidates), commits...))
	if err != nil {
		return "", "", err
	}
	// Paddock lists HEAD first, including merges. Only the first surviving
	// inventory commit represents the newest recoverable part of that snapshot.
	for _, id := range commits {
		if present[id] {
			candidates = append(candidates, id)
			break
		}
	}
	base := ""
	for _, head := range candidates {
		if !present[head] || head == base {
			continue
		}
		if base == "" {
			base = head
			continue
		}
		if err := recoveryGit(ctx, t.Repo, "merge-base", "--is-ancestor", base, head).Run(); err == nil {
			base = head
		} else if err := recoveryGit(ctx, t.Repo, "merge-base", "--is-ancestor", head, base).Run(); err != nil {
			return "", "", errors.New("conflicting retained task branch history")
		}
	}
	if base == "" {
		return "", "", errors.New("no retained task commit available in the original repository")
	}
	return base, "", nil
}

func (p Paddock) RecoveryBase(ctx context.Context, t Task) (string, string, error) {
	var art struct {
		Task    string    `json:"task_id"`
		Branch  string    `json:"branch"`
		Base    string    `json:"base_commit"`
		PRs     *[]string `json:"pull_requests"`
		PRError string    `json:"pull_requests_error"`
		Commits []string  `json:"commit_ids"`
	}
	if t.OpenShell == nil || t.OpenShell.Provider == "" || !githubName.MatchString(t.OpenShell.Repository) || t.Branch != "paddock/"+t.ID || !commitID.MatchString(t.BaseCommit) {
		return "", "", errors.New("unknown repository provenance")
	}
	if err := p.call(ctx, []string{"artifacts", t.ID, "--json"}, &art, 8<<20); err != nil || art.Task != t.ID || art.Branch != t.Branch || art.Base != t.BaseCommit || art.PRs == nil || art.PRError != "" {
		return "", "", errors.New("PR inventory unavailable")
	}
	if len(*art.PRs) == 0 && len(t.PullRequests) == 0 {
		if t.Launcher.ReadOnly && !guardedInvestigation(t) {
			return "", "", errors.New("unverified investigation guard")
		}
		return retainedRecoveryBase(ctx, t, art.Commits)
	}
	if len(*art.PRs) != 1 {
		return "", "", errors.New("no unique published PR head")
	}
	repo := t.OpenShell.Repository
	pr := (*art.PRs)[0]
	number, ok := strings.CutPrefix(pr, "https://github.com/"+repo+"/pull/")
	if !ok || !prNumber.MatchString(number) {
		return "", "", errors.New("unverified PR reference")
	}
	// Never borrow a host user's gh login or Paddock App credentials. A private
	// PR without an authoritative head lookup stays with the operator.
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.github.com/repos/"+repo+"/pulls/"+number, nil)
	if err != nil {
		return "", "", err
	}
	client := http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return "", "", errors.New("PR head lookup unavailable")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", "", errors.New("PR head lookup requires operator access")
	}
	for _, raw := range t.PullRequests {
		var ref struct {
			Repo     string
			Number   int
			HeadRepo string `json:"head_repo"`
			HeadRef  string `json:"head_ref"`
		}
		if json.Unmarshal(raw, &ref) != nil || ref.Repo != repo || ref.HeadRepo != repo || ref.HeadRef != t.Branch || fmt.Sprint(ref.Number) != number {
			return "", "", errors.New("conflicting recorded PR owner")
		}
	}
	head, err := verifiedHead(io.LimitReader(resp.Body, 2<<20), repo, t.Branch, pr)
	return head, pr, err
}
func verifiedHead(r io.Reader, repo, branch, url string) (string, error) {
	type ref struct {
		SHA, Ref string
		Repo     struct {
			Name string `json:"full_name"`
		}
	}
	var pr struct {
		State      string
		URL        string `json:"html_url"`
		Head, Base ref
	}
	if json.NewDecoder(r).Decode(&pr) != nil || pr.State != "open" || pr.URL != url || !strings.EqualFold(pr.Base.Repo.Name, repo) || !strings.EqualFold(pr.Head.Repo.Name, repo) || pr.Head.Ref != branch || !commitID.MatchString(pr.Head.SHA) {
		return "", fmt.Errorf("PR is no longer at the verified repository and branch")
	}
	return pr.Head.SHA, nil
}

// Only identifiers needed to reconcile reservations enter Arnold.
type ownerThread struct {
	Team, Channel, Predecessor string
	ThreadTS                   string `json:"thread_ts"`
	MessageTS                  string `json:"message_ts"`
}
type recoveryOwner struct {
	ID, Repo   string
	Created    string `json:"created_at"`
	OpenShell  *struct{ Repository string }
	Provenance struct {
		External                                       string `json:"external_id"`
		Context                                        ownerThread
		Caller, Requester, Identity, Launcher, Profile string
		Source                                         string `json:"requester_source"`
	}
}

// A registry label alone isn't a Slack admission. Corroborate the other
// owner's immutable launch against Arnold's own database, including the gap
// between a successful external launch and the durable successor switch.
func (s *Store) independentOwner(ctx context.Context, item recoveryOwner, old Task) bool {
	v := item.Provenance
	c := v.Context
	thread, msg := c.ThreadTS, c.MessageTS
	team, ch := c.Team, c.Channel
	key := team + ":" + ch + ":" + thread
	orig := old.Provenance.Context
	if team != orig["team"] || !channelID.MatchString(ch) || !slackTimestamp.MatchString(thread) || !slackTimestamp.MatchString(msg) || ch == orig["channel"] && thread == orig["thread_ts"] || v.Caller != old.Provenance.Caller || v.Source != "arnold-slack" || v.Requester == "" || v.Identity == "" {
		return false
	}
	profile := v.Launcher
	if profile == "" {
		profile = v.Profile
	}
	if profile == "" {
		return false
	}
	parent := c.Predecessor
	origin := v.External == Hash(team+":"+ch+":"+msg)
	recovery := parent != "" && parent != old.ID && v.External == recoveryLaunchID(key, parent)
	if !origin && !recovery {
		return false
	}
	var proven bool
	err := s.db.QueryRowContext(ctx, `SELECT NOT EXISTS(SELECT 1 FROM thread_tasks WHERE task=? AND key!=?)
 AND NOT EXISTS(SELECT 1 FROM receipts WHERE task=? AND key!=?)
 AND NOT EXISTS(SELECT 1 FROM observations WHERE task LIKE 'uncertain:%' AND status=?)
 AND (EXISTS(SELECT 1 FROM receipts r JOIN thread_tasks b ON b.key=r.key AND b.task=r.task
 WHERE ? AND r.key=? AND r.task=? AND r.id=? AND r.phase IN ('accepted','done') AND b.actor=? AND b.identity=? AND b.profile=?)
 OR EXISTS(SELECT 1 FROM continuity h JOIN thread_tasks b ON b.key=h.key AND b.task=h.predecessor
 WHERE ? AND h.key=? AND h.predecessor=? AND b.actor=? AND b.identity=? AND ?=CASE WHEN
 json_extract(h.plan,'$.CountOnly')=1 OR EXISTS(SELECT 1 FROM count_continuations WHERE task=h.successor) THEN 'investigation' ELSE b.profile END
 AND (h.successor=? OR (h.successor IS NULL AND json_extract(h.plan,'$.ExternalID')=?
 AND EXISTS(SELECT 1 FROM receipts r WHERE r.id=h.receipt AND r.key=h.key AND r.phase='pending' AND json_extract(r.payload,'$.prepared.target.task')=h.predecessor)))))`,
		item.ID, key, item.ID, key, item.ID, origin, key, item.ID, v.External, v.Requester, v.Identity, profile, recovery, key, parent, v.Requester, v.Identity, profile, item.ID, v.External).Scan(&proven)
	return err == nil && proven
}

// Without Arnold's ledger, keep potential other owners unresolved.
func (p Paddock) CheckRecoveryOwners(ctx context.Context, t Task, external string, ledger ...*Store) error {
	if len(ledger) > 1 {
		return errors.New("ambiguous ownership ledger")
	}
	var store *Store
	if len(ledger) == 1 {
		store = ledger[0]
	}
	var rows *[]recoveryOwner
	if err := p.call(ctx, []string{"tasks", "--json"}, &rows, 16<<20); err != nil || rows == nil {
		return errors.New("owner inventory incomplete")
	}
	created, err := time.Parse(time.RFC3339Nano, t.CreatedAt)
	if err != nil {
		return errors.New("unknown predecessor creation time")
	}
	// Only an Arnold reservation can select a narrower launcher for this
	// predecessor. A registry task that merely names it remains a conflict.
	expectedLauncher := t.Provenance.Launcher
	if store != nil {
		var scoped bool
		err := store.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM continuity h WHERE h.predecessor=? AND
		 ((h.successor IS NULL AND json_extract(h.plan,'$.CountOnly')=1 AND json_extract(h.plan,'$.ExternalID')=?)
		  OR EXISTS(SELECT 1 FROM count_continuations WHERE task=h.successor)))`, t.ID, external).Scan(&scoped)
		if err != nil {
			return err
		}
		if scoped {
			expectedLauncher = countLauncher
		}
	}
	found, reserved := false, ""
	o := t.Provenance
	for _, item := range *rows {
		if item.ID == t.ID {
			found = true
			continue
		}
		if item.ID == "" || item.Repo == "" {
			return errors.New("unknown task ownership")
		}
		v := item.Provenance
		c := v.Context
		same := item.Repo == t.Repo || item.OpenShell != nil && t.OpenShell != nil && strings.EqualFold(item.OpenShell.Repository, t.OpenShell.Repository)
		if c.Predecessor == t.ID || v.External == external {
			if reserved != "" || !same || v.External != external || c.Predecessor != t.ID || v.Source != "arnold-slack" || v.Requester != o.Requester || v.Caller != o.Caller || v.Identity != o.Identity || v.Launcher != expectedLauncher || c.Team != o.Context["team"] || c.Channel != o.Context["channel"] || c.ThreadTS != o.Context["thread_ts"] || c.MessageTS != o.Context["message_ts"] {
				return errors.New("conflicting successor reservation")
			}
			reserved = item.ID
			continue
		}
		if !same {
			continue
		}
		stamp, err := time.Parse(time.RFC3339Nano, item.Created)
		if err != nil {
			return errors.New("unknown task age")
		}
		if stamp.Before(created) {
			continue
		}
		if store != nil && store.independentOwner(ctx, item, t) {
			continue
		}
		return errors.New("another possible repository owner exists")
	}
	if !found {
		return errors.New("incomplete owner inventory")
	}
	if store != nil {
		var installed string
		if err := store.db.QueryRowContext(ctx, "SELECT COALESCE((SELECT successor FROM continuity WHERE predecessor=?),'')", t.ID).Scan(&installed); err != nil {
			return err
		}
		if installed != "" && installed != reserved {
			return errors.New("installed successor missing or conflicting")
		}
	}
	return nil
}

func (p Paddock) CheckRecoveryLauncher(ctx context.Context, t Task) error {
	return p.checkLauncher(ctx, t, t.Provenance.Launcher, t.Launcher.ReadOnly)
}

func (p Paddock) CheckCountLauncher(ctx context.Context, old Task) error {
	return p.checkLauncher(ctx, old, countLauncher, true)
}

func (p Paddock) checkLauncher(ctx context.Context, t Task, profile string, readOnly bool) error {
	var launcher struct {
		Runtime, Model string
		ReadOnly       bool           `json:"read_only"`
		OpenShell      *sandboxConfig `json:"openshell"`
	}
	if err := p.call(ctx, []string{"launcher", "show", profile, "--json"}, &launcher, 1<<20); err != nil {
		return err
	}
	if launcher.Runtime != "openshell" || launcher.ReadOnly != readOnly || launcher.Model != t.Launcher.Model {
		return errors.New("launcher changed")
	}
	if launcher.OpenShell == nil {
		launcher.OpenShell = &sandboxConfig{}
		if err := p.call(ctx, []string{"runtime", "show"}, launcher.OpenShell, 1<<20); err != nil {
			return err
		}
	}
	if t.OpenShell == nil || !reflect.DeepEqual(*launcher.OpenShell, t.OpenShell.Config) {
		return errors.New("pinned runtime changed")
	}
	return nil
}
