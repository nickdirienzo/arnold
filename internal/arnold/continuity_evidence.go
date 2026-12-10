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
	CheckRecoveryOwners(context.Context, Task, string) error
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

func (p Paddock) RecoveryBase(ctx context.Context, t Task) (string, string, error) {
	var art struct {
		Task           string    `json:"task_id"`
		Branch         string    `json:"branch"`
		Base           string    `json:"base_commit"`
		PRs            *[]string `json:"pull_requests"`
		PRError        string    `json:"pull_requests_error"`
		Commits        []string  `json:"commit_ids"`
		Untracked      []string  `json:"untracked_files"`
		Patch          string    `json:"patch"`
		PatchError     string    `json:"patch_error"`
		Available      *bool     `json:"workspace_available"`
		WorkspaceError string    `json:"workspace_error"`
	}
	if t.OpenShell == nil || t.OpenShell.Provider == "" || !githubName.MatchString(t.OpenShell.Repository) || t.Branch != "paddock/"+t.ID || !commitID.MatchString(t.BaseCommit) {
		return "", "", errors.New("unknown repository provenance")
	}
	if err := p.call(ctx, []string{"artifacts", t.ID, "--json"}, &art, 8<<20); err != nil || art.Task != t.ID || art.Branch != t.Branch || art.Base != t.BaseCommit || art.PRs == nil || art.PRError != "" {
		return "", "", errors.New("PR inventory unavailable")
	}
	if len(*art.PRs) == 0 && len(t.PullRequests) == 0 && t.Launcher.ReadOnly {
		// A missing sandbox yields empty artifact arrays even if it contained
		// work. Use the verified guard as evidence about the repository only.
		if !guardedInvestigation(t) || (t.WorkspaceCommit != "" && t.WorkspaceCommit != t.BaseCommit) || (t.ShippedCommit != "" && t.ShippedCommit != t.BaseCommit) {
			return "", "", errors.New("unverified read-only checkout or evidence of unpublished work")
		}
		if art.Available == nil || (*art.Available && art.WorkspaceError != "") || art.Commits == nil || art.Untracked == nil || len(art.Commits) != 0 || len(art.Untracked) != 0 || art.Patch != "" || art.PatchError != "" {
			return "", "", errors.New("unexpected read-only repository artifacts")
		}
		if !filepath.IsAbs(t.Repo) {
			return "", "", errors.New("missing original repository path")
		}
		cmd := exec.CommandContext(ctx, "git", "--no-replace-objects", "-C", t.Repo, "cat-file", "-t", t.BaseCommit)
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "GIT_NO_LAZY_FETCH=1", "GIT_ALLOW_PROTOCOL=", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull}
		if out, err := cmd.Output(); err != nil || strings.TrimSpace(string(out)) != "commit" {
			return "", "", errors.New("pinned investigation commit unavailable in original repository")
		}
		return t.BaseCommit, "", nil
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

// Paddock has no scoped successor lookup. Decode only registry identifiers,
// never send task lists, prompts or other investigations to Slack or a model.
// Any plausible competing task requires an explicit operator decision.
func (p Paddock) CheckRecoveryOwners(ctx context.Context, t Task, external string) error {
	var rows *[]struct {
		ID, Repo   string
		Created    string `json:"created_at"`
		OpenShell  *struct{ Repository string }
		Provenance struct {
			External  string `json:"external_id"`
			Context   struct{ Predecessor string }
			Caller    string
			Requester string
			Source    string `json:"requester_source"`
		}
	}
	if err := p.call(ctx, []string{"tasks", "--json"}, &rows, 16<<20); err != nil || rows == nil {
		return errors.New("owner inventory incomplete")
	}
	created, err := time.Parse(time.RFC3339Nano, t.CreatedAt)
	if err != nil {
		return errors.New("unknown predecessor creation time")
	}
	found := false
	for _, item := range *rows {
		if item.ID == t.ID {
			found = true
			continue
		}
		if item.Repo == "" || item.ID == "" {
			return errors.New("unknown task ownership")
		}
		if item.Repo != t.Repo && (item.OpenShell == nil || !strings.EqualFold(item.OpenShell.Repository, t.OpenShell.Repository)) {
			continue
		}
		stamp, err := time.Parse(time.RFC3339Nano, item.Created)
		if err != nil {
			return errors.New("unknown task age")
		}
		if stamp.Before(created) {
			continue
		}
		v := item.Provenance
		if v.External == external && v.Context.Predecessor == t.ID && v.Caller == t.Provenance.Caller && v.Requester == t.Provenance.Requester && v.Source == "arnold-slack" {
			continue
		}
		return errors.New("another possible repository owner exists")
	}
	if !found {
		return errors.New("incomplete owner inventory")
	}
	return nil
}

func (p Paddock) CheckRecoveryLauncher(ctx context.Context, t Task) error {
	var launcher struct {
		Runtime, Model string
		ReadOnly       bool           `json:"read_only"`
		OpenShell      *sandboxConfig `json:"openshell"`
	}
	if err := p.call(ctx, []string{"launcher", "show", t.Provenance.Launcher, "--json"}, &launcher, 1<<20); err != nil {
		return err
	}
	if launcher.Runtime != "openshell" || launcher.ReadOnly != t.Launcher.ReadOnly || launcher.Model != t.Launcher.Model {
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
