package arnold

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"
)

type Actor struct {
	Identity        string `json:"identity"`
	Profile         string `json:"profile"`
	RecipientUserID string `json:"recipientUserId,omitempty"`
}
type Route struct {
	Repo              string `json:"repo"`
	AutoSubscribe     bool   `json:"autoSubscribe,omitempty"`
	AutoSubscribeBots bool   `json:"autoSubscribeBots,omitempty"`
}
type Trigger struct {
	RecurringAlerts bool   `json:"recurringAlerts,omitempty"`
	ID              string `json:"id"`
	Channel         string `json:"channel"`
	BotID           string `json:"botId,omitempty"`
	UserID          string `json:"userId,omitempty"`
	Contains        string `json:"contains,omitempty"`
}
type Config struct {
	Continuity      map[string]OwnerDecision `json:"continuity,omitempty"`
	TeamID          string                   `json:"teamId"`
	DefaultRepo     string                   `json:"defaultRepo,omitempty"`
	RequireMention  bool                     `json:"requireMention,omitempty"`
	Channels        map[string]Route         `json:"channels"`
	Users           map[string]Actor         `json:"users"`
	Automation      *Actor                   `json:"automation,omitempty"`
	Triggers        []Trigger                `json:"triggers"`
	Agent           string                   `json:"agent,omitempty"`
	IdleTTL         string                   `json:"idleTtl,omitempty"`
	AccessApprovers []string                 `json:"accessApprovers,omitempty"`
}

var channelID = regexp.MustCompile(`^[CG][A-Z0-9]+$`)
var userID = regexp.MustCompile(`^[UW][A-Z0-9]+$`)

func (c Config) ChannelRoute(channel string) Route {
	if route, ok := c.Channels[channel]; ok {
		return route
	}
	if !channelID.MatchString(channel) {
		return Route{}
	}
	return Route{Repo: c.DefaultRepo}
}

func LoadConfig(path string) (Config, error) {
	var c Config
	b, e := os.ReadFile(path)
	if e != nil {
		return c, e
	}
	if e = json.Unmarshal(b, &c); e != nil {
		return c, e
	}
	return c, c.Validate()
}
func (c Config) AgentName() string {
	if c.Agent == "" {
		return "codex"
	}
	return c.Agent
}
func (c Config) TaskIdleTTL() (string, error) {
	value := c.IdleTTL
	if value == "" {
		value = "30m"
	}
	return normalizeIdleTTL(value)
}
func normalizeIdleTTL(value string) (string, error) {
	if value == "" {
		return "", nil
	}
	duration, err := time.ParseDuration(value)
	if err != nil || duration <= 0 {
		return "", fmt.Errorf("idleTtl must be a positive Go duration, e.g. 30m; defaults to 30m")
	}
	return duration.String(), nil
}
func (c Config) Validate() error {
	fail := func(s string) error { return fmt.Errorf("configuration: %s", s) }
	if c.TeamID == "" || c.Channels == nil || c.Users == nil {
		return fail("teamId, channels and users are required")
	}
	if c.AgentName() != "codex" && c.AgentName() != "claude" {
		return fail("agent must be codex or claude")
	}
	if _, err := normalizeIdleTTL(c.IdleTTL); err != nil {
		return fail(err.Error())
	}
	approvers := map[string]bool{}
	for _, id := range c.AccessApprovers {
		if !userID.MatchString(id) || approvers[id] {
			return fail("accessApprovers must contain unique Slack member IDs")
		}
		approvers[id] = true
	}
	if len(c.Triggers) > 0 && c.Automation == nil {
		return fail("configured triggers require an automation identity")
	}
	for id, r := range c.Channels {
		if !channelID.MatchString(id) || r.Repo == "" {
			return fail("channels require Slack IDs and a repository")
		}
		if r.AutoSubscribeBots && (!r.AutoSubscribe || c.Automation == nil) {
			return fail("autoSubscribeBots requires autoSubscribe and an automation identity")
		}
	}
	actors := []Actor{}
	for _, a := range c.Users {
		actors = append(actors, a)
	}
	if c.Automation != nil {
		actors = append(actors, *c.Automation)
		if c.Automation.RecipientUserID != "" && !userID.MatchString(c.Automation.RecipientUserID) {
			return fail("automation recipientUserId must be a Slack member ID")
		}
	}
	for _, a := range actors {
		if a.Identity == "" || (a.Profile != "investigation" && a.Profile != "implementation") {
			return fail("each identity needs an allowed profile")
		}
	}
	seen := map[string]bool{}
	for _, t := range c.Triggers {
		if t.ID == "" || seen[t.ID] || c.Channels[t.Channel].Repo == "" || (t.BotID == "") == (t.UserID == "") || (strings.TrimSpace(t.Contains) == "" && (t.UserID != "" || t.Contains != "")) {
			return fail("triggers need unique IDs, configured channels and one source; human sources require nonempty contains, bot sources may omit it")
		}
		if t.RecurringAlerts && t.BotID == "" {
			return fail("recurringAlerts requires an exact bot source")
		}
		seen[t.ID] = true
	}
	return nil
}

// Display fields from the unmodified Slack message. Interactive values, private
// file URLs and message metadata are never passed to the routing model.
// Slack uses a string for rich-text leaves and a text object for buttons.
type slackDisplayText string

func (s *slackDisplayText) UnmarshalJSON(b []byte) error {
	var value string
	if len(b) > 0 && b[0] == '{' {
		var item struct {
			Text string `json:"text"`
		}
		if err := json.Unmarshal(b, &item); err != nil {
			return err
		}
		value = item.Text
	} else if err := json.Unmarshal(b, &value); err != nil {
		return err
	}
	*s = slackDisplayText(value)
	return nil
}

type AlertText struct {
	Text     slackDisplayText `json:"text"`
	Type     string           `json:"type"`
	Elements []AlertText      `json:"elements,omitempty"`
}
type AlertBlock struct {
	Text     *AlertText  `json:"text,omitempty"`
	Fields   []AlertText `json:"fields,omitempty"`
	Elements []AlertText `json:"elements,omitempty"`
}
type AlertAttachment struct {
	Title    string `json:"title,omitempty"`
	Text     string `json:"text,omitempty"`
	Fallback string `json:"fallback,omitempty"`
	Pretext  string `json:"pretext,omitempty"`
	Fields   []struct {
		Title string `json:"title"`
		Value string `json:"value"`
	} `json:"fields,omitempty"`
	Blocks []AlertBlock `json:"blocks,omitempty"`
}
type Event struct {
	Blocks      []AlertBlock      `json:"blocks,omitempty"`
	Attachments []AlertAttachment `json:"attachments,omitempty"`
	Type        string            `json:"type"`
	Channel     string            `json:"channel"`
	TS          string            `json:"ts"`
	ThreadTS    string            `json:"thread_ts,omitempty"`
	User        string            `json:"user,omitempty"`
	Text        string            `json:"text,omitempty"`
	BotID       string            `json:"bot_id,omitempty"`
	AppID       string            `json:"app_id,omitempty"`
	Subtype     string            `json:"subtype,omitempty"`
	Hidden      bool              `json:"hidden,omitempty"`
	Files       []SlackFile       `json:"files,omitempty"`
}
type Envelope struct {
	TeamID string `json:"team_id"`
	Event  Event  `json:"event"`
}
type Binding struct {
	Key      string `json:"key"`
	Task     string `json:"task"`
	Actor    string `json:"actor"`
	Identity string `json:"identity"`
	Profile  string `json:"profile"`
}
type Prepared struct {
	Recovery     *recoveryCheckpoint `json:"recovery,omitempty"`
	PhysicalRepo string              `json:"physicalRepo,omitempty"`
	Images       []InputImage        `json:"images,omitempty"`
	Prompt       string              `json:"prompt"`
	Previous     *Binding            `json:"previous"`
	Target       *Binding            `json:"target"`
	Identity     string              `json:"identity"`
	Profile      string              `json:"profile"`
	Agent        string              `json:"agent"`
	AfterTurn    string              `json:"afterTurn"`
	Repo         string              `json:"repo"`
	IdleTTL      string              `json:"idleTtl,omitempty"`
}
type Payload struct {
	Correction    bool             `json:"correction,omitempty"`
	RouteScope    string           `json:"routeScope,omitempty"`
	TriageAlert   bool             `json:"triageAlert,omitempty"`
	HandoffTarget string           `json:"handoffTarget,omitempty"`
	FindingTask   string           `json:"findingTask,omitempty"`
	Finding       string           `json:"finding,omitempty"`
	Decision      *triageDecision  `json:"decision,omitempty"`
	Alert         *alertOccurrence `json:"alert,omitempty"`
	Event         Event            `json:"event"`
	Actor         string           `json:"actor"`
	Prepared      *Prepared        `json:"prepared,omitempty"`
}
type Receipt struct {
	RequirePermalink, Tentative             bool
	ID, Key, Phase, Task, Notice, AlertRoot string
	Payload                                 *Payload
}
type Reaction struct{ ID, Channel, TS, Task, AfterTurn, State, Key string }

// IdleCheckpoint is the subset of Paddock's idle state used to recognize
// a resumable process expiry in show --json.
type IdleCheckpoint struct {
	Generation     int    `json:"generation"`
	Phase          string `json:"phase"`
	DrainConfirmed bool   `json:"drain_confirmed"`
	PaneClosed     bool   `json:"pane_closed"`
}
type sandboxConfig struct {
	WatchAuthors []string `json:"watch_authors"`
	Account      string   `json:"codex_account_id"`
	Image        string   `json:"image"`
	Policy       string   `json:"policy"`
	Memory       string   `json:"memory"`
	CPU          string   `json:"cpu"`

	Binary     string            `json:"binary"`
	ConfigHome string            `json:"config_home"`
	StateHome  string            `json:"state_home"`
	TLSDir     string            `json:"tls_dir"`
	Gateway    string            `json:"gateway"`
	Workspace  string            `json:"workspace"`
	Providers  map[string]string `json:"agent_providers"`
}
type modelSandbox struct {
	Repository   string          `json:"repository"`
	Identity     json.RawMessage `json:"identity"`
	ID           string          `json:"id"`
	Name         string          `json:"name"`
	Ready        bool            `json:"ready"`
	Config       sandboxConfig   `json:"config"`
	Image        string          `json:"image"`
	Guard        bool            `json:"read_only_guard"`
	GuardVersion int             `json:"read_only_guard_version"`
	Provider     string          `json:"provider"`
}
type Task struct {
	CreatedAt    string            `json:"created_at"`
	BaseCommit   string            `json:"base_commit"`
	Branch       string            `json:"branch"`
	PullRequests []json.RawMessage `json:"pull_requests"`
	Launcher     struct {
		Model    string `json:"model"`
		ReadOnly bool   `json:"read_only"`
	} `json:"launcher"`
	OpenShell          *modelSandbox   `json:"openshell,omitempty"`
	Repo               string          `json:"repo"`
	Prompt             string          `json:"prompt"`
	Idle               *IdleCheckpoint `json:"idle,omitempty"`
	WorkspaceRemovedAt string          `json:"workspace_removed_at,omitempty"`
	WorkspaceCommit    string          `json:"workspace_commit,omitempty"`
	ShippedCommit      string          `json:"shipped_commit,omitempty"`
	Archive            struct {
		Phase string `json:"phase"`
	} `json:"archive,omitempty"`
	ID         string `json:"id"`
	Runtime    string `json:"runtime"`
	Status     string `json:"status"`
	Blocked    bool   `json:"blocked"`
	IdleTTL    string `json:"idle_ttl,omitempty"`
	Provenance struct {
		Identity        string            `json:"identity"`
		Launcher        string            `json:"launcher,omitempty"`
		Profile         string            `json:"profile"`
		Requester       string            `json:"requester"`
		RequesterSource string            `json:"requester_source"`
		ExternalID      string            `json:"external_id"`
		Context         map[string]string `json:"context"`
		Capabilities    []string          `json:"capabilities"`
		Caller          string            `json:"caller"`
		GitHubActor     string            `json:"github_actor"`
	} `json:"provenance"`
	Session struct {
		TrustProject   bool   `json:"trust_project"`
		Generation     int    `json:"generation,omitempty"`
		Agent          string `json:"agent"`
		ConversationID string `json:"conversation_id"`
	} `json:"session"`
	Terminal struct {
		State string `json:"state"`
	} `json:"terminal"`
	LastTurn struct {
		ID    string `json:"id"`
		State string `json:"state"`
	} `json:"last_turn"`
}
type OutputEvent struct {
	ID     string `json:"id"`
	Type   string `json:"type"`
	TurnID string `json:"turn_id"`
	Phase  string `json:"phase,omitempty"`
	Text   string `json:"text,omitempty"`
	Part   int    `json:"part,omitempty"`
	Parts  int    `json:"parts,omitempty"`
	State  string `json:"state,omitempty"`
}
type OutputPage struct {
	TaskID     string        `json:"task_id"`
	Events     []OutputEvent `json:"events"`
	NextCursor string        `json:"next_cursor"`
	HasMore    bool          `json:"has_more"`
}
type RunOptions struct {
	Base                                                      string
	Images                                                    []InputImage
	Prompt, Repo, Actor, Identity, Profile, Agent, ExternalID string
	IdleTTL                                                   string
	Context                                                   map[string]string
}

// InputImage bytes are frozen with the pending request and removed on delivery.
type InputImage struct {
	FileID string `json:"fileId"`
	Name   string `json:"name"`
	Data   []byte `json:"data"`
}

type SlackFile struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	MIMEType   string `json:"mimetype"`
	URLPrivate string `json:"url_private,omitempty"`
	Size       int64  `json:"size,omitempty"`
	External   bool   `json:"is_external,omitempty"`
	Mode       string `json:"mode,omitempty"`
}

type ThreadContext struct {
	Text  string
	Files []SlackFile
}

type ImageChat interface {
	ContextWithFiles(context.Context, string, string, string) (ThreadContext, error)
	DownloadImage(context.Context, SlackFile) (InputImage, error)
}

type ImagePaddock interface {
	MessageWithImages(context.Context, string, string, string, []InputImage) (MessageReceipt, error)
}
type MessageReceipt struct {
	Error      string `json:"error"`
	TaskID     string `json:"task_id"`
	ExternalID string `json:"external_id"`
	Status     string `json:"status"`
}
type TaskRef struct{ Key, Task string }
type Stream struct {
	TS         string `json:"ts,omitempty"`
	Started    int64  `json:"started,omitempty"`
	Characters int    `json:"characters,omitempty"`
	Tasks      int    `json:"tasks,omitempty"`
	Finished   bool   `json:"finished"`
}
type StreamRef struct {
	Turn string
	Stream
}
type Recipient struct{ TeamID, UserID string }
type StreamEvent struct {
	Task, Channel, ThreadTS, Text string
	Event                         OutputEvent
	Chunk                         int
	Recipient                     Recipient
}

type PaddockClient interface {
	Check(context.Context, Config) error
	Run(context.Context, RunOptions) (Task, error)
	Show(context.Context, string) (Task, error)
	Message(context.Context, string, string, string) (MessageReceipt, error)
	Output(context.Context, string, string) (OutputPage, error)
}
type Chat interface {
	Permalink(context.Context, string, string) (string, error)
	Context(context.Context, string, string, string) (string, error)
	Post(context.Context, string, string, string, string) error
	Reaction(context.Context, string, string, bool) error
	StreamEvent(context.Context, StreamEvent, *Store) error
	StreamStatus(context.Context, string, string, string, *Store) error
}

func Hash(s string) string  { h := sha256.Sum256([]byte(s)); return hex.EncodeToString(h[:]) }
func jsonHash(v any) string { b, _ := json.Marshal(v); return Hash(string(b)) }
