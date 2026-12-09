# Arnold

Arnold is a Slack-native engineering assistant, named after Jurassic Park's chief engineer Ray Arnold. It runs as a single Go binary on a local orchestration host and delegates engineering work to Paddock/OpenShell.

A mention starts a conversation in a Slack thread. Channels can also opt into automatic conversations for every new top-level human message. Later messages continue the thread without another mention. Arnold maps authenticated Slack users to configured Paddock identities, forwards work through the public CLI, and relays public progress and answers using Slack's expandable assistant thinking block. It adds 👀 while a request is awaiting its response.

Paddock owns durable tasks, native agent conversations, identities, worktrees and execution. OpenShell provides isolation. Rex provides independent interactive terminal access. Arnold handles Slack communication and receipts. It requests alert classification from an isolated Claude runtime in OpenShell.

## Build or install

Development requires Go 1.27.2 or newer:

```sh
go install github.com/nickdirienzo/arnold/cmd/arnold@latest
```

Or build from a checkout:

```sh
make build
./bin/arnold version
```

`make build` sets `CGO_ENABLED=0` and produces a standalone executable with pure-Go SQLite support. Node.js, npm, a C compiler and a separate database service are not needed at runtime. Paddock and its configured OpenShell runtime must be installed separately.

## Configure

```sh
cp config/example.json config/local.json
cp .env.example .env
chmod 600 .env config/local.json
```

Set the workspace ID, default repository, channel overrides, Slack user IDs and named Paddock identities in the local configuration. Set tokens and optional absolute paths in `.env`. Existing process environment variables take precedence over `.env` values.

Create/install the Slack app using `slack-app-manifest.json`, enable Socket Mode and create an app-level token with `connections:write`. The bot needs the manifest's scopes, including `reactions:write`. Reinstall the app after adding scopes, update the local bot token if it changes, and invite the bot to channels where it should respond. Verify it can read thread context using `conversations.replies`.

The top-level `agent` selects `claude` or `codex`; the example uses Claude, and configurations that omit the field retain Codex. Paddock must have the corresponding OpenShell provider configured. Arnold does not create GitHub Apps, retrieve private keys, or configure model credentials.

Arnold's `profile` configuration field selects Paddock's named launcher through `--launcher`. Keep the `implementation` and `investigation` launchers on OpenShell, with `investigation` configured as read-only; Arnold checks these settings at startup. Existing tasks with legacy `provenance.profile` remain resumable. A dispatch retry that encounters a legacy profile/launcher conflict inspects the existing task, then retries the same external ID and TTL without adding launcher provenance to that task.

New Arnold tasks use a 30-minute idle TTL for both Claude and Codex. Top-level `idleTtl` defaults to `"30m"` when omitted or empty; an explicit positive Go duration overrides it. Zero, negative durations and day suffixes such as `1d` are invalid. Arnold passes the policy through Paddock's `--idle-ttl` option. Paddock starts the countdown after confirmed completion and live idle checks, preserves the task/conversation/workspace, and resumes that conversation on the next Slack reply.

Automatic expiry supports qualified OpenShell Codex runtimes and Claude Code 2.1.325 integration-only sessions. It requires an updated Paddock executable, runtime image and compatible v9 runtime poller. For Claude TTL sessions, submit all input through Arnold or `paddock message`; viewing the TUI is supported, but direct typing or inbox writes are outside the expiry contract. Paddock disables background/autonomous work for these sessions while preserving foreground subagents and native approvals. Older Claude images must be rebuilt before creating TTL tasks. See [Paddock's integration contract](https://github.com/nickdirienzo/paddock/blob/main/docs/integrations.md#per-task-idle-ttl-contract) for runtime requirements.

Changing `idleTtl` affects newly prepared task dispatches. Existing tasks keep their policy, and retries keep the policy frozen before the first dispatch, including omission in older pending requests. Arnold does not expire Slack thread bindings, invoke workspace GC or close Rex panes itself. Delegated children need their own `--idle-ttl 30m`; Paddock does not inherit the parent's TTL.

```sh
arnold run
# Explicit paths are also supported:
arnold run --env-file /path/to/.env --config /path/to/config.json --state /path/to/state.sqlite
```

Use `arnold --help` for options. `ARNOLD_CONFIG`, `ARNOLD_STATE`, `PADDOCK_BIN` and `PADDOCK_HOME` remain supported. Run one Arnold instance for a state database; the process lease rejects a second instance, including an older Node instance.

Only the configured workspace can dispatch work. Set top-level `defaultRepo` to a repository alias/path to let human @mentions start conversations in any public or private channel Arnold is invited to. Channel entries override the repository and control automatic subscriptions. Unlisted channels require a mention to activate a thread; human replies then continue it without another mention. Direct messages are excluded. Omit `defaultRepo` to restrict dispatch to configured channels. Restart Arnold after changing configuration; earlier ignored mentions are not replayed.

The `users` map is the explicit allowlist of authenticated Slack member IDs permitted to start or send work to a job, including replies and automatic subscriptions. Each listed human uses their mapped Paddock identity and profile, with a separate task binding for each participant. Unlisted humans are ignored quietly, even in an active or bot-triggered thread. Removing a user also cancels their pending or retried human deliveries when Arnold loads the changed configuration; work already delivered cannot be recalled. The `automation` identity is reserved for configured automation routes. Edits, deletions, unrelated chatter, duplicate event copies and Arnold's own messages are ignored. Missing reaction permission is logged and retried without blocking work.

Set top-level `requireMention: true` to require an @mention on every human message, including replies in active threads. This overrides human automatic subscriptions and human-source triggers. The default is `false` for existing configurations; the example enables it. To respond only to mentions and selected alert bots, also disable `autoSubscribeBots` and configure exact bot-source triggers below.

Set `autoSubscribe: true` on a channel to start a conversation for every new top-level human message, without requiring a mention:

```json
"channels": {
  "C0123456789": {
    "repo": "example-project",
    "autoSubscribe": true
  }
}
```

Invite Arnold to the channel so it receives messages. Replies continue an activated thread, including replies received while its first request is pending. Replies to older, inactive threads still need a mention. The default is `false`; bot messages require the additional setting below or explicit automatic triggers. Restart Arnold after changing configuration. Enabling the setting does not backfill existing messages.

To include every bot-posted alert in that channel, also set `autoSubscribeBots: true` and configure `automation` with a named identity and profile. This explicitly trusts all bot sources in the selected channel. Each accepted bot message enters alert triage. Bot replies can continue activated threads. Arnold's own messages are always ignored. Set `automation.recipientUserId` for Slack's assistant thinking blocks on these conversations. For selected bot sources or text matches, use automatic triggers instead.

## Conversation and identity behavior

A new task receives the bounded earlier Slack context so an initial reply such as “investigate this” has a referent. **Resumed tasks receive the new authored message and any new thread images**. Arnold refreshes bounded thread history to discover screenshots posted without a mention, but does not resend earlier text or images already delivered to that task. Paddock owns runtime guidance and freezes its guide pointer into authored OpenShell message deliveries. Paddock already retains previous user/assistant messages in its native session.

A Slack thread is one conversation. Each accepted message, whether from an authorized human or allowed automation, is checked independently and then delivered with `paddock message` to the thread's existing task that runs under the same Paddock identity and profile; a change of speaker alone never starts another task. The message carries the current speaker, while the task keeps its original requester. Paddock provenance is immutable: a participant whose mapped identity or profile differs never enters that task. Instead Arnold starts a separate task under the participant's own identity, with the predecessor reference and Slack context, and later messages in that execution context continue it. A different configured agent also requires a new task. Threads split across several compatible tasks by earlier versions converge on the earliest one for new messages; the other tasks are not closed, and pending requests keep their frozen routes.

Human requests and autonomous work can use the same `implementation` profile, allowing investigation, code changes and pull requests. The optional `investigation` profile restricts either kind of work to investigation. Within the configured permissions, the agent decides what to investigate or change. Merging and deployment require human review. Arnold exposes no privileged host tools for model-directed operations.

New tasks are instructed to search the target repository's open PRs, including drafts and all authors, before implementing a fix and again immediately before creating a PR. They should inspect likely matches and their diffs, link a PR that already covers the fix in the Slack thread, and report any remaining gaps instead of creating a duplicate. If the search is unavailable, they should report that limitation and defer PR creation. This is agent guidance, not an atomic reservation: simultaneous tasks can still race. Preventing that race requires a shared claim enforced at PR creation. Existing native conversations retain their original instructions; the guidance applies to new tasks after upgrading and restarting Arnold. Frozen pending dispatches keep their original prompts.

## Access requests

Set `accessApprovers` to an explicit list of Slack member IDs to enable access request cards in the task's original thread:

```json
"accessApprovers": ["U0123456789"]
```

The default is empty. New review discovery starts with fresh authored thread activity after startup; enabling approvals or restarting does not backfill historical threads. Existing cards recover in place, and inspection failures are logged without posting diagnostic messages to Slack. User mappings, channel membership, automation identities, and being the requester do not confer approval authority. Arnold verifies the clicking user, workspace, originating message, and stored proposal before submitting a durable decision to Paddock. It does not interpret conversational text such as “approved” as an access grant.

This requires Paddock's access protocol v1 (`access list`, `show`, `decide`, and `reconcile`) with the `integration_results` feature. New cards appear only when a fresh request offers a supported decision. Unavailable requests stay in local state for inspection through Paddock; existing cards update in place with controls disabled. Network approval applies to matching requests in the task's sandbox. Paddock owns enforcement and agent notification, including resuming a saved conversation after idle expiry. Paddock supplies the complete review and recovery outcome; Arnold validates the association and renders them as plain text. An approved request and a delivered notification are reported separately.

Stock OpenShell network requests offer approval only; its rejection API can revoke an already approved rule, so Paddock leaves that action unavailable.

Install the updated Slack manifest or enable Interactivity in the Slack app's settings. Button payloads use the existing Socket Mode connection. Restart Arnold after configuring approvers. The existing `--poll-interval` setting controls conversation polling, access discovery, and recovery; button clicks wake the decision worker immediately. Repository trust and tool configuration remain separate from network approval. Adding approver IDs does not provision credentials or grant access. See [access approvals](docs/access-approvals.md) for the contract, recovery behavior, and backend requirements.

## Automatic triggers

Set `triggers` to `[]`, leave `autoSubscribeBots` disabled and omit `automation` for a human-only deployment. An automatic trigger requires an explicit channel, exact bot ID or human user ID, and a designated automation identity. `contains` filters by a literal text substring; omit it for a bot source to accept all posts from that exact bot. Human sources require a nonempty substring and the source user must also be listed in `users`. Bots cannot initiate or continue work unless an explicit trigger matches or their channel enables `autoSubscribeBots`.

For webhook and PagerDuty alerts, use their actual Slack bot IDs (not display names), with a separate trigger for each source:

```json
"triggers": [
  {"id": "incoming-webhook", "channel": "C0123456789", "botId": "B0123456789"},
  {"id": "pagerduty", "channel": "C0123456789", "botId": "B9876543210"}
]
```

An automatic event starts or continues the same conversation path as a human mention. There are no incident objects, remediation workflows or independent task scheduler. Set `automation.recipientUserId` to a channel member ID for assistant thinking blocks in bot-initiated conversations. Without a human recipient, answers use ordinary replies and diagnostics remain local.

### Alert triage across root threads

Every authorized alert gets an individual classification using the displayed Slack message and recent investigations in the same workspace, channel, repository, identity, execution profile and agent. This works with ordinary text, attachment fields and Block Kit messages. For example, a latency monitor and a queue monitor can report the same failing rollout. The model chooses an eligible investigation and cites observations from both alerts. A tentative connection starts parallel work, posts the other thread’s permalink, and gives the incoming worker a concrete question to investigate. Insufficient evidence or an unavailable classifier sends a new root into its own investigation.

A confirmed match delivers the occurrence to the original task and posts a brief reason and permalink in the incoming root. Participants can continue in either thread with their own attribution. Investigation output and new approval cards stay in the canonical thread. A later finding can establish a match for a separately launched alert. An authorized participant can say `@Arnold continue here` in the incoming thread to pin the investigation there, including after a redirect. The classifier can run a fresh tool-disabled process in an already running compatible Claude sandbox. A confirmed related occurrence requires only a message to the existing task. Runtime setup, limits, audit data and temporary worker closeout are described in the [alert triage runbook](docs/alert-triage.md).

#### Optional authenticated lifecycle

Slack identifies the publishing bot, channel and message. A sender with authoritative monitor, group and resolution fields can also use the exact-group lifecycle from earlier versions. This optional contract takes precedence for a new root that supplies a valid header from the configured sender.

```json
{"id": "sample-monitor", "channel": "C123", "botId": "B123", "recurringAlerts": true}
```

The sender puts this header at the start of the root message's top-level `text`, followed by a newline and its usual evidence. A synthetic firing message looks like this.

```text
arnold-alert-v1 firing monitor-7 zone-a
Synthetic probe returned status 500.
```

The three values are the state (`firing` or `resolved`), a stable monitor or incident ID, and a stable group ID. IDs are case-sensitive ASCII tokens of 1–128 characters, starting with a letter or digit and continuing with letters, digits, underscores, periods, colons or hyphens. Use single spaces. The group must identify the complete upstream group. A genuinely ungrouped monitor can emit a fixed group ID. A sender that cannot distinguish overlapping incidents for a monitor/group must supply distinct incident IDs or omit the header. State changes, including resolution, use distinct root messages. For a sender configured to publish only triggers, enable end notifications for the opted-in monitors so the sender can emit the matching `resolved` header.

Arnold matches the workspace, channel, repository, Paddock identity, profile, agent, configured trigger, bot, alert ID and group exactly for this contract. Other alerts use ordinary triage. A root delivered after a reply has already established its conversation preserves that thread binding.

The first durably admitted root owns the investigation. Later occurrences retain separate Slack message receipts, and each adds its source thread and evidence to the task. A linked root receives a pointer to the original alert. Compatible participants can reply in either thread with their own speaker attribution. Public output has one cursor per task and a turn ID without an originating Slack message ID, so Arnold posts answers in the original root. Approval cards for the shared task are confined to that root. A participant with a different execution context starts or continues their own task in the thread where they spoke.

A `resolved` root supplies the closing evidence. The next firing opens a fresh task. A standalone resolution is investigated in its own closed generation. A completed agent turn and a confirmed idle expiry both leave the investigation open. For a stopped task, Arnold reads Paddock’s `idle.phase=expired` checkpoint. It requires a saved conversation, a matching positive session generation, a confirmed drain and a closed pane. A repeat uses the existing task’s durable message receipt, through which Paddock can resume the conversation. An in-progress release or incomplete expiry checkpoint holds the occurrence for reconciliation. Generic stops, failed or completed tasks, and workspace removal or archival end cross-thread reuse as a fallback. Unknown or unavailable task status holds the receipt for recovery. Once Arnold observes closure, resuming an old Slack thread preserves its original task and cannot reopen that task to new roots. Late occurrences at or before a closed investigation's last recorded Slack timestamp stay separate, as does a resolution that predates newer evidence.

Concurrent exact-group occurrences retain their SQLite intake order. Other roots can classify and dispatch while an unrelated model call or Paddock delivery is outstanding. Restart retries the frozen launch or message with its original external ID. A claimed or uncertain message retains its attempted task and source receipt and produces an inspection notice in the originating thread. The current message text and images follow the existing pending-payload retention policy.

## State and recovery

SQLite stores routing pointers, pending transport payloads, delivery receipts, output cursors, reaction state and stream metadata. Full pending payloads are cleared after delivery. Alert triage retains bounded evidence, findings, decision inputs, candidate IDs and handoff receipts in the private SQLite database.

Socket Mode envelopes are acknowledged after durable intake. Pending dispatches use a stable external ID, frozen prompt and frozen idle TTL, preserving Paddock's idempotency across restarts. Confirmed offline messages can retry; ambiguous `claimed`/`uncertain` receipts require inspection and are not replayed automatically. Missing OpenShell access or credentials never cause a host-execution fallback.

Output is read through `paddock output --limit 20 --json`. Arnold drains pages, reassembles multipart messages and advances cursors only after delivery. A restart resumes saved Slack streams and skips recorded delivery chunks. It surfaces expired cursors or unavailable history rather than resetting and replaying output. Native `turn_finished` events determine when a response ends, independently of process exit. See [output delivery](docs/paddock-output.md) for limits and delivery guarantees.

Temporary downtime can miss Slack events outside Slack's retry window, while accepted conversations remain recoverable. Thread context is bounded to four API pages and 24,000 UTF-16 code units of earlier text; truncation is marked.

Arnold downloads Slack-hosted PNG, JPEG, GIF and WebP images attached to the current message or found in that bounded thread context. Install the manifest's `files:read` scope and use an updated Paddock supporting `--images-file` on `run` and `message`. Up to eight new images totaling 20 MiB are supplied per request. Downloads require HTTPS on `files.slack.com`, never follow redirects, and never expose Slack credentials to Paddock or the sandbox. Remote files and unsupported formats are identified as unavailable in the agent's prompt.

Image bytes are frozen in the pending SQLite payload before dispatch so retries and restarts preserve the exact request. Confirmed delivery removes those bytes and records file IDs per task to prevent repeated delivery. Download or size-limit failures retain the request and post an actionable notice instead of silently dispatching without its images. Paddock supplies private files inside the sandbox and instructs the agent to inspect them; initial task images are also retained privately by Paddock for launch recovery. Existing conversations pick up previously missed screenshots on their next authored request; upgrading does not automatically rerun old work.

## launchd

Install the binary, render the LaunchAgent and inspect it before enabling supervision:

```sh
mkdir -p ~/.local/bin state
cp bin/arnold ~/.local/bin/arnold
arnold launchd --directory "$PWD" --binary "$HOME/.local/bin/arnold" > state/dev.arnold.slack.plist
plutil -lint state/dev.arnold.slack.plist
cp state/dev.arnold.slack.plist ~/Library/LaunchAgents/dev.arnold.slack.plist
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/dev.arnold.slack.plist
```

The LaunchAgent runs the binary directly. Tokens remain in the owner-only `.env` file; they are not embedded in the plist. Run it as the intended service account, whose OS identity authenticates Paddock calls. Stop supervision with `launchctl bootout gui/$(id -u)/dev.arnold.slack`. Rotate local logs as appropriate.

## Upgrade from the Node implementation

Stop the old service before starting the binary. Keep the same `.env`, `config/local.json` and `state/arnold.sqlite`. The schema and serialized pending-delivery format are compatible, so no export/import is needed. Existing task bindings, output cursors, stream timestamps and reactions continue from the same database. Back up the database and replace the old LaunchAgent with output from `arnold launchd`.

## Validation

```sh
make test
make check
ARNOLD_PADDOCK_TEST_BIN="$(command -v paddock)" go test -race ./...
```

The suite covers routing/identity policy, minimal follow-ups, retry and restart behavior, Node-generated state compatibility, SQLite single-instance locking, native CLI boundaries, Socket Mode acknowledgements/reconnects, reactions and assistant streams. The optional installed-CLI test uses a disposable registry and deterministic native fixture, with no live model or Slack calls. See [validation](docs/validation.md) for deployment checks and known integration boundaries.

[Slack thread continuity](docs/thread-continuity.md) describes offline delivery, verified replacement, private operator signals and manual ownership decisions. The LaunchAgent uses `--log-dir` for bounded service logs.
