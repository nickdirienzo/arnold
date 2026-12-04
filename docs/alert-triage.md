# Alert triage and handoff

## Runtime and activation

The service requests an individual assessment for each admitted alert. The model can choose a separate investigation, a tentative connection, or a confirmed relation. It receives the Slack display text and bounded investigation evidence as untrusted JSON. Arnold checks the candidate ID, evidence quotes, lifecycle and execution scope in code. A tentative assessment must supply a reason and an independent question. A confirmed relation can cite different observations on the two sides when the model explains their causal connection.

Arnold first looks for an already running, compatible Claude investigation among the validated candidates or the current worker. Before sending evidence it verifies the pinned sandbox ID, Paddock owner label, Ready state, gateway, workspace and Claude provider. A fixed OpenShell exec starts a fresh Claude print process under a temporary working directory, home and configuration directory. It uses the investigation's launcher model or Paddock's Claude default, Opus. Agent tools, MCP, repository customizations and session persistence are disabled. The native investigation receives no input from this classification call. The temporary directory is removed on normal exit. A 40-second remote deadline, 50-second host deadline and 64 KiB stdout bound apply.

A compatible running worker requires no additional provisioning. Cold starts, stopped workers or deployments without a compatible Claude worker can use an optional dedicated router. If neither route is available, Arnold launches a separate authorized investigation and can reconsider it when findings arrive. To configure that optional route:

1. Inspect `paddock runtime show`. Use its OpenShell executable, gateway, workspace, XDG config/state directories, TLS directory and existing Claude agent provider. Use a qualified immutable runtime image with `/usr/local/bin/claude`, OAuth, safe mode and structured print output. The router needs a clean home, no repository mount or project customization, and no managed hooks that execute external programs. The router's labels attest to the operator's provisioning.
2. Provision one dedicated sandbox in that gateway. The following command assumes the runtime directories are set in the operator's shell and the variables name the verified executable, gateway, workspace, immutable image and Claude provider. The supplied policy allows Claude startup traffic. The provider grants inference access.

   ```sh
   "$openshell" --gateway "$gateway" --workspace "$workspace" sandbox create \
     --name arnold-triage --from "$qualified_image" --policy config/triage-policy.yaml \
     --provider "$claude_provider" --no-auto-providers --approval-mode manual \
     --label arnold.role=alert-triage --label "arnold.provider=$claude_provider" \
     --no-tty --detach -- /bin/sleep infinity
   ```

3. Qualify the selected image/provider with synthetic alerts and verify structured output, including an empty decision. Check the sandbox is Ready after a gateway restart. The adapter verifies its name, role, provider label and absence of a Paddock task label before sending evidence. A missing router, invalid response, timeout or provider failure produces an independent investigation. `triage_audit.decision` records the fallback. An existing authenticated exact-group route or established Slack thread retains its binding.
4. Deploy a compatible Arnold binary and restart under the service's existing account, with its SQLite database, routing config and logging options. Check the installed service arguments against the replacement binary. A binary from a branch with separate log-rotation support may accept `--log-dir`; the PR #5 baseline does not accept that option. Preserve the deployed logging integration when building a replacement.

## Evidence and lifetime

Arnold uses up to eight recently active indexed investigations from the last seven days, ordered by last evidence time. Each has up to 2,048 UTF-8 bytes each of original evidence, recent occurrence and latest public final answer. It checks the current Paddock runtime, identity, profile, agent and lifecycle before showing a candidate to the model, and checks the selected task again before preparing delivery. A saved idle-expiry checkpoint leaves the investigation eligible. A terminal or archived investigation leaves the pool. Plain Slack recovery language and completed AI turns have no authority to resolve an investigation. The optional authenticated exact-group contract retains its explicit resolution semantics.

Arnold indexes new investigations as their launch receipts settle. During alert admission Arnold also checks up to eight recent pre-upgrade root bindings. It imports the first bounded paragraph of the original authored message only when the local creation receipt, exact Slack coordinates, Paddock requester provenance, physical repository and open lifecycle agree. Imported investigations can receive related work. Older or unverifiable records remain outside the candidate pool. Normal ingress supplies authenticated Slack actor and message coordinates. Display text, monitor titles, links and model responses supply evidence. No upstream incident ID, alert group or state transition is required. Alert triage considers textual evidence. Image delivery to a selected investigation uses the existing attachment path.

The model quotes one short excerpt from the incoming alert and one from the selected investigation, and explains their connection. Arnold verifies each excerpt against its own source. Different wording for the same dependency can support a redirect when the observations establish a shared mechanism. A plausible connection with an unresolved alternative calls for parallel investigation. An ambiguous common diagnostic, invented ID or unsupported quote keeps the work separate. A tentative link starts or continues a worker in the incoming root with its own investigative question. Its Slack notice links the other thread and tells readers the work continues in parallel. The model still makes the causal judgment. Similar or inconsistent alerts can remain separate even when a human later finds a common cause.

The database lease allows one scheduler with up to eight active receipt workers. A slow call occupies a worker slot. Receipts retain order within each root and authenticated exact group. During simultaneous admissions, an alert can also see up to eight earlier pending roots in its scope, separately bounded so established tasks cannot crowd out concurrent arrivals. If it chooses one as a confirmed match, only that receipt waits for the earlier dispatch to settle and then reclassifies against verified tasks. Independent and tentative alerts can proceed immediately. Known bindings reserve task delivery order at the head of their root queue; a newly selected target reserves its position when preparation commits. The scheduler never holds a database transaction across inference or delivery. The task message, source thread, actual speaker and execution context are frozen before external dispatch. A crash before that preparation commits can repeat a stateless model call. After preparation, retries use the same decision and Paddock external ID. Slack redirects require confirmed delivery and a canonical permalink. A failed permalink lookup retries without another task launch or message. An ambiguous Paddock delivery retains its attempt for inspection. Model unavailability does not block unrelated ingress. The private database keeps per-receipt decision snapshots, including bounded Slack and investigation text, after the full transport payload is cleared. Candidate age limits selection; they do not delete audit rows. Treat database copies and backups as conversation data.

## Operator correction

An authorized human can reply `@Arnold continue here` or `@Arnold, please continue the investigation in this thread.` The workspace, human allowlist, mention policy, repository, identity, profile and agent still apply. A quoted instruction, a bot message or a command from a different execution context cannot pin the original alert. The pin is committed with the Slack receipt and survives restart. The original root evidence and sender accompany the human's instruction.

A correction keeps an eligible local worker. If the incoming root only had a redirect, or its old worker already handed off, Arnold starts a local investigation under the human's identity and leaves the former canonical task and its other threads in place. A handoff already sent to Paddock may have delivered evidence there; its late acknowledgement cannot redirect the pinned root or retire its worker. Unposted stale redirect notices are suppressed. Subsequent eligible messages and results stay in the corrected root. Access cards remain bound to the originating task. For older exact-group redirects, Arnold can verify the original message through the existing thread-history interface and its original dispatch receipt.

## Late findings and worker closeout

An authorized follow-up or a public final answer on either investigation can supply evidence for moving a separately launched alert to an older open investigation. Arnold moves only a single-root alert worker. A worker that already owns linked threads stays canonical. The original occurrence, finding, source task ID and available artifact inventory accompany the handoff. PRs and worktrees stay with the source task. The routing change, redirect receipt and retirement record commit together after confirmed canonical delivery. Existing access decisions remain bound to their original task and message.

Arnold asks an active duplicate to finish its turn through a receipt-bound Paddock message. It reads residual final answers through the source output cursor and delivers them to the canonical task. A worker already idle can drain normally. Paddock's idle TTL releases the process and pane. Paddock currently exposes no targeted host operation that safely stops only the verified active generation while preserving queued native work. A worker with no TTL can require operator release.

Arnold records the result of a targeted expiry **preview**. Paddock can briefly start the pinned sandbox for maintenance inspection during an eligible preview. Actual removal belongs to Paddock's scheduled `lifecycle closeout-run --apply`, which checks the pinned workspace and native completion under leases, including Git state, extra refs/worktrees, pending messages/access, current processes and PR evidence. On implementation profiles the targeted apply path has fewer artifact checks. A stopped task can therefore retain its entire checkout and sandbox. Arnold marks reclamation only after Paddock reports both an archived checkpoint and a workspace removal timestamp.

Open PRs, unpreserved changes, pending activity and incomplete inspection can retain a worker. For a no-PR worker, the registry operator can use `paddock artifacts TASK --json`, `paddock lifecycle archive TASK`, `verify-archive` and `context` to verify unique work and the archived answer. The operator can then use `lifecycle review-complete` with the exact context hash and a preservation note when warranted. Scheduled closeout enforces a 24-hour window after verified shipment/completion and substantive work. An AI handoff does not attest to shipment or transfer PR ownership.

The following read-only query tracks outstanding handoffs without displaying alert text.

```sql
SELECT task, handed_to, stop_receipt, cleanup, next_check
FROM triage_cases WHERE handed_to <> '';
```

The synthetic suite covers admission, cross-monitor routing, independent investigation, model isolation, restart, concurrent dispatch, late handoff, Slack redirects and retained work. Run the suite against an installed Paddock executable to include a disposable checkout with a unique commit and unpublished file in the retention check.

```sh
ARNOLD_PADDOCK_TEST_BIN="$(command -v paddock)" go test -race -count=1 ./...
go test -race -count=30 ./internal/arnold -run 'TestWorker|TestCorrection|TestPinnedRedirect|TestPR5Legacy|TestTriageConcurrentAdmissionAndRetry|TestTriageLostLaunchAndPendingMessage'
```


The opt-in `TestLiveSyntheticTriage` exercises the real adapter using two invented alert pairs. It requires `ARNOLD_TRIAGE_LIVE_TASK` for an explicitly selected running Arnold Claude investigation and accepts `ARNOLD_PADDOCK_TEST_BIN` for the installed executable. The live check is skipped by the ordinary suite.
