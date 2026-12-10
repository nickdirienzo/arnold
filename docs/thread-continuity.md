# Slack thread continuity

An offline reply stays on its original Paddock task. Arnold retries the frozen body, images and external ID with `paddock message`, which can resume the original conversation. A delivered receipt completes the request. A claimed or uncertain receipt retains its payload privately for operator reconciliation and leaves the automatic delivery queue. An error before a receipt, a timeout, an idle drain, a lease collision and an unavailable gateway keep the original owner.

## Confirming loss

Only a confirmed pending receipt can start a handoff. Arnold checks the stopped task's recorded OpenShell gateway and workspace. Every page of a successful sandbox inventory must exclude the sandbox ID, name and task label. Checkout removal and cached readiness alone cannot establish loss. An archive or a partial lifecycle operation needs same-task lifecycle review.

The task's original creation receipt, authenticated requester, current admission policy, physical repository, identity and profile must agree. Unsettled approvals, uncertain inputs, competing thread bindings, multi-root investigations and incomplete evidence hold the request. A pre-upgrade task can qualify on the same evidence: its immutable Slack launch ID must match its original settled receipt, thread, task and stored creator binding. A committed predecessor/successor record can prove a subsequent handoff. This check happens per task, without bulk adoption of imported bindings.

Arnold checks newer registry entries for the repository. An independent thread’s authenticated task can be excluded when its caller, workspace, channel, root, requester, launcher, identity and deterministic external ID agree with its settled creation receipt and binding, or with a recovery reservation in that other thread. An uncorroborated label, a conflicting predecessor claim, or a manual task with unclear ownership holds recovery. The poller rechecks the reservation against the exact installed successor before the first native delivery.

For a PR, Arnold checks Paddock's exact-branch artifact inventory and verifies the open PR's repository, head repository, head ref and full SHA with GitHub. The commit must be available in the original repository for Paddock to seed it. The successor receives the existing PR reference and instructions to preserve that PR. For an investigation that used a read-only launcher and has no PR, Arnold requires an authoritative empty PR inventory, the original OpenShell v5 read-only guard, pinned image digests and the Paddock App’s read-only investigation capabilities. The base SHA must name a commit in the original physical repository. Arnold checks locally without fetching. A conflicting retained head, reported commit, patch, untracked file, failed PR lookup or unknown guard holds the receipt for review. An empty artifact list from an absent sandbox cannot establish that its workspace was clean. The guard establishes the repository boundary. Scratch files, unreported findings and native conversation contents may be lost; the handoff tells the agent to recheck conclusions that depended on them.

### Independent requests after loss of a writable checkout

An implementation launcher can run an investigation while still having permission to write. An authoritative empty PR list identifies the original base as a possible starting point. It cannot establish what was in the lost checkout. Ordinary questions stay queued unless Arnold can establish that the head request can proceed independently. Reported commits, patches, untracked files, a conflicting recorded head or an unavailable PR lookup still hold recovery.

An authorized teammate sharing the original execution mapping can ask an independent count question such as “Latest count?” or “How many active accounts are there for example.test?” After verified loss, Arnold can answer at the recorded base using Paddock’s guarded `investigation` launcher under the original App identity, requester, agent, model, OpenShell configuration and idle TTL. Arnold checks the native v5 guard, pinned image and read-only repository and GitHub capabilities before releasing history. The question selects a count operation. The service and Paddock select and enforce the launcher.

The same thread can filter the count with a follow-up such as “Check the example domain.” Each receipt is checked against the installed count-only conversation. The handoff records the uncertainty about unpublished work. Edits, mixed instructions and ambiguous requests to resume stay queued for private review. A denied launcher, different policy or model, missing guard, or unverified owner also holds delivery. The count can use only evidence available to the guarded task. Third-party data access still depends on the configured provider, credentials and network approvals.

The original requester may explicitly opt into an independent request in the admitted reply. Use a first line consisting of the Arnold mention followed by `start fresh at <full original commit SHA>`, then put the new request on the next line. Arnold checks the current authenticated event and the exact commit in the original repository. Instructions in historical messages cannot authorize this operation.

For an **already queued** question, the operator can verify that the request stands on its own and attest to its receipt and base in the private continuity configuration. A later message cannot jump ahead of a pending receipt. This synthetic example applies to one receipt and keeps the competing-owner checks active:

```json
{
  "continuity": {
    "111111111111111111111111": {
      "thread": "T1:C1:1234.000001",
      "freshRequest": {
        "receipt": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "base": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
      }
    }
  }
}
```

For these explicitly authorized fresh requests, the successor uses the original launcher, identity, restrictions and idle TTL. Its handoff identifies the new request, the verified base, and the uncertainty about unpublished predecessor work. This is an independent start under the existing permissions. An enforced read-only sandbox requires a read-only launcher; Paddock has no per-task read-only override for a writable launcher.

## Handoff and restart

SQLite records the launch intent before any launch. Each retry uses the same external ID, requester, repository, base, launcher, agent, idle TTL and bootstrap prompt. The bootstrap asks the new agent to finish its turn without acting. Arnold checks the actual task's provenance, runtime settings, capability restrictions and native completion before delivering Slack data.

Arnold follows Slack reply cursors through the entire accessible thread. It transfers visible message and attachment display fields as JSON lines and supplies supported Slack-hosted images through the normal authenticated download path. Thread history is reference data. The first reconciled pending receipt is a separate instruction. Arnold freezes an explicit end to the bootstrap wait with the first admitted instruction under its original receipt ID. Fresh admissions on that verified successor also carry the release, so a successor installed under the earlier bootstrap contract can handle an ordinary follow-up. Retrying an already prepared receipt preserves its bytes. Additional mentions wait in intake order, including while the bound repository lookup is unavailable. Each has its own receipt and reaches the same successor. A partial history, pagination loop, inaccessible image or oversized transfer retains the request. The recovery history limit is 96 KiB, with the existing eight-image and combined 20 MiB limits.

The owner switch, routing state, disposition of explicitly covered receipts and successor output cursor commit together. The cursor starts after the successor's observed completed turn. Earlier Slack streams, delivered receipts and approvals remain tied to their original task. A successor starts with its own approval controls and output receipts in the same canonical Slack thread. Pending network requests on an Arnold-launched successor remain subject to Paddock enforcement and the normal approval flow. They can coexist with a confirmed native message delivery. A predecessor or an independently started manual successor with unresolved approvals still requires review.

## Operator decisions

On macOS the service emits a private desktop notification with an opaque reference and an action. The service log and the owner-only SQLite observations table also retain an operator signal. One signal is emitted per reference and reason, including across restarts. Operators can inspect these references without reading message payloads.

```sql
SELECT task, status FROM observations WHERE task LIKE 'operator:%';
SELECT id, task FROM held_receipts;
SELECT predecessor, successor, receipt FROM continuity;
```

Before manually starting any competing task, coordinate with the Arnold operator and reconcile any recorded launch intent. An existing intent can represent a launch whose response was lost. Inspect the frozen external ID and any existing task before changing ownership. Paddock has no atomic reservation that also fences independently launched manual work.

For a known manual successor, verify the exact predecessor and successor IDs with `paddock show ID --json`, the thread and requester, the published PR head, which pending receipt IDs the owner actually received, and that the context transfer is complete. Configure the following decision in the private routing config using the real verified values. These example identifiers are synthetic.

```json
{
  "continuity": {
    "111111111111111111111111": {
      "thread": "T1:C1:1234.000001",
      "successor": "222222222222222222222222",
      "coveredReceipts": []
    }
  }
}
```

Only list pending Arnold receipt IDs independently confirmed handled by that successor. An empty list delivers the new pending instruction. The service checks the successor's actual provenance and cursor before adopting it. A missing requester restriction, unverified head or ambiguous receipt requires further operator review. If the operator has verified that no manual replacement exists, use `"noReplacement": true` in place of the successor and covered receipts for that predecessor. Config changes follow the existing service configuration lifecycle.

## Installed API limits

Paddock's `artifacts` returns PR URLs. It lacks an authenticated, read-only PR-head SHA lookup for the task principal. Arnold's GitHub lookup uses no operator login or App key. A private or rate-limited head lookup stays pending. Paddock creates a distinct branch for a new task and has no PR-watch transfer operation. A Slack owner handoff does not move a GitHub watch.

Paddock also lacks a read-only per-message receipt lookup and a scoped successor reservation shared with manual launches. Arnold reconciles only the frozen message through the official idempotent message interface. Operators must resolve uncertain receipts and conflicting ownership privately.
