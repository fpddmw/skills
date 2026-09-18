# Native policy-stage responsibility separation

This experimental branch delegates scientific authorship from intake through
the `research-design` gate. Read this reference before writing a research
proposal or converting it into a formal design. The parent native agent is
the controller; one continuing native child is the scientist. This is an
explicit Skill instruction to use that child for this bounded phase.

## Scope and responsibilities

Here **research proposal** means the scientific question and planned study.
The CLI's **Research Policy** is the approved standards stack; `policy approve`
is not a scientific-design pass. Keep that stack's owner approval, lifecycle
requirements and independent reviewer unchanged. The delegated phase ends at
the actual research-design review, before discovery/construct/pilot/analysis.
Evidence already available or explicitly allowed by the task can inform the
proposal; delegation does not open a blocked formal discovery stage.

Load [the controller prompt](../assets/policy-delegation/controller.md) in the
parent. Give the child [the scientist prompt](../assets/policy-delegation/scientist.md)
and a generated packet. Keep the controller's engineering discussion, hidden
answers and other arms out of the child's starting context. The controller
retains formal producer responsibility; native child reasoning remains in the
host, and the CLI never launches a nested producer process.

## Host activation and continuity

Before the first scientific turn, verify the actual host exposes native child
creation, a clean-context option, follow-up to the same child, configured task
model/effort and usage records. Use a fresh child without inherited conversation
(`fork_turns="none"` where the host supports that parameter), then use follow-up
on the actual returned identifier. A child is not an independent reviewer.
Do not shell-launch another Codex/Claude producer. If native delegation is
unavailable, report an engineering blockage; do not label single-agent work as
the delegated arm. Other hosts must provide equivalent observed capabilities.

Scope child tools to scientific evidence reads/requests and proposal output;
formal control-plane mutation belongs to the controller. A prompt alone is
role separation, not a filesystem or tool security boundary. For Codex, the
experiment installer can supply a dedicated project-scoped scientific agent
configuration with engineering MCP tools disabled. Verify the resolved child
configuration and actual tool inventory before claiming permission isolation.
Parent runtime overrides may be inherited; unverified inheritance is not
proof of isolation. See [official native-agent configuration](https://learn.chatgpt.com/docs/agent-configuration/subagents).

On recovery, reuse the actual bound child/session and read the existing task
history before acting. If a native session is unrecoverable, record the
replacement and carry forward the prior proposal, scientific feedback and
cumulative usage/revision count. Do not copy the engineering conversation into
the replacement. A fresh CLI-required submitting producer session is separate
from scientific-author continuity; obtain a real native identity or report the
unsupported transition, never invent one.

## Working packet builder

`scripts/policy_handoff.mjs` is an offline message builder. It does not call a
model, authenticate a session, classify findings, invoke the research CLI,
maintain a second gate state machine, or certify a review. Existing host and CLI
records remain authoritative. Put working files outside `.tiangong-research`.

Create a UTF-8 manifest with these fields:

```json
{
  "schemaVersion": 1,
  "workspace": "/absolute/path/to/workspace",
  "phase": "draft",
  "binding": {"path": "/absolute/path/to/workspace/native-binding.json", "sha256": "RAW_BYTES_SHA256"},
  "targetSessionId": "ACTUAL_NATIVE_CHILD_ID",
  "request": {"path": "/absolute/path/to/workspace/request.md", "sha256": "RAW_BYTES_SHA256"},
  "materials": []
}
```

The binding file has exactly `controllerSessionId`, `scientistSessionId`,
`producerFamily`, `model`, `reasoningEffort`, all from the observed native run.
Each material adds `kind` to the path/hash pair. Supported phases:

| Phase | Materials | Purpose |
| --- | --- | --- |
| `draft` | optional `evidence` texts | First scientific proposal |
| `check-translation` | exactly one `proposal` and one `translation` | Verify scientific meaning before formal submission |
| `revise` | exactly one `proposal`, optional `evidence` | Address actual independent scientific findings |

For `revise`, also supply the raw review file as `review: {path, sha256}`,
the task-wide `revision` ordinal (1–3), and `findingRoutes`. Each route is
`{index, route, reason}` with a zero-based raw finding index and route
`science`, `engineering` or `future`. The file must be the existing
research-design review with `role`, `decision`, `packetSha256`, and `findings`;
only `decision: revise` is accepted. The controller first checks its formal
packet/design binding through the CLI. Do not rewrite a differently shaped
review into a fake formal object; adapt only after inspecting the locked schema.

```bash
node /absolute/path/to/installed/tiangong-auto-research/scripts/policy_handoff.mjs --manifest /absolute/path/to/workspace/handoff-input.json --output /absolute/path/to/workspace/handoff-001.json
```

The builder verifies selected raw-byte hashes, recipient and phase, requires
exhaustive nonduplicate finding routing, rejects symlinks/control-store reads
and source PDFs, and refuses output overwrite. It reads only explicit inputs.
Its science feedback preserves selected findings verbatim. A separate
`OUTPUT.audit.json` retains every index/disposition/reason and the full review
hash/path for the controller; send only OUTPUT to the scientist. Hashes prove byte
identity, not factual correctness, reviewer independence or session identity.
Do not put secrets or hidden reference policies in even an allowlisted file.

## Projection, feedback and stopping

The scientist supplies scientific prose and source pointers. The controller
maps it to the locked CLI schema, using supported pending declarations for
later evidence/code/results. The scientist checks exact proposal and projection
hashes and returns `faithful` or `changes-needed` with discrepancies. Resolve
substantive differences before submission; save the check with the role trace.
This internal fidelity check is not an extra paid independent review round.

Use the existing independent reviewer and the approved research-design scope.
Evaluate scientific importance, contribution, comparisons, data feasibility and
uncertainty at proposal stage. Completed experiments, a reproduced analysis
and final-manuscript formatting remain due at their actual later gates.
Preserve real scientific objections and future obligations. An engineering-only
revise prompts an engineering repair, not a scientific rewrite; its formal
verdict remains revise until the supported review path changes it.

The experiment runner's existing task-wide history supplies the revision count
across restarts and successor generations. This helper checks an ordinal but
cannot authenticate or increment the runner's history. The runner must reject
a fourth formal revision cycle before dispatch, including engineering-only
and mixed formal revise decisions. A technical retry with no new scientific
review is counted separately; it grants no extra completed review cycle.
Pure engineering repair need not wake the scientist. All controller, scientist,
reviewer and failed/retried work counts toward the same experiment allowance;
do not assume parent usage automatically includes child usage. Reconcile native
records by session ID to avoid both omissions and double counting.

On pass, stop a policy-only task and deliver the proposal with actual review
status; a full study continues with the unchanged downstream references.
On stop or revision exhaustion, deliver the latest proposal and explicit
remaining issues. Never reopen completed gates or start an extra independent
review solely to improve formatting. Run statuses and scientific verdicts stay
distinct.
