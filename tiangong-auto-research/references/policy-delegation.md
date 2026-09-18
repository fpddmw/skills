# Autonomous science with engineering support

This experimental branch separates proposal research from engineering through
the research-design gate. One continuing clean-context native scientist owns
research; the parent controller supports its tools and formal delivery.
Load [controller](../assets/policy-delegation/controller.md) in the parent and
[scientist](../assets/policy-delegation/scientist.md) in the child.

## Scientific authority and tool access

Give the scientist the unchanged public request and the scientific content of
the original question-selection procedure, task requirements and resolved Policy.
The scientific criteria in the original references remain authoritative.
Copy scientific requirements verbatim with source identity; omit only
engineering execution instructions, retaining an omission map in the controller
records. Do not replace original science with a new condensed author prompt.
The scientist may read scientific references on demand. Extract scientific
passages from mixed framework documents; keep the entire orchestration SKILL, AGENTS, Policy
envelope and operating manual in the parent. Do not teach the scientist Auto
Research roles, gates, permissions, registration or bookkeeping. Those are
controller responsibilities. Preserve scientific meaning and scope.

Start in a science-only working directory. Audit automatic/inherited skill and
AGENTS instructions, tool descriptions, error responses and readable files;
`fork_turns=none` alone does not isolate these surfaces. Framework discovery and
parent files must be outside the actual child context/read boundary. A prompt
saying not to read a reachable manual is insufficient. Record host limitations
and defer any claim of context isolation until actual-child inspection passes.

The scientist selects queries, sources, full text and follow-up investigations
and calls the tools itself. Give it the same screened sources and usable
scientific operations as the original arm. The controller's optional evidence
preparation never substitutes for this access. Search results and parsed text
reach the scientist without a model intermediary selecting or summarizing them.
Continue using the document service and existing caches; no PDF extraction by
the policy author. Keep target papers, hidden references and other arms blocked.

A native evidence-only tool server or a fixed-operation local evidence client
is acceptable. A local client must retain the existing provider, screening,
provenance and accounting implementation; it must not expose arbitrary commands
or formal control mutations. Credentials and raw excluded results stay outside
the child. The reusable Skill supplies the contract; host adapters provision the
actual channel. Do not add a second provider connector to this Skill.

Before scientific work, verify search and read from the actual child context,
including a denied control operation. A parent-only tool inventory, configuration
file or message saying "tools ready" is not acceptance evidence. If the host
does not supply child MCP, explicitly provision/test a permitted client rather
than degrading into parent-mediated searches or pretending MCP was inherited.
Retain actual tool inventory and sandbox limitations. A prompt is not a security
boundary. Do not bypass host restrictions; repair within authorized permissions.

On an engineering error, the scientist sends the attempted action and failure
identifier to the controller. The controller fixes configuration, credentials,
service availability or adapter logic and validates the repair. The scientist
resumes its own inquiry in the same session, and may do independent science
while waiting. Access failure does not itself settle scientific feasibility.

## Native continuity and free-form delivery

Create one native scientific session without inherited engineering conversation; configure
the task's pinned model/effort and use its actual identifier for follow-up.
Use a verified native child only when its actual tools and context are isolated.
If spawning inherits engineering MCP, let the trusted host adapter create and
control a separate official native host with scientific skills and no engineering MCP.
It remains one continuing scientific author subordinate to the controller;
record this transport honestly rather than calling it built-in spawn. The
model must not shell-launch a nested producer or substitute another model API.
Keep all role usage and cumulative
formal revision counts across recoveries. If replacement is unavoidable,
preserve the original science and feedback, record the actual replacement and
carry over resources; do not copy engineering history into the new child.

The child returns text or scientific files in the format it finds useful.
No JSON, fixed headings, field completion, hashes, design conversion or
translation approval is required. The controller saves the original response
and alone writes the required proposal file, design/assessment/requirements
objects, provenance bindings and other formal artifacts.

Projection fidelity is the controller's responsibility. Keep an internal
mapping from submitted scientific statements to the author's original text.
Mechanical errors are corrected there. If the author omitted a substantive
scientific choice, ask that question in normal scientific language; never send
the whole form or disguise a formatting request as a science question. The
controller must not invent missing science or independently rewrite the study.

## Working packet helper (v3)

`scripts/policy_handoff.mjs` is an offline message builder, not a gate engine,
model caller, evidence service or readiness certifier. Use working copies outside
the control store and real native session bindings. Keep this working directory
private to the parent. A v3 draft manifest is:

```json
{
  "schemaVersion": 3,
  "workspace": "/absolute/workspace",
  "phase": "draft",
  "binding": {"path": "/absolute/workspace/native-binding.json", "sha256": "RAW_BYTES_SHA256"},
  "targetSessionId": "ACTUAL_NATIVE_CHILD_ID",
  "request": {"path": "/absolute/workspace/request.md", "sha256": "RAW_BYTES_SHA256"},
  "standards": [{"path": "/absolute/workspace/original-scientific-requirements.md", "sha256": "RAW_BYTES_SHA256"}],
  "toolAccess": {"path": "/absolute/workspace/scientific-tool-access.json", "sha256": "RAW_BYTES_SHA256"},
  "context": {"path": "/absolute/workspace/scientific-context.json", "sha256": "RAW_BYTES_SHA256"},
  "materials": []
}
```

The binding has exactly `controllerSessionId`, `scientistSessionId`,
`producerFamily`, `model`, `reasoningEffort`. The tool-access file has
`schemaVersion: 1`, the same `scientistSessionId`, `transport` of
`native-tools` or `read-only-client`, `operations` exactly
`["evidence_search","evidence_read"]`, and readable `instructions` for
calling the actual tools/client. It contains no credentials. The helper checks
declaration consistency; the host's child-context probe establishes usability.

`context` records the actual `scientistSessionId`, `transport` of
`verified-native-child` or `separate-native-host`, actual `enabledSkills`, a
reviewed `scientificSkills` array of `{name, sha256}`, an empty `engineeringTools`
array, and `frameworkFilesReadable: false`. Enabled names must match the reviewed
scientific catalog. The host verifies discovered paths and installed hashes,
and the controller checks scientific relevance and engineering omissions;
renaming a framework skill does not make its content scientific. Build it from
real host context/tool/filesystem inspection. The helper rejects an exposed
context and keeps the record private; it cannot independently prove that a
host attestation is truthful. Bundled system skills may require separate
disabling even when host skill discovery is off. Keep scientific skills and
general-purpose tools available within the science filesystem boundary.
The packaged `assets/policy-delegation/scientific-skills/` views expose literature,
report and patent search, parsed fulltext reading, and on-demand access to the
unchanged task-specific scientific requirements. They use the existing client,
not new provider connectors. Install them into the scientific catalog with
readable bodies and validate every advertised operation. Extend that catalog
when the research needs another available scientific capability. Zero skills
is a historical isolation diagnostic, not the desired experimental treatment.

`standards` includes original applicable scientific texts, not the role asset.
Hash checks establish bytes, not completeness or scientific fidelity; the
controller's source/omission map must establish that separately. Optional
`evidence` materials preserve raw source identity and are not a closed corpus.

```bash
node /absolute/installed/tiangong-auto-research/scripts/policy_handoff.mjs --manifest /absolute/workspace/handoff-input.json --output /absolute/workspace/handoff-001.json
```

The output contains only `prompt`, `request`, `standards`, `tools`, `materials`
and, when relevant, `scientificFeedback`, as readable text or lists of text.
Deliver these scientific contents to the child. All session/model identity,
hashes, input paths, phase/revision state and raw review metadata go into the
separate `OUTPUT.audit.json` on every call. Keep that audit, input manifests,
installation manifests and source/omission maps outside the child's readable
directory. Text content is not automatically certified: inspect the request,
standards, tool instructions and sources for embedded engineering instructions.
Do not strip legitimate scientific discussion of environmental policy or
uncertainty simply because it uses words also found in framework internals.

The only phases are `draft` and `revise`. The helper rejects v1/v2 and
`check-translation`: old experimental files remain immutable history, not
new-run templates. No scientific output parser or fixed response schema is
introduced. The helper rejects unsafe paths, changed bytes, source PDFs,
engineering material kinds and output overwrites.

For `revise`, include one `proposal` material, optional `evidence`,
the exact raw independent `review: {path, sha256}`, task-wide revision ordinal
1–3 and exhaustive `findingRoutes` entries `{index, route, reason}`. Each
science route also requires `message`: the complete substantive objection in
ordinary scientific language, without error codes or field-repair instructions.
Routes are `science`, `engineering` or `future`; mixed scientific
objections remain science. Only actual research-design `decision: revise`
is accepted. The controller preserves the full raw review verbatim and the
exact raw-finding-to-message mapping in its private audit. Check that every
substantive criticism survives this rendering; the helper validates coverage
but cannot prove semantic completeness. Do not fabricate a
different formal review schema. If no scientific finding exists, the controller
repairs engineering without waking the scientist to rewrite or fill forms.

## Review and stopping

Use unchanged official Policy, schemas, independent reviewer and review scope.
The scientist is a contributor, not that independent reviewer. Keep genuine
science objections; defer only future execution obligations to their actual gate.
Routing does not alter a verdict. Reuse saved review results.

The existing task history is authoritative: at most three formal revisions
after initial review unless a tighter bound applies. Engineering-only formal
reviews count; technical retries without a new review are separate usage.
All controller, scientist, reviewer and failed work count toward the shared
allowance. On pass, stop or exhaustion, deliver the latest science and actual
status. A policy-only task ends at research-design; a full study continues
through unchanged downstream references. Never reopen a completed gate.
