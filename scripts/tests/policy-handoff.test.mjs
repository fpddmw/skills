import assert from 'node:assert/strict';
import { test } from 'node:test';
import { mkdtemp, mkdir, writeFile, readFile, cp, symlink, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { resolve, join } from 'node:path';
import { createHash } from 'node:crypto';
import { spawnSync } from 'node:child_process';

// Real copied installation and files; no provider, CLI, credentials or model calls.
const root = resolve('tiangong-auto-research');
const digest = bytes => createHash('sha256').update(bytes).digest('hex');
async function fixture(t) {
  const dir = await mkdtemp(join(tmpdir(), 'policy-handoff-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const installed = join(dir, 'installed');
  await cp(root, installed, { recursive: true });
  const workspace = join(dir, 'study'); await mkdir(workspace);
  async function file(name, content) {
    const bytes = typeof content === 'string' ? content : JSON.stringify(content);
    const path = join(workspace, name); await writeFile(path, bytes);
    return { path, sha256: digest(bytes) };
  }
  const request = await file('request.md', 'Explain when two competing mechanisms produce different responses. Null results are admissible.');
  const binding = await file('native-binding.json', {
    controllerSessionId: 'host-real-1', scientistSessionId: 'native-child-real-1',
    producerFamily: 'codex', model: 'configured-model', reasoningEffort: 'low',
  });
  const standards = await file('accepted-scientific-standards.md', 'Original scientific requirements, including contrary evidence and independent units.');
  const access = await file('scientific-tool-access.json', {schemaVersion:1, scientistSessionId:'native-child-real-1', transport:'native-tools', operations:['evidence_search','evidence_read'], instructions:'Call the evidence tools directly; send engineering failures to the controller.'});
  const context = await file('context-acceptance.json', {scientistSessionId:'native-child-real-1',transport:'separate-native-host',enabledSkills:[],engineeringTools:[],frameworkFilesReadable:false});
  const manifest = { schemaVersion: 3, workspace, phase: 'draft', binding, targetSessionId: 'native-child-real-1', request, standards:[standards], toolAccess:access, context, materials: [] };
  let runCount = 0;
  async function run(m = manifest) {
    const n = ++runCount; const input = join(workspace, `input-${n}.json`); const output = join(workspace, `handoff-${n}.json`);
    await writeFile(input, JSON.stringify(m));
    const result = spawnSync(process.execPath, [join(installed, 'scripts/policy_handoff.mjs'), '--manifest', input, '--output', output], { encoding: 'utf8' });
    return { ...result, output, packet: result.status === 0 ? JSON.parse(await readFile(output, 'utf8')) : null };
  }
  return { dir, installed, workspace, file, manifest, run };
}

test('installed handoff exposes only selected science, keeps exact source identity, and launches nothing', async t => {
  const f = await fixture(t);
  await f.file('engineering-secret.txt', 'DO_NOT_EXPOSE_SCHEMA_OR_SECRET');
  const evidence = await f.file('paper.txt', 'Observed relation and its uncertainty.');
  f.manifest.materials = [{ kind: 'evidence', ...evidence }];
  const r = await f.run(); assert.equal(r.status, 0, r.stderr);
  const audit = JSON.parse(await readFile(r.output+'.audit.json','utf8'));
  assert.equal(audit.targetSessionId, 'native-child-real-1');
  assert.equal(audit.model, 'configured-model');
  assert.equal(audit.request.sha256, f.manifest.request.sha256);
  assert.equal(r.packet.materials[0], 'Observed relation and its uncertainty.');
  assert.doesNotMatch(JSON.stringify(r.packet), /DO_NOT_EXPOSE_SCHEMA_OR_SECRET/);
  assert.equal(audit.phase, 'draft');
  assert.equal(audit.formalGateChanged, false);
  assert.deepEqual(r.packet.standards, []);
  assert.equal(audit.standards[0].sha256, f.manifest.standards[0].sha256);
  assert.deepEqual(Object.keys(r.packet).sort(), ['materials','prompt','request','standards','tools']);
  assert.doesNotMatch(JSON.stringify(r.packet), /native-child-real-1|host-real-1|configured-model|sha256|targetSessionId|formalGateChanged/);
  assert.ok(!JSON.stringify(r.packet).includes(f.workspace));
});

test('rejects stale scientific bytes, unintended recipient, same-session roles and unknown payload fields', async t => {
  const f = await fixture(t);
  let r = await f.run({ ...f.manifest, targetSessionId: 'different-child' });
  assert.notEqual(r.status, 0); assert.match(r.stderr, /RECIPIENT_MISMATCH/);
  r = await f.run({ ...f.manifest, engineeringPrompt: 'override scientist' });
  assert.notEqual(r.status, 0); assert.match(r.stderr, /UNKNOWN_FIELD/);
  const same = await f.file('same-session.json', { controllerSessionId: 'same', scientistSessionId: 'same', producerFamily: 'codex', model: 'configured-model', reasoningEffort: 'low' });
  r = await f.run({ ...f.manifest, binding: same, targetSessionId: 'same' });
  assert.notEqual(r.status, 0); assert.match(r.stderr, /SEPARATE_SESSIONS/);
  await writeFile(f.manifest.request.path, 'altered after binding');
  r = await f.run(); assert.notEqual(r.status, 0); assert.match(r.stderr, /HASH_MISMATCH/);
});

test('review routing is exhaustive and preserves scientific finding text without returning engineering instructions', async t => {
  const f = await fixture(t);
  const review = await f.file('review.json', { schemaVersion: 1, role: 'research-design', decision: 'revise', packetSha256: 'a'.repeat(64), findings: [
    { code: 'MECHANISM', severity: 'warning', message: 'The crossed control does not separate the competing source mechanisms.', evidenceIds: ['control-1'] },
    { code: 'PENDING', severity: 'note', message: 'Bind future code at pilot.', evidenceIds: ['model-1'] },
    { code: 'SCHEMA', severity: 'warning', message: 'Repair object locator syntax.', evidenceIds: ['object-1'] },
  ], boundedRecommendation: 'Revise scientific design; preserve future obligations.' });
  const prior = await f.file('proposal.md', 'Current scientific proposal.');
  const m = { ...f.manifest, phase: 'revise', revision: 1, materials: [{ kind: 'proposal', ...prior }], review,
    findingRoutes: [ { index: 0, route: 'science', reason: 'Changes identifiability.', message:'The crossed control does not separate the competing source mechanisms.' }, { index: 1, route: 'future', reason: 'Implementation is due at pilot.' }, { index: 2, route: 'engineering', reason: 'Locator serialization.' } ] };
  const r = await f.run(m); assert.equal(r.status, 0, r.stderr);
  assert.deepEqual(r.packet.scientificFeedback, ['The crossed control does not separate the competing source mechanisms.']);
  const audit=JSON.parse(await readFile(r.output+'.audit.json','utf8'));
  assert.equal(audit.review.routes.length, 3);
  assert.equal(audit.review.sha256, review.sha256);
  assert.deepEqual(audit.review.raw,JSON.parse(await readFile(review.path)));
  assert.doesNotMatch(JSON.stringify(r.packet), /MECHANISM|control-1|packetSha256|decision|revision/);
  const absent=await f.run({...m,findingRoutes:m.findingRoutes.map(({message,...x})=>x)});
  assert.notEqual(absent.status,0);assert.match(absent.stderr,/SCIENCE_MESSAGE/);
  assert.doesNotMatch(JSON.stringify(r.packet.scientificFeedback), /Repair object locator syntax/);
  assert.doesNotMatch(JSON.stringify(r.packet), /Locator serialization|Implementation is due at pilot|Repair object locator syntax/);
  for (const routes of [m.findingRoutes.slice(1), [...m.findingRoutes, m.findingRoutes[0]], m.findingRoutes.map(x => ({ ...x, index: x.index + 1 }))]) {
    const bad = await f.run({ ...m, findingRoutes: routes }); assert.notEqual(bad.status, 0); assert.match(bad.stderr, /FINDING_COVERAGE/);
  }
  const stop = await f.file('stop.json', { ...JSON.parse(await readFile(review.path)), decision: 'stop' });
  const bad = await f.run({ ...m, review: stop }); assert.notEqual(bad.status, 0); assert.match(bad.stderr, /NOT_REVISE/);
  const over = await f.run({ ...m, revision: 4 }); assert.notEqual(over.status, 0); assert.match(over.stderr, /REVISION_LIMIT/);
  const missing = await f.run({ ...m, revision: undefined }); assert.notEqual(missing.status, 0); assert.match(missing.stderr, /REVISION_LIMIT/);
});

test('rejects binary source documents and draft material contaminated by a prior proposal', async t => {
  const f = await fixture(t);
  const pdf = await f.file('source.pdf', '%PDF-1.7 raw source');
  let bad = await f.run({...f.manifest, materials:[{kind:'evidence', ...pdf}]});
  assert.notEqual(bad.status,0); assert.match(bad.stderr,/PARSED_TEXT_REQUIRED/);
  const prior = await f.file('old-answer.md','Another experimental arm answer');
  bad = await f.run({...f.manifest, materials:[{kind:'proposal', ...prior}]});
  assert.notEqual(bad.status,0); assert.match(bad.stderr,/MATERIAL_PHASE/);
});

test('engineering projection can never be sent back as a scientist translation task', async t => {
  const f = await fixture(t);
  const proposal = await f.file('proposal.md', 'Distinguish source reduction and transformation.');
  const translation = await f.file('design.json', { claims: ['source reduction'], controls: ['separate transformation'] });
  const r = await f.run({ ...f.manifest, phase: 'check-translation', materials: [{ kind: 'proposal', ...proposal }, { kind: 'translation', ...translation }] });
  assert.notEqual(r.status, 0); assert.match(r.stderr,/SCIENTIST_NO_ENGINEERING/);
  const bad = await f.run({ ...f.manifest, materials: [{ kind: 'translation', ...translation }] });
  assert.notEqual(bad.status, 0); assert.match(bad.stderr, /MATERIAL_PHASE/);
});

test('goal-only draft retains usable tools without mandatory method preloading', async t => {
  const f = await fixture(t);
  for (const standards of [undefined, []]) {
    const accepted=await f.run({...f.manifest,standards});assert.equal(accepted.status,0,accepted.stderr);assert.deepEqual(accepted.packet.standards,[]);
  }
  let bad=await f.run({...f.manifest,toolAccess:undefined});assert.notEqual(bad.status,0);assert.match(bad.stderr,/DIRECT_TOOLS_REQUIRED/);
  for (const changes of [{scientistSessionId:'wrong-child'},{operations:['evidence_search','ar_design']},{transport:'controller-message'},{operations:['evidence_read']}]) {
    const access=await f.file('bad-access.json',{schemaVersion:1,scientistSessionId:'native-child-real-1',transport:'native-tools',operations:['evidence_search','evidence_read'],instructions:'Direct caller-controlled evidence access.',...changes});
    bad=await f.run({...f.manifest,toolAccess:access});assert.notEqual(bad.status,0);assert.match(bad.stderr,/DIRECT_TOOLS_REQUIRED/);
  }
});

test('old handoffs fail clearly instead of silently exposing framework bookkeeping', async t => {
  const f=await fixture(t);
  for(const schemaVersion of [1,2]) {
    const bad=await f.run({...f.manifest,schemaVersion});
    assert.notEqual(bad.status,0);assert.match(bad.stderr,/HANDOFF_VERSION/);
  }
});

test('accepts declared scientific skills while excluding engineering context', async t => {
  const f=await fixture(t);
  const missing=await f.run({...f.manifest,context:undefined});
  assert.notEqual(missing.status,0);assert.match(missing.stderr,/CONTEXT_ISOLATION/);
  for(const changes of [{enabledSkills:['openai-docs']},{engineeringTools:['engineering_read']},{frameworkFilesReadable:true},{scientistSessionId:'another-session'}]) {
    const context=await f.file('bad-context.json',{scientistSessionId:'native-child-real-1',transport:'separate-native-host',enabledSkills:[],engineeringTools:[],frameworkFilesReadable:false,...changes});
    const bad=await f.run({...f.manifest,context});
    assert.notEqual(bad.status,0);assert.match(bad.stderr,/CONTEXT_ISOLATION/);
  }
  const accepted=await f.run();assert.equal(accepted.status,0,accepted.stderr);
  assert.doesNotMatch(JSON.stringify(accepted.packet),/separate-native-host|frameworkFilesReadable|enabledSkills|engineeringTools/);
  const scienceContext={scientistSessionId:'native-child-real-1',transport:'separate-native-host',enabledSkills:['scientific-literature-search'],scientificSkills:[{name:'scientific-literature-search',sha256:'a'.repeat(64)}],engineeringTools:[],frameworkFilesReadable:false};
  const withSkills=await f.run({...f.manifest,context:await f.file('science-context.json',scienceContext)});
  assert.equal(withSkills.status,0,withSkills.stderr);
  assert.equal(withSkills.packet.standards[0],accepted.packet.standards[0]);
  assert.doesNotMatch(JSON.stringify(withSkills.packet),/scientificSkills|enabledSkills|sha256/);
  for(const changes of [{enabledSkills:['unexpected-skill']},{scientificSkills:[{name:'scientific-literature-search',sha256:'unverified'}]}]) {
    const bad=await f.run({...f.manifest,context:await f.file('unreviewed-skill.json',{...scienceContext,...changes})});
    assert.notEqual(bad.status,0);assert.match(bad.stderr,/CONTEXT_ISOLATION/);
  }
});

test('rejects control-store, out-of-workspace and symlink reads, and never overwrites an output', async t => {
  const f = await fixture(t);
  await mkdir(join(f.workspace, '.tiangong-research'));
  const forbiddenPath = join(f.workspace, '.tiangong-research', 'object.txt'); await writeFile(forbiddenPath, 'internal');
  let r = await f.run({ ...f.manifest, materials: [{ kind: 'evidence', path: forbiddenPath, sha256: digest('internal') }] });
  assert.notEqual(r.status, 0); assert.match(r.stderr, /CONTROL_PATH/);
  const outside = join(f.dir, 'outside.txt'); await writeFile(outside, 'outside');
  r = await f.run({ ...f.manifest, request: { path: outside, sha256: digest('outside') } });
  assert.notEqual(r.status, 0); assert.match(r.stderr, /OUTSIDE_WORKSPACE/);
  const link = join(f.workspace, 'linked.txt'); await symlink(f.manifest.request.path, link);
  r = await f.run({ ...f.manifest, request: { path: link, sha256: f.manifest.request.sha256 } });
  assert.notEqual(r.status, 0); assert.match(r.stderr, /SYMLINK/);
  const input = join(f.workspace, 'retry.json'); await writeFile(input, JSON.stringify(f.manifest));
  const output = join(f.workspace, 'kept.json'); await writeFile(output, 'KEEP');
  const retry = spawnSync(process.execPath, [join(f.installed, 'scripts/policy_handoff.mjs'), '--manifest', input, '--output', output], { encoding: 'utf8' });
  assert.notEqual(retry.status, 0); assert.equal(await readFile(output, 'utf8'), 'KEEP');
});

test('all pre-policy entrances route to the installed delegation reference and packaged prompts', async t => {
  const f = await fixture(t);
  const ref = join(f.installed, 'references/policy-delegation.md');
  for (const entry of ['SKILL.md', 'references/scientific-design.md', 'references/publication-policy.md']) {
    const body = await readFile(join(f.installed, entry), 'utf8');
    const links = [...body.matchAll(/\[[^\]]+\]\(([^\s)]+)\)/g)].map(x => resolve(join(f.installed, entry, '..'), x[1].split('#')[0]));
    assert.ok(links.includes(ref), `Missing installed role route from ${entry}`);
  }
  for (const role of ['controller', 'scientist']) assert.ok((await readFile(join(f.installed, `assets/policy-delegation/${role}.md`), 'utf8')).trim().length > 0);
});

test('native scientific session retries technical failures without creating a new author', () => {
  const result=spawnSync('python3',['scripts/tests/native-scientist-check.py'],{encoding:'utf8'});
  assert.equal(result.status,0,result.stdout+result.stderr);
});


test('copied scientific skills provide local method guidance reachable from the author packet', async t => {
  const f = await fixture(t);
  const science = join(f.dir, 'science');
  const catalog = join(science, '.agents/skills');
  await mkdir(catalog, { recursive: true });
  await cp(join(f.installed, 'assets/policy-delegation/scientific-skills'), catalog, { recursive: true });
  const method = join(catalog, 'scientific-research-methods');
  const guidance = join(method, 'references/research-guidance.md');
  const body = await readFile(guidance, 'utf8');
  assert.ok(body.trim().length > 0);
  const links = (text, cwd) => [...text.matchAll(/\[[^\]]+\]\(([^\s)]+)\)/g)]
    .map(x => resolve(cwd, x[1].split('#')[0]));
  const entryLinks = links(await readFile(join(method, 'SKILL.md'), 'utf8'), method);
  assert.ok(entryLinks.includes(guidance), 'Method skill must reach its packaged reference');
  const result = await f.run();
  assert.equal(result.status, 0, result.stderr);
  const authorLinks = links(result.packet.prompt, science);
  assert.ok(authorLinks.includes(guidance), 'Initial author message must expose the local reference');
  for (const target of [...entryLinks, ...authorLinks]) {
    assert.ok(target.startsWith(catalog + '/'), 'Scientific links stay in the copied resource catalog');
    assert.ok((await readFile(target, 'utf8')).trim().length > 0);
  }
  assert.deepEqual(result.packet.standards, []);
  assert.ok(!result.packet.prompt.includes(body), 'The long reference remains an optional local read');
});
