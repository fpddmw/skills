#!/usr/bin/env node
// Native-host working messages only. No model, network, CLI or gate mutation.
import { readFile, writeFile, lstat, realpath, unlink } from 'node:fs/promises';
import { resolve, relative, dirname, isAbsolute, sep, extname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createHash } from 'node:crypto';

const hash = bytes => createHash('sha256').update(bytes).digest('hex');
const fail = (code, message) => { throw new Error(`${code}: ${message}`); };
function fields(value, allowed) {
  if (!value || typeof value !== 'object' || Array.isArray(value)) fail('INVALID_OBJECT', 'Expected object');
  for (const key of Object.keys(value)) if (!allowed.includes(key)) fail('UNKNOWN_FIELD', key);
}
function nonempty(value) { return typeof value === 'string' && value.trim().length > 0; }
async function safePath(path, workspace, output = false) {
  if (!isAbsolute(path) || resolve(path) !== path) fail('INVALID_PATH', 'Use absolute canonical paths');
  const rel = relative(workspace, path);
  if (!rel || rel === '..' || rel.startsWith(`..${sep}`) || isAbsolute(rel)) fail('OUTSIDE_WORKSPACE', 'Path must be inside the working directory');
  if (rel.split(sep).some(x => ['.tiangong-research', '.git', '.codex', '.agents'].includes(x))) fail('CONTROL_PATH', 'Use exported working copies');
  const parts = rel.split(sep); let current = workspace;
  for (let i = 0; i < parts.length; i++) {
    current = resolve(current, parts[i]);
    if (output && i === parts.length - 1) break;
    const stat = await lstat(current);
    if (stat.isSymbolicLink()) fail('SYMLINK', 'Links are not accepted');
    if (i < parts.length - 1 && !stat.isDirectory()) fail('INVALID_PATH', 'Parent must be a directory');
    if (i === parts.length - 1 && !stat.isFile()) fail('INVALID_PATH', 'Input must be a regular file');
  }
  return path;
}
async function main() {
  const argv = process.argv.slice(2);
  if (argv.length !== 4 || argv[0] !== '--manifest' || argv[2] !== '--output') fail('USAGE', '--manifest FILE --output NEW_FILE');
  const input = resolve(argv[1]);
  if ((await lstat(input)).isSymbolicLink()) fail('SYMLINK', 'Manifest cannot be a link');
  const m = JSON.parse(await readFile(input, 'utf8'));
  fields(m, ['schemaVersion','workspace','phase','binding','targetSessionId','request','materials','review','findingRoutes','revision']);
  if (m.schemaVersion !== 1 || !['draft','revise','check-translation'].includes(m.phase)) fail('INVALID_MANIFEST', 'Unknown version or phase');
  if (!isAbsolute(m.workspace) || await realpath(m.workspace) !== m.workspace) fail('INVALID_WORKSPACE', 'Use a canonical working directory');
  await safePath(input,m.workspace);
  const output = await safePath(resolve(argv[3]),m.workspace,true);
  async function load(ref, material = false) {
    fields(ref, material ? ['path','sha256','kind'] : ['path','sha256']);
    if (!/^[a-f0-9]{64}$/.test(ref.sha256)) fail('INVALID_HASH', 'Expected raw-byte SHA-256');
    await safePath(ref.path,m.workspace);
    if (!['.txt','.md','.json','.csv','.tsv','.yaml','.yml','.toml'].includes(extname(ref.path).toLowerCase())) fail('PARSED_TEXT_REQUIRED', 'Supply parsed text, not PDF/HTML or office source documents');
    const bytes = await readFile(ref.path);
    if (hash(bytes) !== ref.sha256) fail('HASH_MISMATCH', 'Input bytes changed');
    let content;
    try { content = new TextDecoder('utf-8',{fatal:true}).decode(bytes); } catch { fail('PARSED_TEXT_REQUIRED','Input is not UTF-8 text'); }
    if (content.startsWith('%PDF-') || content.includes('\0')) fail('PARSED_TEXT_REQUIRED','Binary source document');
    return {...ref, content};
  }
  const binding = JSON.parse((await load(m.binding)).content);
  fields(binding,['controllerSessionId','scientistSessionId','producerFamily','model','reasoningEffort']);
  if (!Object.values(binding).every(nonempty) || Object.keys(binding).length !== 5) fail('INVALID_BINDING','Record the actual native identities and task model');
  if (binding.controllerSessionId === binding.scientistSessionId) fail('SEPARATE_SESSIONS','Controller and scientist must differ');
  if (m.targetSessionId !== binding.scientistSessionId) fail('RECIPIENT_MISMATCH','Resume the bound scientific contributor');
  const request = await load(m.request);
  if (!Array.isArray(m.materials)) fail('INVALID_MATERIALS','Expected explicit allowlist');
  const allowed = m.phase === 'draft' ? ['evidence'] : m.phase === 'revise' ? ['evidence','proposal'] : ['proposal','translation'];
  if (m.materials.some(x => !allowed.includes(x.kind))) fail('MATERIAL_PHASE','Unexpected material for phase');
  const materials = await Promise.all(m.materials.map(x => load(x,true)));
  for (const kind of m.phase === 'check-translation' ? ['proposal','translation'] : m.phase === 'revise' ? ['proposal'] : []) {
    if (materials.filter(x=>x.kind===kind).length !== 1) fail('MATERIAL_PHASE',`Exactly one ${kind} required`);
  }
  const packet = {schemaVersion:1, authority:'working-handoff-only', formalGateChanged:false,
    phase:m.phase, ...binding, targetSessionId:m.targetSessionId, binding:m.binding, request, materials};
  let audit;
  if (m.phase === 'revise') {
    if (!Number.isInteger(m.revision) || m.revision < 1 || m.revision > 3) fail('REVISION_LIMIT','Supply the task-wide revision ordinal 1..3 from existing run history');
    const source = await load(m.review); const review = JSON.parse(source.content);
    if (review.role !== 'research-design' || review.decision !== 'revise') fail('NOT_REVISE','Only an actual research-design revise enters this path');
    if (!Array.isArray(review.findings) || !/^[a-f0-9]{64}$/.test(review.packetSha256)) fail('INVALID_REVIEW','Need findings and exact formal packet identity');
    if (!Array.isArray(m.findingRoutes) || m.findingRoutes.length !== review.findings.length) fail('FINDING_COVERAGE','Route every finding once');
    const seen = new Set();
    for (const route of m.findingRoutes) {
      fields(route,['index','route','reason']);
      if (!Number.isInteger(route.index) || route.index < 0 || route.index >= review.findings.length || seen.has(route.index)) fail('FINDING_COVERAGE','Invalid or duplicated finding index');
      if (!['science','engineering','future'].includes(route.route) || !nonempty(route.reason)) fail('INVALID_ROUTE','Route and rationale required');
      seen.add(route.index);
    }
    packet.revision = m.revision;
    packet.scientificFeedback = {decision:review.decision, findings:m.findingRoutes.filter(x=>x.route==='science').map(x=>({index:x.index,finding:review.findings[x.index]}))};
    audit = {path:source.path,sha256:source.sha256,packetSha256:review.packetSha256,routes:m.findingRoutes};
    packet.reviewAudit = {sha256:source.sha256,packetSha256:review.packetSha256};
  } else if (m.review !== undefined || m.findingRoutes !== undefined || m.revision !== undefined) fail('MATERIAL_PHASE','Review fields are only for revision');
  const promptPath = resolve(dirname(fileURLToPath(import.meta.url)), '../assets/policy-delegation/scientist.md');
  packet.prompt = await readFile(promptPath,'utf8');
  packet.prompt += m.phase === 'check-translation'
    ? '\nCompare scientific meaning of the exact proposal and translation. Return their SHA-256 values, faithful or changes-needed, and concrete discrepancies. This is not independent review or gate approval.'
    : m.phase === 'revise' ? '\nAddress the supplied scientific findings in the same research proposal. Explain each substantive change and any remaining disagreement. An empty scientific list requires no invented scientific rewrite.'
    : '\nDevelop the research proposal from this public request and allowed evidence. Return the scientific proposal and any targeted material requests.';
  const auditPath = output+'.audit.json';
  if(audit) await writeFile(auditPath,JSON.stringify(audit,null,2)+'\n',{flag:'wx',mode:0o600});
  try { await writeFile(output,JSON.stringify(packet,null,2)+'\n',{flag:'wx',mode:0o600}); }
  catch(error) { if(audit) await unlink(auditPath); throw error; }
  process.stdout.write(JSON.stringify({output,sha256:hash(await readFile(output)),auditPath:audit?auditPath:null,formalGateChanged:false})+'\n');
}
main().catch(error=>{process.stderr.write(error.message+'\n');process.exitCode=1;});
