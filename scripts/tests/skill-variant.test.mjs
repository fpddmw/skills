import assert from 'node:assert/strict';
import { test } from 'node:test';
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, rmSync, symlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';

const script = resolve('scripts/skill-variant.mjs');
test('exports only pinned Git bytes, checks branch drift, verifies isolation and refuses overwrite', t => {
  const dir = mkdtempSync(join(tmpdir(), 'variant-'));
  t.after(() => rmSync(dir, {recursive:true, force:true}));
  const repo = join(dir, 'repo'); mkdirSync(repo);
  const git = (...args) => {
    const r = spawnSync('git', ['-C', repo, ...args], {encoding:'utf8'});
    assert.equal(r.status, 0, r.stderr); return r.stdout.trim();
  };
  git('init'); git('config','user.name','Fixture'); git('config','user.email','fixture@example.invalid');
  mkdirSync(join(repo,'tiangong-auto-research'));
  writeFileSync(join(repo,'tiangong-auto-research/SKILL.md'),'original');
  git('add','.'); git('commit','-m','original'); git('branch','original');
  const old = git('rev-parse','HEAD');
  git('checkout','-b','delegated');
  writeFileSync(join(repo,'tiangong-auto-research/SKILL.md'),'delegated');
  git('add','.'); git('commit','-m','delegated'); const next = git('rev-parse','HEAD');
  writeFileSync(join(repo,'tiangong-auto-research/SKILL.md'),'DIRTY MUST NOT LEAK');
  const run = (...args) => spawnSync(process.execPath,[script,...args,...(args[0]==='verify'?['--repo',repo]:[])],{encoding:'utf8'});
  const a = join(dir,'a'); const b = join(dir,'b');
  for (const [branch,commit,output,content] of [['original',old,a,'original'],['delegated',next,b,'delegated']]) {
    const r=run('export','--repo',repo,'--branch',branch,'--commit',commit,'--output',output);
    assert.equal(r.status,0,r.stderr);
    assert.equal(readFileSync(join(output,'tiangong-auto-research/SKILL.md'),'utf8'),content);
    const receipt=JSON.parse(readFileSync(join(output,'variant.json')));
    assert.equal(receipt.commit,commit); assert.equal(receipt.branch,branch);
    assert.equal(run('verify','--output',output,'--commit',commit).status,0);
  }
  assert.notEqual(run('export','--repo',repo,'--branch','original','--commit',next,'--output',join(dir,'wrong')).status,0);
  assert.notEqual(run('export','--repo',repo,'--branch','original','--commit',old,'--output',a).status,0);
  writeFileSync(join(b,'tiangong-auto-research/SKILL.md'),'tampered');
  assert.notEqual(run('verify','--output',b,'--commit',next).status,0);
  const forged=JSON.parse(readFileSync(join(b,'variant.json')));
  const digest=x=>createHash('sha256').update(x).digest('hex');
  forged.files[0].sha256=digest('tampered');
  forged.contentSha256=digest(JSON.stringify(forged.files));
  writeFileSync(join(b,'variant.json'),JSON.stringify(forged));
  assert.notEqual(run('verify','--output',b,'--commit',next).status,0);
  forged.commit='0'.repeat(40);writeFileSync(join(b,'variant.json'),JSON.stringify(forged));
  assert.notEqual(run('verify','--output',b,'--commit',forged.commit).status,0);
  writeFileSync(join(a,'tiangong-auto-research/extra.md'),'other arm');
  assert.notEqual(run('verify','--output',a,'--commit',old).status,0);
  symlinkSync('/etc/passwd',join(repo,'tiangong-auto-research/link'));
  git('add','.');git('commit','-m','unsafe link');
  assert.notEqual(run('export','--repo',repo,'--branch','delegated','--commit',git('rev-parse','HEAD'),'--output',join(dir,'unsafe')).status,0);
});
