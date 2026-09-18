#!/usr/bin/env node
// Export committed skill bytes; never checkout a branch in a running workspace.
import { execFileSync } from 'node:child_process';
import { mkdirSync, readFileSync, writeFileSync, readdirSync, lstatSync, realpathSync, rmSync } from 'node:fs';
import { resolve, join, dirname, relative, sep } from 'node:path';
import { createHash } from 'node:crypto';
const hash = data => createHash('sha256').update(data).digest('hex');
const skill = 'tiangong-auto-research';
const fail = message => { throw new Error(message); };
function args() {
  const [mode,...rest]=process.argv.slice(2); const a={mode};
  if (!['export','verify'].includes(mode) || rest.length%2) fail('Use export --repo PATH --branch NAME --commit SHA --output NEW_DIR, or verify --output DIR --commit SHA');
  for(let i=0;i<rest.length;i+=2) {
    const key=rest[i].slice(2);
    if(!['repo','branch','commit','output'].includes(key) || !rest[i].startsWith('--') || key in a) fail('Unknown/duplicate argument');
    a[key]=rest[i+1];
  }
  if(!a.output || !/^[a-f0-9]{40}$/.test(a.commit)) fail('An exact full commit and output are required');
  a.output=resolve(a.output); return a;
}
function inventory(root) {
  const files=[];
  function walk(dir) {
    for(const name of readdirSync(dir).sort()) {
      const path=join(dir,name), stat=lstatSync(path);
      if(stat.isSymbolicLink()) fail('Symlink in variant');
      if(stat.isDirectory()) walk(path);
      else if(stat.isFile()) files.push({path:relative(root,path).split(sep).join('/'),sha256:hash(readFileSync(path))});
      else fail('Non-regular variant object');
    }
  }
  walk(root); return files;
}
export function verifyVariant(output, commit, repo) {
  if (!repo) fail('A trusted repository is required for Git provenance verification');
  const git=(...argv)=>execFileSync('git',['-C',resolve(repo),...argv],{maxBuffer:32*1024*1024});
  const tree=git('rev-parse','--verify',`${commit}:${skill}`).toString().trim();
  if(realpathSync(output)!==output) fail('Noncanonical variant directory');
  if(lstatSync(join(output,'variant.json')).isSymbolicLink()) fail('Symlink receipt');
  const manifest=JSON.parse(readFileSync(join(output,'variant.json'),'utf8'));
  if(manifest.schemaVersion!==1 || manifest.commit!==commit) fail('Variant commit mismatch');
  const all=inventory(output);
  if(all.some(x=>x.path!=='variant.json' && !x.path.startsWith(skill+'/'))) fail('Unexpected files outside selected skill');
  const files=all.filter(x=>x.path!=='variant.json');
  if(JSON.stringify(files)!==JSON.stringify(manifest.files) || hash(JSON.stringify(files))!==manifest.contentSha256) fail('Variant bytes changed');
  if(manifest.skillTree!==tree) fail('Git tree mismatch');
  const committed=git('ls-tree','-rz',commit,'--',skill).toString().split('\0').filter(Boolean).map(line=>{
    const match=/^(100644|100755) blob ([a-f0-9]{40})\t(.+)$/.exec(line);
    if(!match) fail('Unsafe committed entry');
    return {path:match[3],sha256:hash(git('cat-file','blob',match[2]))};
  });
  committed.sort((a,b)=>a.path<b.path?-1:a.path>b.path?1:0);
  const sorted=[...files].sort((a,b)=>a.path<b.path?-1:a.path>b.path?1:0);
  if(JSON.stringify(committed)!==JSON.stringify(sorted)) fail('Variant does not match committed Git bytes');
  return manifest;
}
function main() {
  const a=args();
  if(a.mode==='verify') {
    const m=verifyVariant(a.output,a.commit,a.repo);
    process.stdout.write(JSON.stringify({verified:true,commit:m.commit,contentSha256:m.contentSha256})+'\n');return;
  }
  if(!a.repo || !a.branch || a.branch.startsWith('-')) fail('Repository and local branch required');
  const git=(...argv)=>execFileSync('git',['-C',resolve(a.repo),...argv],{maxBuffer:32*1024*1024});
  git('check-ref-format','--branch',a.branch);
  const observed=git('rev-parse','--verify',`refs/heads/${a.branch}^{commit}`).toString().trim();
  if(observed!==a.commit) fail('Branch moved or does not match the frozen commit');
  const tree=git('rev-parse',`${a.commit}:${skill}`).toString().trim();
  const entries=git('ls-tree','-rz',a.commit,'--',skill).toString().split('\0').filter(Boolean).map(line=>{
    const match=/^(100644|100755) blob ([a-f0-9]{40})\t(.+)$/.exec(line);
    if(!match || !match[3].startsWith(skill+'/') || match[3].split('/').some(x=>['..','.'].includes(x))) fail('Unsafe Git skill entry');
    return {mode:match[1],oid:match[2],path:match[3]};
  });
  if(!entries.some(x=>x.path===skill+'/SKILL.md')) fail('Missing skill entry');
  if(realpathSync(dirname(a.output))!==dirname(a.output)) fail('Output parent must be canonical');
  mkdirSync(a.output,{mode:0o700});
  try {
    for(const entry of entries) {
      const path=join(a.output,entry.path); mkdirSync(dirname(path),{recursive:true});
      writeFileSync(path,git('cat-file','blob',entry.oid),{flag:'wx',mode:entry.mode==='100755'?0o755:0o644});
    }
    const files=inventory(a.output);
    const manifest={schemaVersion:1,branch:a.branch,commit:a.commit,skillTree:tree,
      contentSha256:hash(JSON.stringify(files)),files};
    writeFileSync(join(a.output,'variant.json'),JSON.stringify(manifest,null,2)+'\n',{flag:'wx',mode:0o600});
    verifyVariant(a.output,a.commit,a.repo);
    process.stdout.write(JSON.stringify({output:a.output,commit:a.commit,skillTree:tree,contentSha256:manifest.contentSha256})+'\n');
  } catch(error) { rmSync(a.output,{recursive:true,force:true});throw error; }
}
main();
