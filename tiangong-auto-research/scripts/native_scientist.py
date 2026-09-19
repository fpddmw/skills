"""Parent-controlled native scientist with scientific skills and direct resources."""
from pathlib import Path
import json,threading,time,os,stat,uuid,hashlib,subprocess

class Scientist:
    def __init__(self,m,host):
        self.host=host;self.m=m;self.run=Path(m['run']);self.p=None;self.tid=None;self.turn=None
        self.state='not_started';self.final='';self.usage={};self.seen_help=set();self.version=0
        self.delivered_version=-1;self.stopping=threading.Event();self.lock=threading.RLock()
        self.reader=None;self.receipt=self.run/'scientist-session.json'
        self.segment_id=uuid.uuid4().hex;self.prior_segments=[]
    def persist(self):
        tmp=self.receipt.with_suffix('.tmp')
        value={'thread_id':self.tid,'state':self.state,'turn_id':self.turn,'usage':self.usage,'version':self.version,'last_response':self.final,
               'segment_id':self.segment_id,'prior_segments':self.prior_segments,
               'transport':'separate official native app-server; parent-controlled session, not built-in spawn'}
        tmp.write_text(json.dumps(value,ensure_ascii=False,indent=2)+'\n');tmp.replace(self.receipt)
    def _save(self,path,value):
        path=Path(path);temp=path.with_suffix(path.suffix+'.tmp')
        temp.write_text(json.dumps(value,ensure_ascii=False,indent=2)+'\n');temp.replace(path)
    def _snapshot(self):
        thread=self.p.request('thread/read',{'threadId':self.tid,'includeTurns':True})['thread']
        if thread['id']!=self.tid:raise RuntimeError('Native thread identity differs')
        if thread.get('historyMode','legacy')!='legacy':raise RuntimeError('This pinned adapter expects full legacy history')
        turns=thread.get('turns',[])
        active=[x for x in turns if x.get('status')=='inProgress']
        self.turn=active[-1]['id'] if active else (turns[-1]['id'] if turns else None)
        self.state='running' if active else 'idle'
        if not active:
            messages=[x for t in turns for x in t.get('items',[]) if x.get('type')=='agentMessage' and x.get('phase') in (None,'final','final_answer')]
            if messages:self.final=messages[-1].get('text','')
        return turns
    @staticmethod
    def _matches(turns,message):
        return sum(1 for t in turns for x in t.get('items',[]) if x.get('type')=='userMessage' and
                   ''.join(c.get('text','') for c in x.get('content',[]) if c.get('type')=='text')==message)
    def _finish_pending(self,pending,status):
        folder=self.run/'scientist-deliveries';folder.mkdir(exist_ok=True)
        pending=dict(pending,status=status)
        self._save(folder/(pending['id']+'.json'),pending)
        (self.run/'scientist-pending.json').unlink(missing_ok=True)
        if pending.get('initial') and status=='accepted':
            self._save(self.run/'science-started.json',{'thread_id':self.tid,'delivery_id':pending['id']})
        self.persist()
    def _recover_pending(self):
        path=self.run/'scientist-pending.json'
        if not path.exists():return None
        pending=json.loads(path.read_text());turns=self._snapshot()
        if pending['thread_id']!=self.tid:raise RuntimeError('Pending delivery belongs to another thread')
        if self._matches(turns,pending['message'])>pending['before_matches']:
            self._finish_pending(pending,'accepted');return pending
        # A stopped old server plus the same stored thread gives a bounded retry
        # opportunity. A live/unknown old server may still accept the original.
        pid=pending.get('server_pid');exited=False
        if pid:
            try:os.kill(pid,0)
            except ProcessLookupError:exited=True
            except PermissionError:pass
        if exited:
            self._finish_pending(pending,'not_received');return None
        raise RuntimeError('Native delivery remains uncertain; original input is retained for same-thread recovery')
    def start(self):
        if not self.p or self.state=='disconnected':
            if self.p:
                self.stopping.set()
                if self.reader:self.reader.join(timeout=3)
                self.p.close_after_terminal()
            self.stopping=threading.Event()
            self.p=self.host.rpc(self.run/'manifest.json',science_only=True)
            if self.receipt.exists():
                old=json.loads(self.receipt.read_text());self.tid=old['thread_id']
                self.prior_segments=old.get('prior_segments',[])
                if old.get('segment_id') and old['segment_id'] not in {x.get('segment_id') for x in self.prior_segments}:
                    self.prior_segments.append({'segment_id':old['segment_id'],'usage':old.get('usage',{})})
                self.segment_id=uuid.uuid4().hex;self.usage={}
                self.final=old.get('last_response','');self.version=old.get('version',0)
                self.p.request('thread/resume',{'threadId':self.tid,'cwd':self.m['science']})
                self._snapshot()
            else:
                self.tid=self.p.request('thread/start',{'cwd':self.m['science'],'historyMode':'legacy'})['thread']['id']
                self.state='idle'
            self.persist()
            self.reader=threading.Thread(target=self.read_events,daemon=True);self.reader.start()
        # Retry initial preparation even when the native process already exists.
        with self.lock:
            recovered=self._recover_pending()
            if not (self.run/'science-started.json').exists():
                self._send(self.initial_message(),initial=True)
        return {'thread_id':self.tid,'state':self.state}
    def initial_message(self):
        # Reuse the installed skill's validated private-to-scientific renderer.
        catalog=json.loads((self.run/'scientist-skills-readiness.json').read_text())
        inventory=json.loads((self.run/'scientist-mcp-readiness.json').read_text())
        parent=json.loads((self.run/'receipt.json').read_text())['thread_id']
        cfg=self.host.settings(self.m['science'],self.run/'manifest.json',science_only=True)
        fs=cfg['permissions.science.filesystem']
        framework=Path(self.m['framework'])
        visible=any(framework.is_relative_to(Path(path)) for path,mode in fs.items()
                    if path.startswith('/') and mode in ('read','write'))
        if fs.get(':root')!='deny':visible=True
        folder=self.run/'private/handoff';folder.mkdir(exist_ok=True)
        def document(name,value):
            path=folder/name
            raw=(value if isinstance(value,str) else json.dumps(value,ensure_ascii=False)).encode()
            if path.exists():
                if path.read_bytes()!=raw:raise RuntimeError('Initial handoff source changed')
            else:
                with path.open('xb') as f:f.write(raw)
            return {'path':str(path),'sha256':hashlib.sha256(raw).hexdigest()}
        science=Path(self.m['science'])
        for name,key in [('question.md','request_sha256'),('requirements.md','requirements_sha256')]:
            if hashlib.sha256((science/name).read_bytes()).hexdigest()!=self.m['inputs'][key]:
                raise ValueError('Frozen scientific contract changed')
        binding=document('binding.json',{'controllerSessionId':parent,'scientistSessionId':self.tid,'producerFamily':'codex','model':self.m['model'],'reasoningEffort':self.m['effort']})
        context=document('context.json',{'scientistSessionId':self.tid,'transport':'separate-native-host',
            'enabledSkills':[x['name'] for row in catalog['data'] for x in row['skills'] if x.get('enabled')],
            'scientificSkills':[{'name':x['name'],'sha256':x['sha256']} for x in self.m.get('scientific_skills',[])],
            'engineeringTools':[x.get('name','configured-server') for x in inventory.get('data',[])],
            'frameworkFilesReadable':visible})
        access=document('tools.json',{'schemaVersion':1,'scientistSessionId':self.tid,'transport':'read-only-client',
            'operations':['evidence_search','evidence_read'],'instructions':'科研资源可通过已提供的 skills 使用，调用与求助用法见 tools/usage.txt。笔记可保存在 notes/。'})
        manifest={'schemaVersion':3,'workspace':str(self.run),'phase':'draft','binding':binding,'context':context,
            'targetSessionId':self.tid,'request':document('question.md',(science/'question.md').read_text()),
            'standards':[document('requirements.md',(science/'requirements.md').read_text())],
            'toolAccess':access,'materials':[]}
        document('input.json',manifest);output=folder/('science-'+uuid.uuid4().hex+'.json')
        result=subprocess.run([self.host.NODE,str(framework/'scripts/policy_handoff.mjs'),'--manifest',str(folder/'input.json'),'--output',str(output)],capture_output=True,text=True)
        if result.returncode:raise RuntimeError('Scientific context handoff rejected: '+result.stderr[:1000])
        packet=json.loads(output.read_text())
        return '\n\n'.join([packet['prompt'],packet['request'],packet['tools'],*packet['materials']])
    def send(self,message):
        if not self.p:raise ValueError('Start the scientific session first')
        if self.m.get('official_workspace'):
            root=Path(self.m['official_workspace'])/'.tiangong-research/projects'
            reviews=[json.loads(x.read_text()) for x in root.glob('*/scientific/reviews/research-design/*.json')]
            if len(reviews)>=4 or any(x.get('decision') in ('pass','stop') for x in reviews):
                raise ValueError('Research is terminal; preserve completed work')
        with self.lock:
            recovered=self._recover_pending()
            if recovered and recovered['message']==message:
                return {'thread_id':self.tid,'state':self.state,'recovered':True}
            return self._send(message)
    def _send(self,message,initial=False):
        if not isinstance(message,str) or not message.strip():raise ValueError('Expected a message')
        turns=self._snapshot()
        pending={'id':uuid.uuid4().hex,'thread_id':self.tid,'message':message,
                 'before_matches':self._matches(turns,message),'initial':initial,
                 'server_pid':getattr(getattr(self.p,'process',None),'pid',None)}
        self._save(self.run/'scientist-pending.json',pending)
        method='turn/steer' if self.state=='running' else 'turn/start'
        args={'threadId':self.tid,'input':[{'type':'text','text':message}]}
        if method=='turn/steer':args['expectedTurnId']=self.turn
        try:
            result=self.p.request(method,args)
        except Exception as exc:
            # A negative RPC response is a confirmed rejection; timeouts may
            # have succeeded. Read the native history before deciding to retry.
            if str(exc).startswith('Native RPC failed ('):
                self._finish_pending(pending,'rejected');raise
            try:recovered=self._recover_pending()
            except Exception:raise exc
            if not recovered:raise exc
            return {'thread_id':self.tid,'state':self.state,'recovered':True}
        if method=='turn/start':self.turn=result['turn']['id'];self.final=''
        self.state='running';self._finish_pending(pending,'accepted')
        return {'thread_id':self.tid,'state':self.state}
    def read_events(self):
        with (self.run/'scientist-native-events.jsonl').open('a') as log:
            while not self.stopping.is_set():
                event=self.p.event(1)
                if not event:continue
                log.write(json.dumps(event,ensure_ascii=False)+'\n');log.flush()
                q=event.get('params',{});kind=event.get('method');item=q.get('item',{})
                with self.lock:
                    if kind=='thread/tokenUsage/updated':self.usage=q['tokenUsage']['total'];self.persist()
                    elif kind=='item/completed' and item.get('type')=='agentMessage' and item.get('phase') in ('final','final_answer'):
                        self.final=item.get('text','')
                    elif kind=='turn/completed':self.state='idle';self.version+=1;self.persist()
                    elif kind=='protocol/eof':self.state='disconnected';self.version+=1;self.persist();return
    def wait(self,seconds=180):
        if not self.p:raise ValueError('Start the scientific session first')
        until=time.monotonic()+min(max(seconds,0),180)
        while True:
            messages=[]
            for path in sorted((Path(self.m['science'])/'library/help').glob('*.json')):
                if path.name in self.seen_help:continue
                fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
                with os.fdopen(fd,'rb') as f:
                    meta=os.fstat(f.fileno())
                    if not stat.S_ISREG(meta.st_mode) or meta.st_size>65536:continue
                    value=json.loads(f.read())
                self.seen_help.add(path.name);messages.append(value.get('arguments',{}))
            with self.lock:
                if messages or (self.state!='running' and self.version!=self.delivered_version) or time.monotonic()>=until:
                    self.delivered_version=self.version
                    return {'thread_id':self.tid,'state':self.state,'messages':messages,'response':self.final if self.state=='idle' else ''}
            time.sleep(.2)
    def close(self):
        if self.p:
            if self.state=='running':
                try:self.p.request('turn/interrupt',{'threadId':self.tid,'turnId':self.turn})
                except Exception:pass
            self.stopping.set()
            if self.reader:self.reader.join(timeout=3)
            self.p.close_after_terminal()

def repair_request(folder,ident,diagnostic,recheck):
    """One requested recheck; failures are history, only success is reusable."""
    folder=Path(folder);summary=folder/('repair-'+ident+'.json')
    history=folder/('repair-'+ident+'.attempts.jsonl')
    old=json.loads(summary.read_text()) if summary.exists() else None
    if old and old.get('repaired') is True:return old
    if old and not history.exists():
        with history.open('a') as f:f.write(json.dumps(old,ensure_ascii=False)+'\n')
    try:
        value=recheck()
        result={'diagnostic':diagnostic,'repaired':True,'records_returned':len(value.get('records',[])),'at':time.time()}
    except Exception as exc:
        result={'diagnostic':diagnostic,'repaired':False,'recheck_error':str(exc),'at':time.time()}
    with history.open('a') as f:f.write(json.dumps(result,ensure_ascii=False)+'\n')
    temp=summary.with_suffix('.tmp');temp.write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');temp.replace(summary)
    return result
