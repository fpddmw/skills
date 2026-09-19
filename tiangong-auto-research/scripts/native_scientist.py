"""Parent-controlled native scientist with scientific skills and direct resources."""
from pathlib import Path
import json,threading,time,os,stat,uuid,hashlib,subprocess,contextlib,fcntl

class Scientist:
    def __init__(self,m,host):
        self.host=host;self.m=m;self.run=Path(m['run']);self.p=None;self.tid=None;self.turn=None
        self.state='not_started';self.final='';self.usage={};self.version=0
        self.inbox=HelpInbox(m);self.changed=threading.Event()
        self.delivered_version=-1;self.stopping=threading.Event();self.lock=threading.RLock()
        self.reader=None;self.receipt=self.run/'scientist-session.json'
        self.segment_id=uuid.uuid4().hex;self.prior_segments=[]
    def persist(self):
        tmp=self.receipt.with_suffix('.tmp')
        value={'thread_id':self.tid,'state':self.state,'turn_id':self.turn,'usage':self.usage,'version':self.version,'last_response':self.final,
               'segment_id':self.segment_id,'prior_segments':self.prior_segments,'delivered_version':self.delivered_version,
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
                self.delivered_version=old.get('delivered_version',-1)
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
                    elif kind=='turn/completed':self.state='idle';self.version+=1;self.persist();self.changed.set()
                    elif kind=='protocol/eof':self.state='disconnected';self.version+=1;self.persist();self.changed.set();return
    def interrupt(self):
        if not self.p:raise ValueError('Start the scientific session first')
        with self.lock:
            self._snapshot()
            if self.state!='running':return {'thread_id':self.tid,'state':self.state,'interrupt_requested':False}
            self.p.request('turn/interrupt',{'threadId':self.tid,'turnId':self.turn})
            # Native completion confirms interruption. No new identity or turn is made.
            return {'thread_id':self.tid,'state':self.state,'interrupt_requested':True}
    def wait(self,seconds=600,cancel=None):
        if not self.p:raise ValueError('Start the scientific session first')
        until=time.monotonic()+min(max(seconds,0),900)
        while True:
            if cancel is not None and cancel.is_set():
                return {'thread_id':self.tid,'state':self.state,'messages':[],'response':'','reason':'cancelled'}
            messages=self.inbox.take()
            with self.lock:
                fresh=self.version!=self.delivered_version
                if messages or self.state!='running' or time.monotonic()>=until:
                    response=self.final if self.state=='idle' and fresh else ''
                    self.delivered_version=self.version;self.persist()
                    reason='help' if messages else ('timeout' if self.state=='running' else self.state)
                    return {'thread_id':self.tid,'state':self.state,'messages':messages,'response':response,'reason':reason}
            # Only this Python waiter checks files. No model is awakened by a
            # clock tick, token update, progress line or scientific tool call.
            self.changed.wait(min(.5,max(0,until-time.monotonic())));self.changed.clear()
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


class HelpInbox:
    """Durable help delivery shared by the wait tool and parent event pump."""
    def __init__(self,m):
        self.run=Path(m['run']);self.folder=Path(m['science'])/'library/help'
        self.receipt=self.run/'scientist-help-delivered.json'
    def pending(self):
        seen=json.loads(self.receipt.read_text()) if self.receipt.exists() else {}
        rows=[]
        for path in sorted(self.folder.glob('*.json')):
            if path.name in seen:continue
            try:
                fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
                with os.fdopen(fd,'rb') as f:
                    meta=os.fstat(f.fileno())
                    if not stat.S_ISREG(meta.st_mode) or meta.st_size>65536:continue
                    value=json.loads(f.read())
                if isinstance(value.get('arguments'),dict):rows.append((path.name,value['arguments']))
            except (OSError,ValueError):continue  # Incomplete writes remain available for a later read.
        return rows
    def mark(self,names,via):
        seen=json.loads(self.receipt.read_text()) if self.receipt.exists() else {}
        seen.update({name:{'via':via,'at':time.time()} for name in names})
        temp=self.receipt.with_suffix('.tmp');temp.write_text(json.dumps(seen,ensure_ascii=False));temp.replace(self.receipt)
    @contextlib.contextmanager
    def locked(self):
        with (self.run/'scientist-help.lock').open('a') as f:
            fcntl.flock(f,fcntl.LOCK_EX)
            try:yield self
            finally:fcntl.flock(f,fcntl.LOCK_UN)
    def take(self):
        with self.locked():
            # A possibly accepted parent notification is reconciled by that host.
            if (self.run/'parent-help-pending.json').exists():return []
            rows=self.pending()
            if rows:self.mark([name for name,_ in rows],'wait')
            return [args for _,args in rows]

class ParentSupport:
    """Native event-pump hook: wake an active controller only for new help.

    This code performs no model call unless a real support message needs delivery.
    It never starts a new parent thread or turn, nor resumes a completed goal.
    """
    def __init__(self,m):
        self.inbox=HelpInbox(m);self.run=Path(m['run']);self.tid=None;self.turn=None
        self.waiting=set();self.next_check=0
    def observe_reply(self,method,result):
        if method in ('thread/start','thread/resume'):
            thread=result['thread'];self.tid=thread['id']
            active=[t for t in thread.get('turns',[]) if t.get('status')=='inProgress']
            self.turn=active[-1]['id'] if active else None
        elif method=='turn/start':self.turn=result['turn']['id']
    def observe_event(self,event):
        if not event:return
        q=event.get('params',{});kind=event.get('method');item=q.get('item',{})
        if q.get('threadId')!=self.tid:return
        if kind=='turn/started':self.turn=q['turn']['id']
        elif kind=='turn/completed' and q['turn']['id']==self.turn:self.turn=None;self.waiting.clear()
        if item.get('type')=='mcpToolCall' and item.get('tool')=='researcher_wait':
            if kind=='item/started':self.waiting.add(item['id'])
            elif kind=='item/completed':self.waiting.discard(item['id'])
    def tick(self,rpc):
        now=time.monotonic()
        if now<self.next_check:return
        self.next_check=now+1
        pending_path=self.run/'parent-help-pending.json'
        if not self.tid or (not pending_path.exists() and (not self.turn or self.waiting)):return
        with self.inbox.locked():
            if pending_path.exists():
                pending=json.loads(pending_path.read_text())
                if pending['thread_id']!=self.tid:raise RuntimeError('Support delivery belongs to another parent')
                turns=rpc.request('thread/read',{'threadId':self.tid,'includeTurns':True})['thread']['turns']
                if Scientist._matches(turns,pending['message'])>pending['before_matches']:
                    self.inbox.mark(pending['names'],'parent_notification');pending_path.unlink();return
                pid=pending.get('server_pid');exited=False
                if pid:
                    try:os.kill(pid,0)
                    except ProcessLookupError:exited=True
                    except PermissionError:pass
                if exited:pending_path.unlink()
                else:
                    self.next_check=now+60;return  # Keep uncertain sends; never replay blindly.
            rows=self.inbox.pending()
            if not rows or not self.turn or self.waiting:return
            thread=rpc.request('thread/read',{'threadId':self.tid,'includeTurns':True})['thread']
            if thread['id']!=self.tid:raise RuntimeError('Parent identity changed')
            turns=thread.get('turns',[]);active=[t for t in turns if t.get('status')=='inProgress']
            if not active:return
            message='科学作者发来工程求助，请按实际需要提供支持：\n'+json.dumps([a for _,a in rows],ensure_ascii=False)
            pending={'thread_id':self.tid,'names':[name for name,_ in rows],'message':message,
                     'before_matches':Scientist._matches(turns,message),
                     'server_pid':getattr(getattr(rpc,'process',None),'pid',None)}
            temp=pending_path.with_suffix('.tmp');temp.write_text(json.dumps(pending,ensure_ascii=False));temp.replace(pending_path)
            try:
                rpc.request('turn/steer',{'threadId':self.tid,'expectedTurnId':active[-1]['id'],'input':[{'type':'text','text':message}]})
            except Exception as exc:
                self.next_check=now+60
                if str(exc).startswith('Native RPC failed ('):pending_path.unlink()
                raise
            self.inbox.mark(pending['names'],'parent_notification');pending_path.unlink()
