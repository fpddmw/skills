"""Host-owned scientific feedback transport. No model, provider or gate writes.

The inbox and this module must be outside BOTH models' writable scopes.
Only the organizer admits semantic review routes. Hashes prove bytes, not that
an excerpt is scientifically appropriate. Do not expose admission as a tool.
"""
from pathlib import Path
import hashlib, json, re, os

def _bytes(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True)+'\n').encode()

def _write(path, value):
    with Path(path).open('xb') as f:
        f.write(_bytes(value))
    Path(path).chmod(0o600)

def _read(path):
    path=Path(path)
    if path.resolve()!=path.absolute() or path.is_symlink():
        raise ValueError('Redirected authority path')
    with path.open('rb') as f:
        raw=f.read(4*1024*1024+1)
    if len(raw)>4*1024*1024:raise ValueError('Authority record too large')
    return raw

def initialize(root, session):
    root=Path(root);root.mkdir(parents=True,exist_ok=True,mode=0o700)
    path=root/'state.json'
    if path.exists():
        if json.loads(_read(path))['session']!=session:raise ValueError('Recipient mismatch')
    else:_write(path,{'session':session,'terminal':False})

def _admit(root, session, kind, source, text):
    root=Path(root)
    if json.loads(_read(root/'state.json'))['session']!=session:raise ValueError('Recipient mismatch')
    value={'version':1,'session':session,'kind':kind,'source':source,'text':text}
    raw=_bytes(value);ident=hashlib.sha256(raw).hexdigest()
    path=root/(ident+'.json')
    if not path.exists():_write(path,value)
    elif _read(path)!=raw:raise ValueError('Event identity collision')
    return ident

def admit_review(root, session, review, routes, revision):
    # Caller must obtain the actual official review and check current lifecycle.
    if review.get('role')!='research-design' or review.get('decision')!='revise':
        raise ValueError('Only an actual revise review permits scientific follow-up')
    if type(revision) is not int or not 1<=revision<=3:raise ValueError('Revision limit')
    if not re.fullmatch('[a-f0-9]{64}',review.get('packetSha256','')):raise ValueError('Missing packet identity')
    findings=review.get('findings')
    if not isinstance(findings,list) or len(routes)!=len(findings):raise ValueError('Exhaustive routes required')
    messages=[]
    for finding,route in zip(findings,routes):
        if set(route)-{'route','excerpts'} or route.get('route') not in ('science','engineering','future'):
            raise ValueError('Invalid route')
        if route['route']=='science':
            excerpts=route.get('excerpts')
            if not isinstance(excerpts,list) or not excerpts:raise ValueError('Scientific source excerpts required')
            for text in excerpts:
                if not isinstance(text,str) or not text.strip() or text not in finding.get('message',''):
                    raise ValueError('Feedback must be exact scientific excerpts of the actual finding')
                messages.append(text)
        elif 'excerpts' in route:raise ValueError('Engineering/future content stays private')
    if not messages:return None
    text='Consider these scientific objections and explain your response, including any disagreement. Choose your own further research.\n\n'+'\n\n'.join(messages)
    return _admit(root,session,'review',{'review':review,'routes':routes,'revision':revision},text)

def admit_repair(root, session, receipt, request_id):
    if receipt.get('repaired') is not True or not re.fullmatch('[a-f0-9]{32}',request_id):
        raise ValueError('A successful request recheck is required')
    # No parent-supplied wording or diagnostics enter the author's context.
    return _admit(root,session,'repair',{'request_id':request_id,'receipt':receipt},
                  'The source request was rechecked successfully. The source tool is available again; continue your own inquiry as useful.')

class Channel:
    def __init__(self,root,session):
        self.root=Path(root);self.session=session
    def deliver(self,event_id,send):
        if not isinstance(event_id,str) or not re.fullmatch('[a-f0-9]{64}',event_id):
            raise ValueError('Only an admitted event ID is accepted; free-form controller messages are disabled')
        state=json.loads(_read(self.root/'state.json'))
        if state['session']!=self.session or state.get('terminal'):
            raise ValueError('Recipient mismatch or completed research')
        raw=_read(self.root/(event_id+'.json'))
        if hashlib.sha256(raw).hexdigest()!=event_id:raise ValueError('Event bytes changed')
        event=json.loads(raw)
        if event.get('version')!=1 or event.get('session')!=self.session or event.get('kind') not in ('review','repair'):
            raise ValueError('Invalid event')
        # Claim before RPC. An uncertain response needs host inspection, never
        # an automatic repeat which may start a duplicate turn after recovery.
        claim=self.root/(event_id+'.delivery.json')
        try:_write(claim,{'state':'claimed','session':self.session})
        except FileExistsError:raise ValueError('Already claimed; inspect original native turn before recovery')
        result=send(event['text'])
        with (self.root/(event_id+'.delivered.json')).open('x') as f:
            json.dump({'state':'delivered','session':self.session},f)
        return result
