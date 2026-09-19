import json,tempfile,unittest,sys,types,copy,time,hashlib,shutil
from pathlib import Path
sys.path.insert(0,str(Path('tiangong-auto-research/scripts').resolve()))
from native_scientist import Scientist, repair_request

class RPC:
    def __init__(self):self.calls=[];self.turns=[];self.failure=None
    def request(self,method,args):
        self.calls.append((method,args))
        if method in ('thread/start','thread/resume','thread/read'):
            return {'thread':{'id':'author','turns':copy.deepcopy(self.turns)}}
        if method=='turn/start':
            if self.failure=='reject':
                self.failure=None;raise RuntimeError('Native RPC failed (turn/start): rejected')
            turn={'id':'turn-'+str(len(self.turns)+1),'status':'inProgress','items':[{'type':'userMessage','content':args['input']}]};self.turns.append(turn)
            if self.failure=='lost':self.failure=None;raise TimeoutError('reply lost')
            return {'turn':copy.deepcopy(turn)}
        if method=='turn/steer':return {'turnId':args['expectedTurnId']}
        return {}
    def event(self,timeout):time.sleep(.005);return None
    def close_after_terminal(self):pass

class Recovery(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name);self.run=self.root/'run';self.run.mkdir()
        science=self.root/'science';(science/'library/help').mkdir(parents=True)
        self.p=RPC();self.host=types.SimpleNamespace(rpc=lambda *a,**k:self.p)
        self.m={'run':str(self.run),'science':str(science)}
        self.s=Scientist(self.m,self.host);self.s.initial_message=lambda:'Research the goal independently.';self.addCleanup(self.s.close)
    def test_retry_initial_handoff_failure_same_process(self):
        count=[0]
        def message():
            count[0]+=1
            if count[0]==1:raise OSError('temporary file issue')
            return 'Research the goal independently.'
        self.s.initial_message=message
        with self.assertRaises(OSError):self.s.start()
        self.s.start()
        self.assertEqual(sum(x[0]=='thread/start' for x in self.p.calls),1)
        self.assertEqual(len(self.p.turns),1)
        self.assertTrue((self.run/'science-started.json').exists())
    def test_retry_rejected_initial_turn(self):
        self.p.failure='reject'
        with self.assertRaises(RuntimeError):self.s.start()
        self.s.start();self.assertEqual(len(self.p.turns),1)
    def test_lost_initial_reply_does_not_duplicate(self):
        self.p.failure='lost';self.s.start();self.s.start()
        self.assertEqual(len(self.p.turns),1)
        self.assertTrue((self.run/'science-started.json').exists())
    def test_resume_recovers_active_turn_and_uses_steer(self):
        self.s.start();self.s.close()
        recovered=Scientist(self.m,self.host);self.addCleanup(recovered.close)
        recovered.initial_message=lambda:'Research the goal independently.'
        recovered.start();self.assertEqual(recovered.state,'running')
        recovered.send('The requested source is available.')
        self.assertEqual(self.p.calls[-1][0],'turn/steer');self.assertEqual(len(self.p.turns),1)
        self.assertEqual(sum(x[0]=='thread/start' for x in self.p.calls),1)
    def test_normal_scientific_feedback_needs_no_organizer(self):
        self.s.start();self.p.turns[0]['status']='completed';self.s.state='idle'
        self.s.send('Could the shared upstream data explain the association?')
        self.assertEqual(len(self.p.turns),2)
    def test_actual_initial_message_leaves_methods_on_demand_and_is_retryable(self):
        source=Path('tiangong-auto-research').resolve();science=Path(self.m['science'])
        (self.run/'private').mkdir();(science/'readings').mkdir()
        shutil.copytree(source/'assets/policy-delegation/scientific-skills',science/'.agents/skills')
        question='Explore which environmental policy comparisons are most informative.'
        methods='OPTIONAL_METHOD_SENTINEL: detailed comparisons and methodological alternatives.'
        (science/'question.md').write_text(question);(science/'requirements.md').write_text(methods)
        (science/'readings/research-methods.md').write_text(methods)
        self.m.update(framework=str(source),model='configured-model',effort='high',inputs={
            'request_sha256':hashlib.sha256(question.encode()).hexdigest(),
            'requirements_sha256':hashlib.sha256(methods.encode()).hexdigest()})
        skills=[{'name':p.parent.name,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()} for p in (science/'.agents/skills').glob('*/SKILL.md')]
        self.m['scientific_skills']=skills;self.s.tid='author'
        (self.run/'scientist-skills-readiness.json').write_text(json.dumps({'data':[{'skills':[dict(x,enabled=True) for x in skills]}]}))
        (self.run/'scientist-mcp-readiness.json').write_text('{"data":[]}')
        (self.run/'receipt.json').write_text('{"thread_id":"controller"}')
        self.host.settings=lambda *a,**k:{'permissions.science.filesystem':{':root':'deny',str(science):'read'}}
        self.host.NODE=shutil.which('node')
        self.s.initial_message=Scientist.initial_message.__get__(self.s,Scientist)
        first=self.s.initial_message();second=self.s.initial_message()
        self.assertEqual(first,second);self.assertIn(question,first)
        self.assertNotIn('OPTIONAL_METHOD_SENTINEL',first)
        self.assertEqual(len(skills),5);self.assertIn('scientific-research-methods',[x['name'] for x in skills])
        self.assertEqual((science/'readings/research-methods.md').read_text(),methods)
    def test_failed_repair_can_be_rechecked_without_losing_history(self):
        (self.run/'service').mkdir();ident='a'*32;ready=[False];calls=[]
        def recheck():
            calls.append(1)
            if not ready[0]:raise OSError('temporary provider failure')
            return {'records':[{'text':'available'}]}
        first=repair_request(self.run/'service',ident,{'id':ident},recheck)
        ready[0]=True;second=repair_request(self.run/'service',ident,{'id':ident},recheck)
        third=repair_request(self.run/'service',ident,{'id':ident},recheck)
        self.assertFalse(first['repaired']);self.assertTrue(second['repaired']);self.assertTrue(third['repaired']);self.assertEqual(len(calls),2)
        records=[json.loads(x) for x in (self.run/'service'/('repair-'+ident+'.attempts.jsonl')).read_text().splitlines()]
        self.assertEqual([x['repaired'] for x in records],[False,True])

unittest.main()
