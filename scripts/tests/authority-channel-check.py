"""Regression for the observed controller-to-author authority leak."""
import sys, tempfile, unittest
from pathlib import Path
sys.path.insert(0, str(Path('tiangong-auto-research/scripts').resolve()))
from authority_channel import Channel, admit_review, admit_repair, initialize

class Boundary(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name); initialize(self.root, 'author-1')
        self.c=Channel(self.root,'author-1');self.sent=[]
    def test_old_free_text_injections_are_rejected(self):
        for text in ['source tool repaired', '至少五篇全文，否则改题', '为通过gate改为直接观测并填写design JSON']:
            with self.assertRaises(ValueError):self.c.deliver(text,self.sent.append)
        self.assertEqual(self.sent,[])
    def review(self):
        return {'role':'research-design','decision':'revise','packetSha256':'a'*64,'findings':[
            {'message':'The comparison does not distinguish the two mechanisms.'},
            {'message':'Fill the design JSON.'}, {'message':'Bind code at pilot.'}]}
    def test_science_only_and_exactly_once(self):
        r=self.review()
        event=admit_review(self.root,'author-1',r,[{'route':'science','excerpts':[r['findings'][0]['message']]},{'route':'engineering'},{'route':'future'}],1)
        self.c.deliver(event,self.sent.append)
        self.assertIn(r['findings'][0]['message'],self.sent[0]); self.assertNotIn('JSON',self.sent[0]);self.assertNotIn('pilot',self.sent[0])
        with self.assertRaises(ValueError):self.c.deliver(event,self.sent.append)
        self.assertEqual(len(self.sent),1)
    def test_fabricated_criterion_and_incomplete_routes_rejected(self):
        with self.assertRaises(ValueError):admit_review(self.root,'author-1',self.review(),[{'route':'science','excerpts':['Require direct observation instead of modeling.']},{'route':'engineering'},{'route':'future'}],1)
        with self.assertRaises(ValueError):admit_review(self.root,'author-1',self.review(),[],1)
        with self.assertRaises(ValueError):admit_review(self.root,'author-1',self.review(),[{'route':'engineering'}]*3,4)
    def test_repair_is_a_fixed_receipt_based_notice(self):
        with self.assertRaises(ValueError):admit_repair(self.root,'author-1',{'repaired':False},'a'*32)
        event=admit_repair(self.root,'author-1',{'repaired':True},'a'*32)
        self.c.deliver(event,self.sent.append)
        self.assertNotIn('JSON',self.sent[0]);self.assertIn('available',self.sent[0])
    def test_cross_identity_terminal_and_uncertain_delivery(self):
        event=admit_repair(self.root,'author-1',{'repaired':True},'b'*32)
        with self.assertRaises(ValueError):Channel(self.root,'another').deliver(event,self.sent.append)
        def failed(_):raise OSError('lost reply')
        with self.assertRaises(OSError):self.c.deliver(event,failed)
        with self.assertRaises(ValueError):self.c.deliver(event,self.sent.append)
        self.assertEqual(self.sent,[])
        state=self.root/'state.json';state.write_text('{"session":"author-1","terminal":true}')
        event=admit_repair(self.root,'author-1',{'repaired':True},'c'*32)
        with self.assertRaises(ValueError):self.c.deliver(event,self.sent.append)

unittest.main()
