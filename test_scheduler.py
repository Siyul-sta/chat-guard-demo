import json, tempfile, threading, time, unittest
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from ai_engine import AIEngine,WorkQueue,Job,OllamaBackend,validated_batch
LOW={'cpu':10,'ram':20,'gpu':10,'vram':30}
def wait(fn,timeout=3):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        if fn():return
        time.sleep(.005)
    raise AssertionError('condition timed out')
def val(cat='정상'):return dict(category=cat,confidence=.9,reason='검증')
class BatchMock:
    model='batch-test'
    def __init__(self):self.calls=[];self.delay=.015;self.gate=None
    def __call__(self,text,prev):return self.batch([(text,prev)])[0]
    def batch(self,items):
        self.calls.append(items)
        if self.gate:self.gate.wait(.5)
        time.sleep(self.delay)
        return [val('인신공격' if '공격' in x[0] else '정상') for x in items]
class SchedulerTests(unittest.TestCase):
    def setUp(self):
        self.resources=dict(LOW);self.done=[];self.model=BatchMock()
        self.e=AIEngine(lambda p,r,w:self.done.append((p,r,w)),backend=self.model,sampler=lambda:self.resources.copy(),interval=.02,cooldown=.06,capacity=16,max_age=.8,latency_limit=.2,duty=.65)
        self.e.configure(True);wait(lambda:self.e.snapshot()['mode']=='hybrid')
    def tearDown(self):self.e.close()
    def test_batch_and_mapping(self):
        for i in range(12):self.assertTrue(self.e.submit({'id':i},'공격 '+str(i) if i%2 else '정상 '+str(i),[]))
        wait(lambda:self.e.q.unfinished_tasks==0)
        self.assertEqual(len(self.done),12);self.assertTrue(any(len(items)>1 for items in self.model.calls))
        for p,r,_ in self.done:self.assertEqual(r['category'],'인신공격' if p['id']%2 else '정상')
        self.assertEqual(self.e.snapshot()['counters']['inferred'],12)
    def test_exact_reuse_and_context_isolation(self):
        self.e.submit({'id':1},'같은 발언',['이전 질문']);wait(lambda:self.e.q.unfinished_tasks==0)
        self.e.submit({'id':2},'같은 발언',['이전 질문']);self.e.submit({'id':3},'같은 발언',['다른 문맥']);wait(lambda:self.e.q.unfinished_tasks==0)
        x=self.e.snapshot()['counters'];self.assertEqual(x['completed'],3);self.assertEqual(x['cache_hits'],1);self.assertEqual(x['inferred'],2)
        self.assertTrue(next(p['ai_reused'] for p,_,_ in self.done if p['id']==2))
    def test_saturation_does_not_purge(self):
        self.model.gate=threading.Event();self.e.submit({'id':0,'priority':True},'시 발 0',[]);wait(lambda:self.e.snapshot()['busy'])
        accepted=1
        for i in range(1,80):accepted+=self.e.submit({'id':i,'priority':True},'시 발 '+str(i),[])
        self.assertEqual(self.e.snapshot()['counters'].get('trips',0),0);self.assertGreater(self.e.snapshot()['counters']['queue_rejected'],0)
        self.model.gate.set();wait(lambda:self.e.q.unfinished_tasks==0)
        self.assertEqual(self.e.snapshot()['counters']['completed'],accepted)
        self.assertEqual(self.e.snapshot()['counters']['completed']+self.e.snapshot()['counters']['rule_only'],80)
    def test_priority_reserve_and_fairness(self):
        q=WorkQueue(10)
        for i in range(8):q.put_nowait(Job({'id':i},'n',[],0,0,False))
        import queue
        with self.assertRaises(queue.Full):q.put_nowait(Job({},'n',[],0,0,False))
        for i in range(2):q.put_nowait(Job({'id':10+i},'p',[],0,0,True))
        self.assertTrue(q.get().priority);self.assertTrue(q.get().priority);self.assertFalse(q.get().priority)
        q=WorkQueue(10)
        for i in range(6):q.put_nowait(Job({},'p',[],0,0,True))
        q.put_nowait(Job({},'n',[],0,0,False))
        self.assertEqual([q.get().priority for _ in range(4)],[True,True,True,False])
    def test_soft_pressure_reduces_duty_and_batch(self):
        self.resources['gpu']=76;wait(lambda:self.e.snapshot()['duty_limit']==30)
        self.assertEqual(self.e.snapshot()['mode'],'hybrid')
        for i in range(6):self.e.submit({'id':i},str(i),[])
        wait(lambda:self.e.q.unfinished_tasks==0)
        self.assertTrue(all(len(c)<=2 for c in self.model.calls))
    def test_cache_cleared_on_disable(self):
        self.e.submit({'id':1},'a',[]);wait(lambda:self.e.q.unfinished_tasks==0)
        self.assertGreater(self.e.snapshot()['cache_entries'],0)
        self.e.configure(False);self.assertEqual(self.e.snapshot()['cache_entries'],0)
        self.e.configure(True);wait(lambda:self.e.snapshot()['mode']=='hybrid')
        self.e.submit({'id':2},'a',[]);wait(lambda:self.e.q.unfinished_tasks==0)
        self.assertEqual(self.e.snapshot()['counters']['inferred'],2)
    def test_admission_cache_bypasses_saturated_unique_queue(self):
        self.e.submit({'id':'seed'},'cached',[]);wait(lambda:self.e.q.unfinished_tasks==0)
        self.model.gate=threading.Event();self.e.submit({'id':'block'},'block',[]);wait(lambda:self.e.snapshot()['busy'])
        for i in range(30):self.e.submit({'id':i,'priority':True},'unique '+str(i),[])
        self.assertGreater(self.e.snapshot()['counters']['queue_rejected'],0)
        self.assertTrue(self.e.submit({'id':'hit'},'cached',[]))
        self.assertTrue(any(p['id']=='hit' and p['ai_reused'] and r for p,r,_ in self.done))
        self.model.gate.set();wait(lambda:self.e.q.unfinished_tasks==0)
        self.assertEqual(self.e.snapshot()['pending_unique'],0)
    def test_pending_coalescing_bounded_and_resolved(self):
        self.e.follower_limit=20
        self.model.gate=threading.Event();self.e.submit({'id':0},'same',[]);wait(lambda:self.e.snapshot()['busy'])
        accepted=sum(self.e.submit({'id':i},'same',[]) for i in range(1,51))
        self.assertEqual(accepted,20);self.assertEqual(self.e.snapshot()['pending_followers'],20)
        self.model.gate.set();wait(lambda:self.e.q.unfinished_tasks==0)
        a=self.e.snapshot();self.assertEqual(a['pending_followers'],0);self.assertEqual(a['pending_unique'],0)
        self.assertEqual(a['counters']['inferred'],1);self.assertEqual(a['counters']['cache_hits'],20)
        self.assertEqual(a['counters']['completed']+a['counters']['rule_only'],51)
    def test_generation_isolation_with_followers(self):
        self.model.gate=threading.Event();self.e.submit({'id':1},'same',[]);wait(lambda:self.e.snapshot()['busy'])
        self.e.submit({'id':2},'same',[]);self.e.configure(False);self.model.gate.set()
        wait(lambda:self.e.q.unfinished_tasks==0)
        self.assertEqual(self.e.snapshot()['pending_followers'],0)
        self.assertTrue(all(r is None for _,r,_ in self.done))
        self.e.configure(True);wait(lambda:self.e.snapshot()['mode']=='hybrid')
        self.e.submit({'id':3},'same',[]);wait(lambda:self.e.q.unfinished_tasks==0)
        self.assertEqual(self.e.snapshot()['counters']['inferred'],1)
    def test_batch_validation(self):
        self.assertEqual(validated_batch({'results':[{'i':1,**val('욕설')},{'i':0,**val()}]},2)[1]['category'],'욕설')
        for x in [{'results':[{'i':0,**val()},{'i':0,**val()}]},{'results':[{'i':0,**val()}]},{'results':[{'i':False,**val()},{'i':1,**val()}]}]:
            with self.assertRaises(ValueError):validated_batch(x,2)
    def test_duplicate_same_batch(self):
        for i in range(5):self.e.submit({'id':i},'완전히 동일',[])
        wait(lambda:self.e.q.unfinished_tasks==0)
        x=self.e.snapshot()['counters'];self.assertEqual(x['completed'],5);self.assertEqual(x['inferred'],1);self.assertEqual(x['cache_hits'],4)
class BatchAPITest(unittest.TestCase):
    def test_mock_http_batch_schema(self):
        observed=[]
        class H(BaseHTTPRequestHandler):
            def log_message(self,*a):pass
            def do_POST(self):
                observed.append(json.loads(self.rfile.read(int(self.headers['Content-Length']))))
                data=json.dumps({'done':True,'done_reason':'stop','message':{'content':json.dumps({'results':[{'i':1,**val('욕설')},{'i':0,**val()}]})}}).encode()
                self.send_response(200);self.send_header('Content-Length',str(len(data)));self.end_headers();self.wfile.write(data)
        try:srv=ThreadingHTTPServer(('127.0.0.1',11434),H)
        except OSError:self.skipTest('loopback port in use')
        t=threading.Thread(target=srv.serve_forever,daemon=True);t.start()
        try:
            v=OllamaBackend().batch([('정상',[]),('부적절',[])])
            self.assertEqual([x['category'] for x in v],['정상','욕설'])
            self.assertEqual(observed[0]['format']['properties']['results']['minItems'],2)
            self.assertEqual(len(json.loads(observed[0]['messages'][1]['content'])['items']),2)
        finally:srv.shutdown();srv.server_close();t.join()
if __name__=='__main__':unittest.main(verbosity=2)
