import json, tempfile, threading, time, unittest, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from server import Guard
from ai_engine import AIEngine,OllamaBackend,validated_result
LOW={'cpu':12,'ram':22,'gpu':8,'vram':30}
HIGH={'cpu':92,'ram':30,'gpu':10,'vram':40}
def wait_for(fn,timeout=2):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        if fn():return
        time.sleep(.005)
    raise AssertionError('condition not reached')
class Mock:
    model='mock-local'
    def __init__(self):self.calls=[];self.error=False;self.wait=0;self.event=None
    def __call__(self,text,previous):
        self.calls.append((text,previous))
        if self.event:self.event.wait(.5)
        time.sleep(self.wait)
        if self.error:raise OSError('mock local failure')
        return {'category':'인신공격' if '문맥후보' in text else '정상','confidence':.91,'reason':'모의 문맥 근거'}
class AICore(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.backend=Mock();self.resources=dict(LOW)
        self.g=Guard(self.tmp.name+'/ai.db','demo',ai_options=dict(backend=self.backend,sampler=lambda:self.resources.copy(),interval=.025,cooldown=.08,capacity=3,max_age=.35,latency_limit=.12))
        with self.g.db:self.u=self.g.create_user('관리','admin')
        self.u=self.g.auth(self.u['token'])
    def tearDown(self):self.g.close();self.tmp.cleanup()
    def a(self,action,data={}):
        with self.g.lock,self.g.db:return self.g.handle(self.u,action,data)
    def enable(self):
        self.a('settings',{'ai_enabled':True});wait_for(lambda:self.g.ai.snapshot()['mode']=='hybrid')
    def send(self,body,source='x'):
        return self.a('ingest',dict(public=True,room='main',name='개인식별자-테스트',person='unique',body=body,source=source))
    def test_ai_only_candidate(self):
        self.enable();v=self.send('문맥후보 정상단어로만 구성')
        self.assertTrue(v['normal'])
        wait_for(lambda:len(self.a('state')['cases'])==1)
        c=self.a('state')['cases'][0]
        self.assertEqual(c['status'],'pending');self.assertEqual(c['ai_category'],'인신공격')
        self.assertNotIn('개인식별자-테스트',str(self.backend.calls))
    def test_rule_case_kept_when_ai_disagrees(self):
        self.enable();id=self.send('시 발')['id']
        wait_for(lambda:self.a('state')['cases'][0]['ai_status']=='analyzed')
        c=self.a('state')['cases'][0];self.assertEqual(c['id'],id);self.assertIn('욕설',c['category']);self.assertEqual(c['ai_category'],'정상')
    def test_private_not_dispatched(self):
        self.enable();self.a('ingest',{'public':False});time.sleep(.03);self.assertEqual(self.backend.calls,[])
    def test_context_previous(self):
        self.enable();self.send('첫 공개 발언','a');self.send('둘째 공개 발언','b')
        wait_for(lambda:len(self.backend.calls)==2)
        self.assertIn('첫 공개 발언',self.backend.calls[-1][1])
    def test_resource_overload_and_recovery(self):
        self.enable();self.resources.update(HIGH);wait_for(lambda:self.g.ai.snapshot()['mode']=='fallback')
        self.send('시 발','high');self.assertIn('욕설',self.a('state')['cases'][0]['category'])
        self.assertEqual(len(self.backend.calls),0)
        self.resources.update(LOW);wait_for(lambda:self.g.ai.snapshot()['mode']=='hybrid')
        self.send('문맥후보','recover');wait_for(lambda:len(self.a('state')['cases'])==2)
    def test_gpu_missing_is_fallback(self):
        self.enable();self.resources['gpu']=None;wait_for(lambda:self.g.ai.snapshot()['mode']=='fallback')
        self.send('문맥후보','missing');time.sleep(.05);self.assertEqual(len(self.backend.calls),0)
    def test_backend_failure_then_automatic_recovery(self):
        self.enable();self.backend.error=True;self.send('시 발')
        wait_for(lambda:self.g.ai.snapshot()['counters'].get('errors',0)>0)
        self.assertEqual(self.g.ai.snapshot()['mode'],'fallback')
        self.backend.error=False;wait_for(lambda:self.g.ai.snapshot()['mode']=='hybrid')
        self.send('문맥후보','recover');wait_for(lambda:self.g.ai.snapshot()['counters'].get('completed',0)>0)
    def test_queue_pressure_nonblocking(self):
        self.enable();self.backend.event=threading.Event();self.send('시 발','start')
        wait_for(lambda:self.g.ai.snapshot()['busy'])
        start=time.monotonic()
        for i in range(100):self.a('ingest',dict(public=True,room='main',name='t',person=str(i),body='시 발 '+str(i),source=f'q{i}'))
        self.assertLess(time.monotonic()-start,1.0)
        self.assertLessEqual(self.g.ai.snapshot()['queue'],3)
        self.assertGreater(self.g.ai.snapshot()['counters'].get('queue_rejected',0),0)
        self.assertEqual(self.g.ai.snapshot()['counters'].get('trips',0),0)
        self.backend.event.set();wait_for(lambda:self.g.ai.q.unfinished_tasks==0)
        self.assertEqual(len(self.a('state')['cases']),101)
    def test_inline_cache_persists_case_status(self):
        self.enable()
        for i in range(2):
            self.a('ingest',dict(public=True,room='main',name='t',person=str(i),body='시 발',source=f'cache{i}'))
            wait_for(lambda:self.g.ai.q.unfinished_tasks==0)
        cases=self.a('state')['cases'];self.assertEqual(len(cases),2)
        self.assertEqual({c['ai_status'] for c in cases},{'analyzed','reused'})
        self.assertEqual(len(self.g.recent_index),len(self.g.recent))
        self.assertEqual(self.g.ai.snapshot()['counters']['admission_cache_hits'],1)
    def test_slow_inference_discards_result(self):
        self.enable();self.backend.wait=.16;self.send('문맥후보')
        wait_for(lambda:self.g.ai.snapshot()['counters'].get('trips',0)>0)
        self.assertEqual(len(self.a('state')['cases']),0)
    def test_disable_inflight_never_creates_case(self):
        self.enable();self.backend.event=threading.Event();self.send('문맥후보')
        wait_for(lambda:self.g.ai.snapshot()['busy']);self.a('settings',{'ai_enabled':False});self.backend.event.set()
        wait_for(lambda:self.g.ai.q.unfinished_tasks==0);self.assertEqual(len(self.a('state')['cases']),0)
    def test_no_approval_side_effect(self):
        self.enable();self.backend.event=threading.Event();id=self.send('시 발')['id'];self.a('approve',{'id':id});self.backend.event.set()
        wait_for(lambda:self.g.ai.q.unfinished_tasks==0)
        c=self.a('state')['cases'][0];self.assertEqual(c['status'],'demo_sent')
    def test_rule_update_cache(self):
        self.a('settings',{'rules':{'새규칙':['강의']}});self.assertIn('새규칙',self.send('강의')['category'])
    def test_invalid_settings_atomic(self):
        original=self.g.setting('rules')
        with self.assertRaises(Exception):self.a('settings',{'rules':{'새규칙':['강의']},'ai_enabled':'true'})
        self.assertEqual(self.g.setting('rules'),original);self.assertEqual(self.g.rule_cache,self.g.compile_rules(original))
    def test_poll_cache_role_isolation(self):
        with self.g.db:other=self.g.create_user('운영진','operator')
        op=self.g.auth(other['token'])
        a=self.a('state',{'poll':True})
        with self.g.lock,self.g.db:b=self.g.handle(op,'state',{'poll':True})
        self.assertIn('users',a);self.assertNotIn('users',b);self.assertNotIn('audit',b)
        self.assertEqual(b['user']['id'],op['id'])
    def test_paced_ai_queue_healthy(self):
        self.enable()
        for i in range(30):
            self.a('ingest',dict(public=True,room='main',name='가상',person=str(i),body='질문입니다',source=f'pace{i}'))
            time.sleep(.012)
        wait_for(lambda:self.g.ai.q.unfinished_tasks==0)
        self.assertEqual(self.g.ai.snapshot()['counters'].get('completed',0),30)
        self.assertEqual(self.g.ai.snapshot()['mode'],'hybrid')
    def test_validation(self):
        for x in ({'category':'정당지지자','confidence':.9,'reason':'bad'},{'category':'정상','confidence':float('nan'),'reason':'bad'},{'category':'정상','confidence':True,'reason':'bad'},{'category':'정상','confidence':.9,'reason':'bad','action':'warn'}):
            with self.assertRaises(ValueError):validated_result(x)
class LocalAPITest(unittest.TestCase):
    def test_ollama_contract_mock(self):
        observed=[]
        class H(BaseHTTPRequestHandler):
            def log_message(self,*a):pass
            def do_POST(self):
                self.assertion=self.path
                body=json.loads(self.rfile.read(int(self.headers['Content-Length'])));observed.append((self.path,body))
                data=json.dumps({'done':True,'done_reason':'stop','message':{'content':json.dumps({'category':'정상','confidence':.8,'reason':'정상 질문'})}}).encode()
                self.send_response(200);self.send_header('Content-Length',str(len(data)));self.end_headers();self.wfile.write(data)
        try:srv=ThreadingHTTPServer(('127.0.0.1',11434),H)
        except OSError:self.skipTest('local Ollama port already in use')
        t=threading.Thread(target=srv.serve_forever,daemon=True);t.start()
        try:
            val=OllamaBackend()('수강 신청 질문',[]);self.assertEqual(val['category'],'정상')
            path,body=observed[0];self.assertEqual(path,'/api/chat');self.assertFalse(body['stream']);self.assertFalse(body['think']);self.assertEqual(body['model'],'qwen3:4b');self.assertIn('format',body)
        finally:srv.shutdown();srv.server_close();t.join()
if __name__=='__main__':unittest.main(verbosity=2)
