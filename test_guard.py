import concurrent.futures, json, os, tempfile, threading, unittest, urllib.request, urllib.error
from server import Guard,AppError,Handler,ThreadingHTTPServer,now
class Core(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.g=Guard(self.temp.name+'/test.db','live')
        with self.g.db:
            self.admin=self.g.create_user('총괄','admin');self.operator=self.g.create_user('담당','operator')
        self.admin=self.g.auth(self.admin['token']);self.operator=self.g.auth(self.operator['token'])
    def tearDown(self):self.g.db.close();self.temp.cleanup()
    def run_action(self,u,a,p={}):
        with self.g.lock,self.g.db:return self.g.handle(u,a,p)
    def ingest(self,body='시 발',**over):
        return self.run_action(self.operator,'ingest',dict(public=True,room='main',name='학우',person='actual-1',body=body,**over))
    def test_private_and_normal(self):
        self.assertEqual(self.run_action(self.operator,'ingest',{'public':False}),{'ignored':'non-public'})
        self.assertTrue(self.ingest('기숙사 안내 부탁드립니다')['normal'])
        self.assertEqual(len(self.g.recent),1)
    def test_categories_and_variations(self):
        for body,cat in [('ㅅ ㅂ','욕설'),('시.발','욕설'),('주제 이탈 예시','반복적 주제 이탈'),('모욕 표현','비하·혐오'),('https://example.invalid','광고')]:
            self.assertIn(cat,self.ingest(body)['category'])
    def test_spam(self):
        self.ingest('안녕하세요');self.ingest('안녕하세요');self.assertIn('도배',self.ingest('안녕하세요')['category'])
    def test_dedup(self):
        self.ingest(source='same');self.assertTrue(self.ingest(source='same')['duplicate'])
    def test_dynamic_rooms_role(self):
        with self.assertRaises(AppError):self.run_action(self.operator,'room_add',{'name':'X'})
        r=self.run_action(self.admin,'room_add',{'name':'소회의실 72'})['id']
        self.run_action(self.admin,'room_toggle',{'room':r,'active':False})
        with self.assertRaises(AppError):self.g.room(r)
        self.run_action(self.admin,'room_toggle',{'room':r,'active':True});self.assertEqual(self.g.room(r)['name'],'소회의실 72')
    def test_approval_race(self):
        id=self.ingest()['id']
        def approve(u):
            try:return self.run_action(u,'approve',{'id':id})['status']
            except AppError:return 'blocked'
        with concurrent.futures.ThreadPoolExecutor(2) as e:out=list(e.map(approve,[self.admin,self.operator]))
        self.assertCountEqual(out,['blocked','manual_ready'])
        with self.assertRaises(AppError):self.run_action(self.operator,'manual_confirm',{'id':id})
        self.run_action(self.operator,'manual_confirm',{'id':id,'confirmed':True})
        self.assertEqual(self.g.one('SELECT status FROM cases WHERE id=?',(id,))[0],'manual_sent')
    def test_pause_and_retract(self):
        id=self.ingest()['id'];self.run_action(self.admin,'settings',{'paused':True})
        with self.assertRaises(AppError):self.run_action(self.operator,'approve',{'id':id})
        self.run_action(self.admin,'settings',{'paused':False});self.run_action(self.operator,'approve',{'id':id})
        self.run_action(self.operator,'manual_confirm',{'id':id,'confirmed':True})
        self.run_action(self.admin,'retract',{'id':id,'note':'오탐'})
        self.assertEqual(self.g.one('SELECT status FROM cases WHERE id=?',(id,))[0],'retracted')
    def test_sdk_workflow(self):
        aid='a'*24;r='zoom-room42'
        self.run_action(self.operator,'heartbeat',{'agent':aid,'room':r,'name':'분반 42','kind':'sdk'})
        case=self.run_action(self.operator,'ingest',dict(public=True,room=r,agent=aid,kind='sdk',source='zoom:m1',name='학생',person='zoom:7:aaa',body='시 발'))['id']
        self.run_action(self.admin,'approve',{'id':case})
        with self.assertRaises(AppError):self.run_action(self.admin,'jobs',{'agent':aid})
        self.assertEqual(self.run_action(self.operator,'jobs',{'agent':aid})['jobs'][0]['id'],case)
        self.run_action(self.operator,'take_job',{'id':case,'agent':aid})
        with self.assertRaises(AppError):self.run_action(self.operator,'take_job',{'id':case,'agent':aid})
        self.run_action(self.operator,'ack',{'id':case,'agent':aid,'success':True})
        self.assertEqual(self.g.one('SELECT status FROM cases WHERE id=?',(case,))[0],'sent')
    def test_stable_identity_across_rooms(self):
        aid='e'*24
        self.run_action(self.operator,'heartbeat',{'agent':aid,'room':'main','kind':'sdk'})
        one=self.run_action(self.operator,'ingest',dict(public=True,room='main',agent=aid,kind='sdk',source='zoom:m4',name='학생',person='zoom:11:sameuuid',body='시 발'))['id']
        self.run_action(self.admin,'approve',{'id':one})
        self.run_action(self.operator,'take_job',{'id':one,'agent':aid})
        self.run_action(self.operator,'ack',{'id':one,'agent':aid,'success':True})
        self.run_action(self.operator,'heartbeat',{'agent':aid,'room':'zoom-other','name':'다른 방','kind':'sdk'})
        two=self.run_action(self.operator,'ingest',dict(public=True,room='zoom-other',agent=aid,kind='sdk',source='zoom:m5',name='학생',person='zoom:12:sameuuid',body='시 발'))['id']
        self.run_action(self.admin,'approve',{'id':two})
        self.assertIn('반복',self.g.one('SELECT warning FROM cases WHERE id=?',(two,))[0])
    def test_disconnect_never_resends(self):
        aid='b'*24
        self.run_action(self.operator,'heartbeat',{'agent':aid,'room':'main','kind':'sdk'})
        case=self.run_action(self.operator,'ingest',dict(public=True,room='main',agent=aid,kind='sdk',source='zoom:m2',name='학생',person='zoom:8:bbb',body='시 발'))['id']
        self.run_action(self.admin,'approve',{'id':case});self.run_action(self.operator,'take_job',{'id':case,'agent':aid})
        with self.g.db:self.g.db.execute('UPDATE cases SET updated=? WHERE id=?',(now()-60,case))
        self.assertEqual(self.run_action(self.operator,'jobs',{'agent':aid})['jobs'],[])
        self.assertEqual(self.g.one('SELECT status FROM cases WHERE id=?',(case,))[0],'unknown')
    def test_room_move(self):
        aid='c'*24
        self.run_action(self.operator,'heartbeat',{'agent':aid,'room':'main','kind':'sdk'})
        case=self.run_action(self.operator,'ingest',dict(public=True,room='main',agent=aid,kind='sdk',source='zoom:m3',name='학생',person='zoom:9:ccc',body='시 발'))['id']
        self.run_action(self.admin,'approve',{'id':case});self.run_action(self.operator,'heartbeat',{'agent':aid,'room':'zoom-new','name':'새 방','kind':'sdk'})
        self.assertEqual(self.run_action(self.operator,'jobs',{'agent':aid})['jobs'],[])
        with self.assertRaises(AppError):self.run_action(self.operator,'take_job',{'id':case,'agent':aid})
    def test_multiple_rooms_load(self):
        for i in range(40):self.run_action(self.admin,'room_add',{'name':f'분반 {i}'})
        rooms=self.run_action(self.operator,'state')['rooms']
        self.assertEqual(len(rooms),41)
        def ingest(n):return self.run_action(self.operator,'ingest',dict(public=True,room=rooms[n%41]['id'],name='학생'+str(n),person=str(n),body='시 발' if n%10==0 else '질문 있습니다',source='load:'+str(n)))
        with concurrent.futures.ThreadPoolExecutor(12) as e:out=list(e.map(ingest,range(2000)))
        self.assertEqual(sum('id' in r for r in out),200)
    def test_persistence(self):
        id=self.ingest()['id'];g=Guard(self.temp.name+'/test.db','live')
        try:self.assertEqual(g.one('SELECT status FROM cases WHERE id=?',(id,))[0],'pending')
        finally:g.db.close()
    def test_http_auth(self):
        srv=ThreadingHTTPServer(('127.0.0.1',0),Handler);srv.guard=self.g
        thread=threading.Thread(target=srv.serve_forever,daemon=True);thread.start();url='http://127.0.0.1:'+str(srv.server_port)
        try:
            self.assertIn('CHAT GUARD',urllib.request.urlopen(url).read().decode())
            rq=urllib.request.Request(url+'/api',data=b'{"action":"state"}',headers={'Content-Type':'application/json'},method='POST')
            with self.assertRaises(urllib.error.HTTPError):urllib.request.urlopen(rq)
            with self.g.db:v=self.g.create_user('HTTP','operator')
            rq.add_header('Authorization','Bearer '+v['token'])
            with urllib.request.urlopen(rq) as response:self.assertEqual(json.load(response)['user']['name'],'HTTP')
        finally:srv.shutdown();srv.server_close();thread.join()
if __name__=='__main__':unittest.main(verbosity=2)
