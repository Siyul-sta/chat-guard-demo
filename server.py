import argparse, base64, collections, contextlib, gzip, hashlib, hmac, json, os, re, secrets, sqlite3, threading, time, unicodedata, webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse
from ai_engine import AIEngine
ROOT=Path(__file__).resolve().parent
DEFAULT_RULES={
 "욕설":["씨발","시발","병신","개새끼","좆같","ㅅㅂ","ㅂㅅ"],
 "성희롱":["성희롱","강간","몸매 평가"],
 "비하·혐오":["모욕 표현","고인 모독"],
 "반복적 주제 이탈":["주제 이탈","딴 이야기만"],
 "인신공격":["꺼져","뒤져","멍청이","한심한"],
 "위협":["죽여버","죽이겠다","협박"],
 "광고·링크":["http://","https://","오픈채팅","무료수익"]
}
DEFAULT_WARNINGS=["안녕하세요. 행사 운영진입니다. 원활한 행사 진행을 위해 부적절하거나 행사와 무관한 채팅을 자제해 주시기 바랍니다.","이전 안내 이후 부적절한 채팅이 반복되어 다시 안내드립니다. 행사 진행을 방해하는 발언을 자제해 주시기 바랍니다.","반복적인 행사 방해에 대해 운영진이 확인 중입니다. 행사 규칙을 준수해 주시기 바랍니다."]
def norm(s):
    s=unicodedata.normalize('NFKC',s).lower()
    # NFKC converts compatibility jamo to canonical jamo, for consistent matching.
    return ''.join(c for c in s if c.isalnum())
def digest(v):return hashlib.sha256(v.encode()).hexdigest()
def now():return int(time.time())
def uid():return secrets.token_hex(12)
def b64(v):return base64.urlsafe_b64encode(v).rstrip(b'=').decode()
class AppError(Exception):pass
class Guard:
    def __init__(self,path,mode='demo',ai_options=None):
        self.mode=mode; self.lock=threading.RLock(); self.db=sqlite3.connect(path,check_same_thread=False); self.db.row_factory=sqlite3.Row
        self.db.executescript("""
        PRAGMA journal_mode=WAL;
        CREATE TABLE IF NOT EXISTS users(id TEXT PRIMARY KEY,name TEXT NOT NULL,role TEXT NOT NULL,token TEXT UNIQUE NOT NULL,active INTEGER DEFAULT 1);
        CREATE TABLE IF NOT EXISTS rooms(id TEXT PRIMARY KEY,name TEXT NOT NULL,active INTEGER DEFAULT 1,updated INTEGER);
        CREATE TABLE IF NOT EXISTS agents(id TEXT PRIMARY KEY,owner TEXT,room TEXT,kind TEXT,last INTEGER);
        CREATE TABLE IF NOT EXISTS cases(id TEXT PRIMARY KEY,source TEXT,room TEXT,person TEXT,name TEXT,body TEXT,category TEXT,status TEXT,owner TEXT DEFAULT '',warning TEXT DEFAULT '',agent TEXT,created INTEGER,updated INTEGER,note TEXT DEFAULT '',UNIQUE(source));
        CREATE TABLE IF NOT EXISTS audit(id INTEGER PRIMARY KEY AUTOINCREMENT,at INTEGER,actor TEXT,action TEXT,detail TEXT);
        CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY,value TEXT);
        """)
        if not self.one("SELECT name FROM pragma_table_info('cases') WHERE name='identity'"):
            self.db.execute("ALTER TABLE cases ADD COLUMN identity TEXT DEFAULT ''")
            self.db.execute("UPDATE cases SET identity=person WHERE identity=''")
        self.db.execute("CREATE INDEX IF NOT EXISTS cases_identity_state ON cases(identity,status)")
        self.db.execute("CREATE INDEX IF NOT EXISTS cases_created ON cases(created DESC)")
        self.db.execute("CREATE INDEX IF NOT EXISTS cases_status ON cases(status)")
        for col,definition in [('ai_status',"TEXT DEFAULT 'rule_only'"),('ai_category',"TEXT DEFAULT ''"),('ai_confidence',"REAL"),('ai_reason',"TEXT DEFAULT ''")]:
            if not self.one("SELECT name FROM pragma_table_info('cases') WHERE name=?",(col,)):
                self.db.execute(f"ALTER TABLE cases ADD COLUMN {col} {definition}")
        self.db.execute("INSERT OR IGNORE INTO rooms VALUES('main','본회의실',1,?)",(now(),))
        for key,value in [('rules',DEFAULT_RULES),('warnings',DEFAULT_WARNINGS),('paused',False),('ai_enabled',False)]:
            self.db.execute("INSERT OR IGNORE INTO settings VALUES(?,?)",(key,json.dumps(value,ensure_ascii=False)))
        self.db.commit(); self.recent=collections.deque(maxlen=250); self.seen=collections.OrderedDict(); self.spam=collections.OrderedDict()
        self.context=collections.OrderedDict();self.poll_cache={};self.recent_index={}
        self.rule_cache=self.compile_rules(self.setting('rules'))
        self.ai=AIEngine(self.ai_complete,**(ai_options or {}))
        # Always start a new process in safe mode; admin explicitly enables AI after preflight.
        self.db.execute("UPDATE settings SET value='false' WHERE key='ai_enabled'")
        self.db.execute("UPDATE cases SET ai_status='rule_only',ai_reason='재시작으로 AI 분석 중단' WHERE ai_status='queued'")
        self.db.commit()
    @staticmethod
    def compile_rules(rules):
        return [(category,tuple(set(x for w in words if (x:=norm(w))))) for category,words in rules.items()]
    def close(self):
        self.ai.close()
        with self.lock:self.db.close()
    def ai_complete(self,p,result,reason):
        # AI never changes approvals, dispatch state, warning counts or existing rule decisions.
        with self.lock,(contextlib.nullcontext() if p.get('ai_inline') else self.db):
            if result and not self.ai.is_current(p.get('ai_generation')):result=None;reason='AI 설정 변경으로 분석 폐기'
            source=p['source'];existing=self.one("SELECT id,status FROM cases WHERE source=?",(source,))
            status='rule_only';category='';confidence=None
            if result:
                status='reused' if p.get('ai_reused') else 'analyzed';category=result['category'];confidence=result['confidence'];reason=result['reason']
            r=self.recent_index.get(source)
            if r is not None:
                r.update(ai_status=status,ai_category=category,ai_confidence=confidence,ai_reason=reason)
                if result and category!='정상' and confidence>=.65 and not r['category']:r['category']='AI 검토 후보: '+category
            if existing:
                self.db.execute("UPDATE cases SET ai_status=?,ai_category=?,ai_confidence=?,ai_reason=? WHERE id=?",(status,category,confidence,reason,existing['id']))
            elif result and category!='정상' and confidence>=.65:
                ident=uid()
                self.db.execute("INSERT OR IGNORE INTO cases(id,source,room,person,name,body,category,status,agent,created,updated,identity,ai_status,ai_category,ai_confidence,ai_reason) VALUES(?,?,?,?,?,?,?,'pending',?,?,?,?,?,?,?,?)",(ident,source,p['room'],p['person'],p['name'],p['body'],'AI 검토 후보: '+category,p['agent'],p['created'],now(),p['identity'],status,category,confidence,reason))
                self.audit({'name':'로컬 AI'},'AI 검토 후보',ident)
    def rows(self,q,args=()):return [dict(r) for r in self.db.execute(q,args)]
    def one(self,q,args=()):return self.db.execute(q,args).fetchone()
    def setting(self,k):return json.loads(self.one("SELECT value FROM settings WHERE key=?",(k,))[0])
    def audit(self,u,a,d):self.db.execute("INSERT INTO audit(at,actor,action,detail) VALUES(?,?,?,?)",(now(),u['name'],a,str(d)[:400]))
    def create_user(self,name,role='operator'):
        name=str(name).strip()[:80]
        if not name or role not in ('admin','operator'):raise AppError('이름 또는 권한 오류')
        token=secrets.token_urlsafe(32); ident=uid()
        self.db.execute("INSERT INTO users VALUES(?,?,?,?,1)",(ident,name,role,digest(token)))
        return dict(id=ident,name=name,role=role,token=token)
    def auth(self,token):
        r=self.one("SELECT id,name,role FROM users WHERE token=? AND active=1",(digest(token),))
        if not r:raise AppError('로그인이 필요합니다.')
        return dict(r)
    def admin(self,u):
        if u['role']!='admin':raise AppError('관리자 권한 필요')
    def room(self,id):
        r=self.one("SELECT * FROM rooms WHERE id=? AND active=1",(id,))
        if not r:raise AppError('활성 회의실이 아닙니다.')
        return r
    def agent(self,u,id):
        r=self.one("SELECT * FROM agents WHERE id=? AND owner=?",(id,u['id']))
        if not r:raise AppError('연결 모듈 소유자 불일치')
        return r
    def expire(self):
        # A claimed send might have occurred; never auto-retry it.
        self.db.execute("UPDATE cases SET status='unknown',note='연결 응답 없음 — 실제 Zoom 발송 여부 확인 필요',updated=? WHERE status='sending' AND updated<?",(now(),now()-45))
    def state(self,u):
        self.expire()
        rooms=self.rows("SELECT * FROM rooms ORDER BY active DESC, name")
        agents=self.rows("SELECT id,room,kind,last FROM agents")
        cutoff=now()-12;online=collections.Counter();sdk_online=collections.Counter()
        for a in agents:
            if a['last']>=cutoff:
                online[a['room']]+=1
                if a['kind']=='sdk':sdk_online[a['room']]+=1
        for r in rooms:r['online']=online[r['id']];r['sdk_online']=sdk_online[r['id']]
        cases=self.rows("SELECT c.*,r.name room_name,(SELECT count(*) FROM cases x WHERE x.identity=c.identity AND x.status IN ('sent','manual_sent','demo_sent','retracted')) warning_count FROM cases c JOIN rooms r ON r.id=c.room ORDER BY c.created DESC LIMIT 500")
        counts={r['status']:r['count'] for r in self.rows("SELECT status,count(*) count FROM cases GROUP BY status")}
        result=dict(mode=self.mode,user=u,rooms=rooms,agents=agents,cases=cases,counts=counts,recent=[dict(x) for x in list(self.recent)[-80:]],paused=self.setting('paused'),warnings=self.setting('warnings'),rules=self.setting('rules'),ai=self.ai.snapshot())
        if u['role']=='admin':
            result.update(users=self.rows("SELECT id,name,role,active FROM users"),audit=self.rows("SELECT * FROM audit ORDER BY id DESC LIMIT 100"))
        return result
    def classify(self,room,person,message):
        normalized=norm(message); cats=[]
        for category,words in self.rule_cache:
            if any(w in normalized for w in words):cats.append(category)
        k=(room,person); t=now(); q=self.spam.setdefault(k,collections.deque(maxlen=12));q.append((t,normalized))
        self.spam.move_to_end(k)
        if sum(1 for when,body in q if t-when<=15 and body==normalized)>=3 or sum(1 for when,_ in q if t-when<=8)>=6:cats.append('도배')
        while len(self.spam)>5000:self.spam.popitem(last=False)
        return ' / '.join(cats)
    def ingest(self,u,p):
        if p.get('public') is not True: return {'ignored':'non-public'}
        room=str(p.get('room',''));self.room(room)
        name=str(p.get('name','')).strip()[:120]; person=str(p.get('person',''))[:160];body=str(p.get('body','')).strip()[:2000];kind=str(p.get('kind','manual'))
        if not name or not person or not body:raise AppError('발신자와 내용 필요')
        aid=str(p.get('agent','')); source=str(p.get('source',''))[:220]
        if kind=='sdk':
            a=self.agent(u,aid)
            if a['room']!=room or a['kind']!='sdk' or now()-a['last']>12:raise AppError('회의실 연결을 확인하십시오.')
            if not source or not person.startswith('zoom:'):raise AppError('Zoom 식별자 오류')
        else:
            if kind not in ('manual','demo') or (kind=='demo' and self.mode!='demo'):raise AppError('지원하지 않는 수집 방식')
            aid=''
            # Never equate manual display-name records with Zoom IDs.
            person='manual:'+room+':'+person
        identity=person
        if kind=='sdk':
            parts=person.split(':',2)
            if len(parts)==3 and parts[2]:identity='zoom-stable:'+parts[2]
        source=source or uid()
        if source in self.seen or self.one("SELECT id FROM cases WHERE source=?",(source,)):return {'duplicate':True}
        self.seen[source]=now()
        while len(self.seen)>10000:self.seen.popitem(last=False)
        category=self.classify(room,person,body)
        if p.get('report') is True:category=category or '운영진 수동 등록'
        created=now();id=None
        if category:
            id=uid()
            self.db.execute("INSERT INTO cases(id,source,room,person,name,body,category,status,agent,created,updated,identity) VALUES(?,?,?,?,?,?,?,'pending',?,?,?,?)",(id,source,room,person,name,body,category,aid,created,created,identity))
            self.audit(u,'감지',id)
        ctx_key=(room,identity);ctx=self.context.setdefault(ctx_key,collections.deque(maxlen=2));previous=list(ctx);ctx.append(body[:180]);self.context.move_to_end(ctx_key)
        while len(self.context)>2000:self.context.popitem(last=False)
        entry=dict(room=room,name=name,body=body,category=category,at=created,source=source,ai_status='rule_only')
        if len(self.recent)==self.recent.maxlen:self.recent_index.pop(self.recent[0]['source'],None)
        self.recent.append(entry);self.recent_index[source]=entry
        job=dict(room=room,person=person,identity=identity,name=name,body=body,source=source,agent=aid,created=created)
        # Worker never blocks ingestion. Case is committed before callback can acquire the Guard lock.
        job["priority"]=bool(category)
        if self.ai.submit(job,body,previous) and entry['ai_status']=='rule_only' and 'ai_reason' not in entry:
            entry['ai_status']='queued'
            if id:self.db.execute("UPDATE cases SET ai_status='queued' WHERE id=?",(id,))
        return {'id':id,'category':category} if id else {'normal':True}
    def handle(self,u,action,p):
        if action=='state':
            # Browser background polling may reuse a role-local snapshot for at most 250ms.
            # Explicit refreshes after an operator action still read the current database.
            if p.get('poll') is True:
                cached=self.poll_cache.get(u['role']);t=time.monotonic()
                if cached and t-cached[0]<.25:return {**cached[1],'user':u}
                data=self.state(u);self.poll_cache[u['role']]=(t,data);return data
            return self.state(u)
        if action=='export':
            self.admin(u);return {'cases':self.rows('SELECT c.*,r.name room_name FROM cases c JOIN rooms r ON r.id=c.room ORDER BY c.created DESC'),'audit':self.rows('SELECT * FROM audit ORDER BY id DESC')}
        if action=='room_add':
            self.admin(u);name=str(p.get('name','')).strip()[:100]
            if not name:raise AppError('회의실 이름 필요')
            id='manual-'+uid();self.db.execute("INSERT INTO rooms VALUES(?,?,1,?)",(id,name,now()));self.audit(u,'회의실 추가',name);return {'id':id}
        if action=='room_toggle':
            self.admin(u);room=str(p.get('room',''))
            if room=='main':raise AppError('본회의실은 종료할 수 없습니다.')
            active=int(bool(p.get('active')))
            if not self.one("SELECT id FROM rooms WHERE id=?",(room,)):raise AppError('회의실 없음')
            self.db.execute("UPDATE rooms SET active=?,updated=? WHERE id=?",(active,now(),room));self.audit(u,'회의실 상태',room);return {}
        if action=='user_add':
            self.admin(u);v=self.create_user(p.get('name',''),p.get('role','operator'));self.audit(u,'계정 추가',v['name']);return v
        if action=='user_revoke':
            self.admin(u);id=str(p.get('id',''))
            if id==u['id']:raise AppError('자기 계정은 폐기할 수 없습니다.')
            self.db.execute("UPDATE users SET active=0 WHERE id=?",(id,));self.audit(u,'계정 폐기',id);return {}
        if action=='settings':
            self.admin(u)
            for key in ('rules','warnings','paused','ai_enabled'):
                if key not in p:continue
                value=p[key]
                if key=='rules' and (not isinstance(value,dict) or len(value)>40 or any(not isinstance(k,str) or not isinstance(v,list) or len(v)>300 or any(not isinstance(w,str) or len(w)>100 for w in v) for k,v in value.items())):raise AppError('탐지 사전 형식 오류')
                if key=='warnings' and (not isinstance(value,list) or len(value)!=3 or any(not isinstance(w,str) or not 1<=len(w)<=500 for w in value)):raise AppError('경고 문구 3개 필요')
                if key in ('paused','ai_enabled') and not isinstance(value,bool):raise AppError('정지 여부 오류')
            for key in ('rules','warnings','paused','ai_enabled'):
                if key not in p:continue
                value=p[key]
                self.db.execute("UPDATE settings SET value=? WHERE key=?",(json.dumps(value,ensure_ascii=False),key))
                if key=='rules':self.rule_cache=self.compile_rules(value)
                if key=='ai_enabled':self.ai.configure(value)
            self.audit(u,'설정 변경',','.join(p));return {}
        if action=='sdk_signature':
            if self.mode!='live':raise AppError('시연 모드에서는 Zoom 연결 불가')
            mn=str(p.get('meeting','')).replace(' ','')
            allowed=os.getenv('ZOOM_MEETING_NUMBER','')
            key=os.getenv('ZOOM_CLIENT_ID','');secret=os.getenv('ZOOM_CLIENT_SECRET','')
            if not re.fullmatch(r'\d{9,11}',mn) or not allowed or mn!=allowed or not key or not secret:raise AppError('관리자가 Zoom SDK 자격 및 허용 회의 번호를 설정해야 합니다.')
            iat=now()-30; exp=iat+3600
            body=b64(b'{"alg":"HS256","typ":"JWT"}')+'.'+b64(json.dumps(dict(appKey=key,mn=mn,role=0,iat=iat,exp=exp,tokenExp=exp),separators=(',',':')).encode())
            return {'signature':body+'.'+b64(hmac.new(secret.encode(),body.encode(),hashlib.sha256).digest())}
        if action=='heartbeat':
            kind=p.get('kind','');aid=str(p.get('agent',''));rid=str(p.get('room',''));name=str(p.get('name',''))[:100]
            if kind not in ('sdk','manual','demo') or (kind=='sdk' and self.mode!='live') or (kind=='demo' and self.mode!='demo') or not re.fullmatch('[a-f0-9-]{16,64}',aid):raise AppError('연결 유형/ID 오류')
            if kind=='sdk' and rid.startswith('zoom-') and name:
                self.db.execute("INSERT OR IGNORE INTO rooms VALUES(?,?,1,?)",(rid,name,now()))
            self.room(rid)
            old=self.one("SELECT owner FROM agents WHERE id=?",(aid,))
            if old and old['owner']!=u['id']:raise AppError('연결 ID 충돌')
            self.db.execute("INSERT INTO agents VALUES(?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET room=excluded.room,kind=excluded.kind,last=excluded.last",(aid,u['id'],rid,kind,now()));return {}
        if action=='ingest':return self.ingest(u,p)
        if action=='demo':
            if self.mode!='demo':raise AppError('실제 모드에서는 샘플 생성 불가')
            rooms=[r['id'] for r in self.rows("SELECT id FROM rooms WHERE active=1")]
            samples=[('테스트 A','딴 이야기만 계속하자'),('테스트 B','시 발'),('테스트 C','https://example.invalid 광고'),('테스트 D','기숙사 신청은 언제인가요?'),('테스트 E','모욕 표현을 사용한 예시')]
            for i,(name,body) in enumerate(samples):self.ingest(u,dict(public=True,room=rooms[i%len(rooms)],name=name,person=str(i+1),body=body,kind='demo'))
            return {}
        if action=='jobs':
            a=self.agent(u,str(p.get('agent',''))); self.expire()
            if self.setting('paused') or now()-a['last']>12 or a['kind']!='sdk':return {'jobs':[]}
            self.room(a['room'])
            return {'jobs':self.rows("SELECT id,room,person,name,warning FROM cases WHERE status='approved' AND agent=? AND room=? ORDER BY created LIMIT 5",(a['id'],a['room']))}
        c=self.one("SELECT * FROM cases WHERE id=?",(str(p.get('id','')),))
        if not c:raise AppError('사건 없음')
        status=c['status']; id=c['id']; note=''
        if action=='claim_review':
            if status!='pending':raise AppError('이미 처리 중입니다.')
            self.db.execute("UPDATE cases SET status='review',owner=?,updated=? WHERE id=?",(u['name'],now(),id));self.audit(u,'검토 시작',id);return {}
        if action=='release_review':
            if status!='review':raise AppError('검토 중이 아닙니다.')
            new='pending'
        elif action=='dismiss':
            if status not in ('pending','review'):raise AppError('이미 처리되었습니다.')
            new='dismissed'
        elif action=='approve':
            if status not in ('pending','review'):raise AppError('이미 승인 또는 처리되었습니다.')
            if self.setting('paused'):raise AppError('경고 발송 일시정지 중')
            self.room(c['room'])
            count=self.one("SELECT count(*) FROM cases WHERE identity=? AND status IN ('sent','manual_sent','demo_sent','retracted')",(c['identity'],))[0]
            other=self.one("SELECT id FROM cases WHERE identity=? AND id<>? AND status IN ('approved','sending','manual_ready','unknown')",(c['identity'],id))
            if other:raise AppError('같은 식별자의 미완료 경고가 있습니다.')
            warning=self.setting('warnings')[min(count,2)]
            new='demo_sent' if self.mode=='demo' else ('approved' if c['agent'] else 'manual_ready')
            self.db.execute("UPDATE cases SET warning=? WHERE id=?",(warning,id))
        elif action=='take_job':
            a=self.agent(u,str(p.get('agent','')))
            if self.setting('paused') or status!='approved' or c['agent']!=a['id'] or c['room']!=a['room'] or now()-a['last']>12:raise AppError('해당 발송을 실행할 수 없습니다.')
            self.room(a['room']);new='sending'
        elif action=='ack':
            a=self.agent(u,str(p.get('agent','')))
            if status!='sending' or c['agent']!=a['id']:raise AppError('발송 상태 또는 연결 불일치')
            new='sent' if p.get('success') is True else ('failed' if p.get('preflight') is True else 'unknown');note=str(p.get('note',''))[:500]
        elif action=='manual_route':
            if status!='approved':raise AppError('발송이 시작되지 않은 승인만 수동 전환 가능')
            new='manual_ready';note='운영진 수동 전환 — 자동 SDK 발송 예약 해제'
        elif action=='cancel':
            if status not in ('approved','manual_ready'):raise AppError('이미 전송 시작 또는 완료된 경고')
            new='pending'
        elif action=='manual_confirm':
            if status not in ('manual_ready','failed','unknown'):raise AppError('수동 확인 대상이 아닙니다.')
            if p.get('confirmed') is not True:raise AppError('실제 Zoom 발송 여부 확인 필요')
            new='manual_sent';note='운영진이 Zoom에서 직접 발송 확인'
        elif action=='retract':
            if status not in ('sent','manual_sent','demo_sent'):raise AppError('정정할 발송 기록이 없습니다.')
            note=str(p.get('note','')).strip()[:500]
            if not note:raise AppError('정정 사유 필요')
            new='retracted'
        else:raise AppError('알 수 없는 작업')
        owner=c['owner'] if action in ('take_job','ack') else u['name']
        self.db.execute("UPDATE cases SET status=?,owner=?,note=?,updated=? WHERE id=?",(new,owner,note,now(),id));self.audit(u,action,id+' → '+new);return {'status':new}
class GuardHTTPServer(ThreadingHTTPServer):
    request_queue_size=128
    daemon_threads=True
    def __init__(self,*args,**kwargs):
        self.slots=threading.BoundedSemaphore(64);super().__init__(*args,**kwargs)
    def get_request(self):
        sock,addr=super().get_request();sock.settimeout(10);return sock,addr
    def process_request(self,request,client_address):
        if not self.slots.acquire(blocking=False):
            try:request.sendall(b"HTTP/1.0 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            except OSError:pass
            self.shutdown_request(request);return
        try:super().process_request(request,client_address)
        except BaseException:
            self.slots.release();raise
    def process_request_thread(self,request,client_address):
        try:super().process_request_thread(request,client_address)
        finally:self.slots.release()
class Handler(BaseHTTPRequestHandler):
    def log_message(self,*args):pass
    def send_json(self,obj,code=200):
        data=json.dumps(obj,ensure_ascii=False,separators=(',',':')).encode()
        accept=self.headers.get('Accept-Encoding','')
        compress=len(data)>4096 and any(part.strip().split(';')[0].strip()=='gzip' and not re.search(r'q\s*=\s*0(?:\.0+)?(?:\s*;|\s*$)',part) for part in accept.split(','))
        if compress:data=gzip.compress(data,compresslevel=1)
        self.send_response(code);self.send_header('Content-Type','application/json; charset=utf-8');self.send_header('Cache-Control','no-store');self.send_header('X-Content-Type-Options','nosniff');self.send_header('Vary','Accept-Encoding')
        if compress:self.send_header('Content-Encoding','gzip')
        self.send_header('Content-Length',str(len(data)));self.end_headers();self.wfile.write(data)
    def do_GET(self):
        route=urlparse(self.path).path
        if route=='/health':return self.send_json({'ok':True})
        file=(ROOT/'static'/('index.html' if route=='/' else route.lstrip('/'))).resolve()
        if not file.is_relative_to(ROOT/'static') or not file.is_file():return self.send_error(404)
        mime={'.html':'text/html; charset=utf-8','.js':'text/javascript; charset=utf-8','.css':'text/css; charset=utf-8','.json':'application/json','.wasm':'application/wasm'}.get(file.suffix,'application/octet-stream')
        data=file.read_bytes();self.send_response(200);self.send_header('Content-Type',mime);self.send_header('Cache-Control','no-store');self.send_header('X-Content-Type-Options','nosniff');self.send_header('Referrer-Policy','no-referrer');self.send_header('X-Frame-Options','DENY');self.send_header('Content-Length',str(len(data)));self.end_headers();self.wfile.write(data)
    def do_POST(self):
        if self.path!='/api':return self.send_error(404)
        try:
            n=int(self.headers.get('Content-Length','0'))
            if not 0<n<=200000:raise AppError('요청 크기 오류')
            body=json.loads(self.rfile.read(n))
            if not isinstance(body,dict) or not isinstance(body.get('data',{}),dict):raise AppError('요청 형식 오류')
            token=self.headers.get('Authorization','').removeprefix('Bearer ')
            with self.server.guard.lock,self.server.guard.db:
                u=self.server.guard.auth(token)
                data=self.server.guard.handle(u,body.get('action'),body.get('data',{}))
            self.send_json(data)
        except AppError as err:self.send_json({'error':str(err)},400)
        except (ValueError,TypeError,KeyError):self.send_json({'error':'잘못된 입력'},400)
        except Exception as err:
            print('API error:',type(err).__name__,flush=True);self.send_json({'error':'서버 오류'},500)
def main():
    parser=argparse.ArgumentParser();parser.add_argument('--live',action='store_true');parser.add_argument('--host',default='127.0.0.1');parser.add_argument('--port',type=int,default=8765);parser.add_argument('--no-browser',action='store_true');args=parser.parse_args()
    if args.live or args.host != '127.0.0.1':parser.error('Public demonstration is loopback-only and does not support live meetings')
    folder=ROOT/'data';folder.mkdir(exist_ok=True); mode='live' if args.live else 'demo'; app=Guard(folder/(mode+'.sqlite3'),mode)
    tokenfile=folder/(mode+'-admin-key.txt')
    with app.lock,app.db:
        if not app.one("SELECT id FROM users WHERE role='admin' AND active=1"):
            v=app.create_user('총괄 관리자','admin');tokenfile.write_text(v['token'],encoding='utf-8')
            try:tokenfile.chmod(0o600)
            except OSError:pass
    srv=GuardHTTPServer((args.host,args.port),Handler);srv.guard=app
    url=f'http://127.0.0.1:{args.port}/';print(f'[{mode}] {url}\n관리자 키 파일: {tokenfile}\n운영 중 이 창을 닫지 마세요.',flush=True)
    if not args.no_browser:webbrowser.open(url)
    try:srv.serve_forever()
    except KeyboardInterrupt:pass
    finally:srv.server_close();app.close()
if __name__=='__main__':main()
