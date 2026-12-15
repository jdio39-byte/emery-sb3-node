"""sb_cloud: TIER-3 standby node (Emery, Dec 15 2026). Runs on a free always-on cloud host (Hugging Face Space, Docker) and takes over the
PAPER TikTok-live watchers (yb = @youngbuffett, mogsy = @notmogsy) ONLY when BOTH the box and Joe's laptop stop covering them.
Signals (sb3 link, own key, receive-time based, no clock trust):
  b3 from the box  (sb3_box.py, 1/s): per-watcher ok + small state files + acks of cloud ledger lines.
  l3 from laptop   (sb3_laptop.py, 1/s): laptop alive + which watchers its own standby currently runs.
TAKEOVER watcher n when our link is up >=5 s AND box not ok for >BOX_STALE (5 s) AND
     (laptop silent >LAP_STALE (8 s)  OR  box silent >LAP_GRACE (30 s) while the laptop is alive but NOT running n (its takeover failed)).
HANDBACK when the box is ok again for FRESH (8 s) (min hold 15 s), or the laptop has been running n for LAP_HAND (20 s) (laptop is tier 2).
Ledger: every row the cloud pipeline writes during a lease is shipped (c3l) until the box acks it (b3 'acks'); the box dedups + reconciles.
Self-check: main loop heartbeat; a watchdog thread hard-exits the process if the loop stalls >30 s (the entrypoint loop restarts it in 2 s),
dead pipeline children are respawned in 2 s, /health on :PORT reports state (HF + box keep-awake pings hit it).
PAPER ONLY: live executors (yb_live.py, mog_live.py) are never started; no exchange keys exist on this host."""
import os,sys,json,time,threading,subprocess,signal,glob,hashlib,http.server,socketserver
sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from sb3common import Link,load_key
ROOT=os.environ.get("SB3_ROOT","/workspace"); D=os.environ.get("SB3_DIR",os.path.join(ROOT,"sb3"))+"/"; os.makedirs(D,exist_ok=True)
BOX_STALE=5.0; LAP_STALE=8.0; LAP_GRACE=30.0; FRESH=8.0; MIN_HOLD=15.0; LAP_HAND=20.0
PIPE_MODE=os.environ.get("SB3_PIPE","real"); TEST_LEDGER=os.environ.get("SB3_TEST_LEDGER")=="1"; NODE=os.environ.get("SB3_NODE","cloud")
def log(*a):
    try:
        p=D+"sb_cloud.log"
        if os.path.exists(p) and os.path.getsize(p)>2000000: os.replace(p,p+".1")
        line=time.strftime("%F %T ")+" ".join(str(x) for x in a); open(p,"a").write(line+"\n"); print(line,flush=True)
    except Exception: pass
def ev(**k):
    k["t"]=time.time(); k["ts"]=time.strftime("%F %T")
    try: open(D+"events.jsonl","a").write(json.dumps(k)+"\n")
    except Exception: pass
    log("EVENT",json.dumps(k))
PY=sys.executable
CFG={
 "yb":{"dir":ROOT+"/tiktok_youngbuffett","pythonpath":["v2"],
   "procs":[("capture",["capture.py"]),("frames",["frames.py"]),("transcribe",["transcribe.py"]),("merger",["merger.py"]),("mirror",["mirror.py"]),
            ("screen",["screen.py"]),("hi",["hi.py"]),("confirm",["confirm.py"])],
   "env":{"YB_MODEL":os.environ.get("SB3_WHISPER","base.en"),"YB_THREADS":os.environ.get("SB3_WTHREADS","2"),"OMP_NUM_THREADS":os.environ.get("SB3_WTHREADS","2")},
   "clean_files":["screen.offset","mirror_merged.offset","mirror.offset","chunks_index.jsonl","status.json"],
   "clean_globs":["chunks/*.raw","frames/*.jpg","frames_hi/*.jpg"],"mkdirs":["chunks","frames","frames_hi"],"seed":True,"ready_file":"status.json"},
 "mogsy":{"dir":ROOT+"/tiktok_mogsy","pythonpath":[],
   "procs":[("capture",["capture.py"]),("frames",["frames.py"]),("transcribe",["transcribe.py"]),("mirror",["mirror.py"]),("sessions",["sessions.py"])],
   "env":{"MG_MODEL":os.environ.get("SB3_WHISPER","base.en"),"MG_THREADS":os.environ.get("SB3_WTHREADS","2"),"OMP_NUM_THREADS":os.environ.get("SB3_WTHREADS","2")},
   "clean_files":["mirror_state.json","onscreen_candidates.jsonl","onscreen_entries.jsonl","chunks_index.jsonl","status.json"],
   "clean_globs":["chunks/*.raw","frames/*.jpg"],"mkdirs":["chunks","frames"],"seed":False,"ready_file":"status.json"},
}
if os.environ.get("SB3_LITE")=="1":   # 512 MB hosts: drop yb's context/confirmation OCR (hi.py = pressure panel context, confirm.py = side/size confirmation; neither is a trade trigger)
    CFG["yb"]["procs"]=[x for x in CFG["yb"]["procs"] if x[0] not in ("hi","confirm")]
if os.environ.get("SB3_WATCH"):   # which watchers this host covers (small hosts cannot hold both)
    for _k in list(CFG):
        if _k not in os.environ["SB3_WATCH"].split(","): del CFG[_k]
if PIPE_MODE=="dummy":   # protocol test: one tiny child per watcher that refreshes status.json (no TikTok, no STT)
    for n,c in CFG.items():
        c["dir"]=D+"dummy_"+n; c["pythonpath"]=[]; c["procs"]=[("dummy",["-c","import json,time,os\nwhile True:\n json.dump({'ts':time.time()},open('status.json.tmp','w')); os.replace('status.json.tmp','status.json'); time.sleep(2)"])]
        c["clean_globs"]=[]; c["mkdirs"]=[]; c["seed"]=False
class Pipe:
    def __init__(s,name): s.name=name; s.c=CFG[name]; s.D=s.c["dir"]; s.p={}; s.next_try={}; s.active=False; s.respawns=0; s.deaths={}; s.last_death=0.0
    def env(s):
        e=dict(os.environ); e["PYTHONPATH"]=":".join([s.D+"/"+x for x in s.c["pythonpath"]]+[s.D]); e["PYTHONUNBUFFERED"]="1"; e.update(s.c["env"])
        for k in list(e):
            if k.startswith("SB3_KEY"): e.pop(k)   # children never see the link key
        return e
    def _spawn(s,n,args):
        out=open(s.D+"/"+n+".out","ab")
        a=[PY,"-u"]+args
        pr=subprocess.Popen(a,cwd=s.D,env=s.env(),stdout=out,stderr=out,stdin=subprocess.DEVNULL,start_new_session=True)
        s.p[n]=pr; log("pipe",s.name,"spawn",n,pr.pid)
    def start(s,seed=None):
        os.makedirs(s.D,exist_ok=True)
        for f in s.c["clean_files"]:
            try: os.remove(s.D+"/"+f)
            except OSError: pass
        for g in s.c["clean_globs"]:
            for f in glob.glob(s.D+"/"+g):
                try: os.remove(f)
                except OSError: pass
        for d in s.c["mkdirs"]: os.makedirs(s.D+"/"+d,exist_ok=True)
        if seed and s.c["seed"]:
            for fn,txt in seed.items():
                try: open(s.D+"/"+os.path.basename(fn),"w").write(txt); log("seeded",s.name,fn,len(txt))
                except Exception as e: log("seed err",fn,e)
        s.active=True
        for n,a in s.c["procs"]: s._spawn(n,a)
    def poll(s):
        st={}
        if not s.active: return st
        for n,a in s.c["procs"]:
            pr=s.p.get(n)
            if pr is None or pr.poll() is not None:
                if time.time()>=s.next_try.get(n,0):
                    now=time.time(); dl=[t for t in s.deaths.get(n,[]) if now-t<120]+[now]; s.deaths[n]=dl; s.last_death=now
                    back=2 if len(dl)<5 else min(60,2*2**(len(dl)-4))   # crash loop -> exponential backoff, reported as churn
                    log("pipe",s.name,"child dead",n,"rc",None if pr is None else pr.returncode,"-> respawn (deaths/2min %d, next in %ds)"%(len(dl),back)); s.next_try[n]=now+back; s.respawns+=1; s._spawn(n,a)
                st[n]=False
            else: st[n]=True
        return st
    def ready(s):
        st=s.poll()
        if not st or not all(st.values()) or time.time()-s.last_death<10: return False   # ready = every child up and none died in the last 10 s
        try: return time.time()-os.path.getmtime(s.D+"/"+s.c["ready_file"])<45
        except OSError: return False
    def stop(s):
        s.active=False
        for n,pr in list(s.p.items()):
            try: os.killpg(pr.pid,signal.SIGKILL)
            except Exception: pass
            try: pr.wait(5)
            except Exception: pass
        s.p.clear(); log("pipe",s.name,"stopped")
P={n:Pipe(n) for n in CFG}
S={n:{"active":False,"box_ok":time.time(),"box_fresh":time.time(),"epoch":0,"t_take":0,"ledger_off":0,"ship_off":0,"lap_since":None,"st":{},"takes":[],"cool":0,"pend":None} for n in CFG}
L={"lap":time.time(),"lap_active":[],"box_any":time.time(),"acks":{},"start":time.time()}
OUT={}   # (n,epoch) -> list of [key,line] not yet acked by the box
lock=threading.Lock()
def on_msg(kind,o):
    now=time.time()
    with lock:
        if kind=="b3":
            L["box_any"]=now
            for n,h in (o.get("w") or {}).items():
                if n not in S: continue
                if h.get("ok"):
                    S[n]["box_ok"]=now
                    if S[n]["box_fresh"] is None: S[n]["box_fresh"]=now
                else: S[n]["box_fresh"]=None
            for n,st in (o.get("st") or {}).items():
                if n in S and st: S[n]["st"]=st
            for k,v in (o.get("acks") or {}).items(): L["acks"][k]=set(v)
        elif kind=="l3":
            L["lap"]=now; L["lap_active"]=list(o.get("active") or [])
link=Link(load_key("/workspace/secrets/sb3.key"),"sb3"+NODE,["b3","l3"],on_msg,log)
def ledger_path(n): return P[n].D+"/paper_trades.jsonl"
def collect(n):
    """append new ledger rows of the current epoch to OUT (keyed, kept until acked)."""
    s=S[n]; p=ledger_path(n)
    try: sz=os.path.getsize(p)
    except OSError: return
    if sz<s["ship_off"]: s["ship_off"]=0
    if sz==s["ship_off"]: return
    with open(p,"rb") as f: f.seek(s["ship_off"]); d=f.read()
    k=d.rfind(b"\n")
    if k<0: return
    s["ship_off"]+=k+1
    q=OUT.setdefault((n,s["epoch"]),[])
    for l in d[:k+1].decode("utf-8","ignore").splitlines():
        if l.strip(): q.append([hashlib.sha1(("%s|%d|%s"%(n,s["epoch"],l)).encode()).hexdigest()[:16],l[:3000]])
def ship():
    """(re)send every unacked row; drop acked ones and epochs older than 24 h."""
    now=time.time()
    for (n,ep),q in list(OUT.items()):
        ack=L["acks"].get("%s:%d"%(n,ep),set())
        q[:]=[x for x in q if x[0] not in ack]
        if not q or now-ep>86400: OUT.pop((n,ep),None); continue
        chunk=[]; size=0
        for x in q:
            if size+len(x[1])>6000 and chunk: link.pub("c3l",{"w":n,"epoch":ep,"rows":chunk}); chunk=[]; size=0
            chunk.append(x); size+=len(x[1])
        if chunk: link.pub("c3l",{"w":n,"epoch":ep,"rows":chunk})
def memstat():
    """container memory (cgroup v2/v1) in MB: (used, limit)"""
    for cur,mx in (("/sys/fs/cgroup/memory.current","/sys/fs/cgroup/memory.max"),("/sys/fs/cgroup/memory/memory.usage_in_bytes","/sys/fs/cgroup/memory/memory.limit_in_bytes")):
        try:
            u=int(open(cur).read())/1048576
            try: m=int(open(mx).read())/1048576
            except Exception: m=-1
            return round(u),round(m) if m<1e6 else -1
        except Exception: continue
    return -1,-1
def topprocs(k=14):
    out=[]
    for d in glob.glob("/proc/[0-9]*"):
        try:
            rss=0
            for l in open(d+"/status"):
                if l.startswith("VmRSS:"): rss=int(l.split()[1])//1024; break
            if rss<8: continue
            cmd=open(d+"/cmdline").read().replace(chr(0)," ").strip()
            out.append((rss,cmd.replace("/workspace/","").replace("python3 -u ","")[-48:]))
        except Exception: continue
    out.sort(reverse=True); return out[:k]
def takeover(n,now,why):
    s=S[n]; s["epoch"]=int(now); s["active"]=True; s["t_take"]=now; s["box_fresh"]=None; s["takes"]=[t for t in s["takes"] if now-t<3600]+[now]
    try: s["ship_off"]=os.path.getsize(ledger_path(n))
    except OSError: s["ship_off"]=0
    log("TAKEOVER",n,"epoch",s["epoch"],why)
    try: P[n].start(s["st"] or None)
    except Exception as e:
        log("TAKEOVER START FAILED",n,e); P[n].stop(); s["active"]=False; s["cool"]=now+30; ev(kind="takeover_failed",w=n,err=str(e)[:200]); return
    if TEST_LEDGER:
        try: open(ledger_path(n),"a").write(json.dumps({"type":"_test","_test":True,"w":n,"epoch":s["epoch"],"slug":"TEST","side":"up","book":"test","t":now})+"\n")
        except Exception: pass
    s["pend"]={"t_detect":now,"box_ok":s["box_ok"],"lap":L["lap"],"why":why}
def check_ready(n,now):
    s=S[n]; pd=s.get("pend")
    if not pd: return
    ok=P[n].ready()
    if ok or now-pd["t_detect"]>60:
        s["pend"]=None
        ev(kind="takeover",w=n,epoch=s["epoch"],why=pd["why"],ready=ok,detect_to_ready_s=round(now-pd["t_detect"],2),from_last_box_ok_s=round(now-pd["box_ok"],2),from_last_laptop_beat_s=round(now-pd["lap"],2))
def handback(n,now,why):
    s=S[n]; t0=time.time(); collect(n); P[n].stop(); s["active"]=False; s["box_fresh"]=None if why!="box" else s["box_fresh"]; s["lap_since"]=None
    ev(kind="handback",w=n,epoch=s["epoch"],why=why,held_s=round(now-s["t_take"],1),stop_s=round(time.time()-t0,2))
LOOP={"t":time.time()}
def watchdog():
    while True:
        time.sleep(5)
        if time.time()-LOOP["t"]>30:
            log("WATCHDOG: main loop stalled %.0fs -> hard exit (entrypoint restarts)"%(time.time()-LOOP["t"]))
            for p in P.values():
                try: p.stop()
                except Exception: pass
            os._exit(3)
threading.Thread(target=watchdog,daemon=True).start()
STATUS={}
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        b=json.dumps(STATUS).encode() if self.path.startswith("/health") or self.path=="/" else b"ok"
        self.send_response(200); self.send_header("Content-Type","application/json"); self.end_headers(); self.wfile.write(b)
    def log_message(self,*a): pass
def serve():
    try:
        socketserver.ThreadingTCPServer.allow_reuse_address=True
        socketserver.ThreadingTCPServer(("0.0.0.0",int(os.environ.get("PORT","7860"))),H).serve_forever()
    except Exception as e: log("http server err",e)
if os.environ.get("PORT") or os.environ.get("SPACE_ID"): threading.Thread(target=serve,daemon=True).start()
log("sb_cloud start pid",os.getpid(),"node",NODE,"pipe",PIPE_MODE)
last_beat=0; last_ship=0
while True:
    now=time.time(); LOOP["t"]=now
    try:
        up=link.up_for()>=5
        with lock:
            lap_age=now-L["lap"]; lap_act=set(L["lap_active"])
        for n,s in S.items():
            box_sil=now-s["box_ok"]; fresh=s["box_fresh"]
            lap_cov=lap_age<LAP_STALE and n in lap_act
            if lap_cov:
                if s["lap_since"] is None: s["lap_since"]=now
            else: s["lap_since"]=None
            if not s["active"]:
                if not up: continue   # our own link is down: silence proves nothing
                why=None
                if box_sil>BOX_STALE and lap_age>LAP_STALE: why="box silent %.1fs + laptop silent %.1fs"%(box_sil,lap_age)
                elif box_sil>LAP_GRACE and not lap_cov: why="box silent %.1fs, laptop alive but not covering"%box_sil
                if why and now>s["cool"]:
                    if len([t for t in s["takes"] if now-t<3600])>6: s["cool"]=now+600; log("FLAP GUARD",n); continue
                    takeover(n,now,why)
            else:
                P[n].poll(); check_ready(n,now)
                if now-s["t_take"]>=MIN_HOLD:
                    if fresh and now-fresh>=FRESH: handback(n,now,"box")
                    elif s["lap_since"] and now-s["lap_since"]>=LAP_HAND: handback(n,now,"laptop")
        if now-last_ship>=5:
            last_ship=now
            for n,s in S.items():
                if s["active"]: collect(n)
            ship()
        if now-last_beat>=1:
            last_beat=now
            act={n:s["epoch"] for n,s in S.items() if s["active"]}
            link.pub("c3",{"t":now,"node":NODE,"active":act,"ready":{n:P[n].ready() for n in act},"unacked":sum(len(q) for q in OUT.values()),"up_s":round(now-L["start"]),"churn":{n:sum(len([t for t in v if now-t<120]) for v in P[n].deaths.values()) for n in P}})
            STATUS.clear(); STATUS.update({"t":now,"node":NODE,"link":link.connected,"active":act,"box_ok_age":{n:round(now-s["box_ok"],1) for n,s in S.items()},
               "laptop_age":round(lap_age,1),"laptop_active":sorted(lap_act),"unacked":sum(len(q) for q in OUT.values()),"respawns":{n:P[n].respawns for n in P},"mem_mb":memstat()[0],"top":(topprocs() if act else []),"mem_max_mb":memstat()[1],"whisper":os.environ.get("SB3_WHISPER","base.en")})
            try: json.dump(STATUS,open(D+"status.json.tmp","w")); os.replace(D+"status.json.tmp",D+"status.json")
            except Exception: pass
    except Exception as e:
        import traceback; log("loop err",traceback.format_exc()[-400:])
    time.sleep(0.25)
