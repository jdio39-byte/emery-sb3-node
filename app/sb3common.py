"""sb3common: tier-3 (cloud) standby link (Emery, Dec 15 2026). Same design as nearcert99/failover/link/linkcommon.Fast but with its OWN
32-byte key (secrets/sb3.key) and own topic namespace, so the cloud host never holds the 99c link key. Transport: MQTT over WSS :443 to
public.cloud.shiftr.io. Every payload is AES-256-GCM sealed + authenticated (kind = associated data); anything that fails auth is ignored.
Kinds: b3 = box beat, l3 = laptop beat, c3 = cloud beat/lease, c3l = cloud ledger chunk, b3a = box ack. Never carries code, keys or orders."""
import os,json,time,hashlib,base64,threading
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
import paho.mqtt.client as mqtt
BROKER=("public.cloud.shiftr.io",443,"/")
def load_key(path=None):
    b=os.environ.get("SB3_KEY_B64")
    if b: return base64.b64decode(b)
    return open(path,"rb").read()
def topic(key,kind): return "sb3/"+hashlib.sha256(key+b"sb3-topic-v1").hexdigest()[:24]+"/"+kind
def seal(key,kind,obj):
    n=os.urandom(12); return base64.urlsafe_b64encode(n+AESGCM(key).encrypt(n,json.dumps(obj,separators=(",",":")).encode(),kind.encode())).decode()
def unseal(key,kind,s):
    try: b=base64.urlsafe_b64decode(s); return json.loads(AESGCM(key).decrypt(b[:12],b[12:],kind.encode()))
    except Exception: return None
class Link:
    def __init__(s,key,cid,subs,on_msg,log):
        s.key=key; s.on_msg=on_msg; s.log=log; s.subs=list(subs); s.connected=False; s.up_since=0.0; s.rx=0.0
        c=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,client_id="%s-%s"%(cid,os.urandom(4).hex()),transport="websockets")
        c.tls_set(); c.ws_set_options(path=BROKER[2]); c.username_pw_set("public","public"); c.reconnect_delay_set(1,4)
        def _oc(cl,ud,fl,rc,pr=None):
            ok=not rc.is_failure if hasattr(rc,"is_failure") else rc==0
            s.connected=ok; s.up_since=time.time(); s.log("sb3 link connect",ok,str(rc)[:30])
            for k in s.subs: cl.subscribe(topic(key,k),qos=0)
        def _od(cl,ud,fl,rc,pr=None): s.connected=False; s.log("sb3 link disconnect",str(rc)[:40])
        def _om(cl,ud,m):
            for k in s.subs:
                if m.topic==topic(key,k):
                    o=unseal(key,k,m.payload.decode(errors="ignore"))
                    if o is not None:
                        s.rx=time.time()
                        try: s.on_msg(k,o)
                        except Exception as e: s.log("on_msg err",type(e).__name__,str(e)[:120])
                    return
        c.on_connect=_oc; c.on_disconnect=_od; c.on_message=_om; s.c=c
        c.connect_async(BROKER[0],BROKER[1],keepalive=10); c.loop_start()
    def up_for(s): return time.time()-s.up_since if s.connected else 0.0
    def pub(s,kind,obj):
        if not s.connected: return False
        try: return s.c.publish(topic(s.key,kind),seal(s.key,kind,obj),qos=0).rc==0
        except Exception: return False
def rowkey(o):
    """reconcile key for paper ledger rows written by different runners (box / laptop / cloud): ((type, market, side, book), time)."""
    mk=o.get("slug") or o.get("ticker") or o.get("market") or ""
    t=o.get("t_detect") or o.get("t") or o.get("ts") or o.get("t_open") or 0
    try: t=float(t)
    except Exception: t=0.0
    return (str(o.get("type","")),str(mk),str(o.get("side","")),str(o.get("book",""))),t
def same_row(a,b,win=45.0):
    ka,ta=rowkey(a); kb,tb=rowkey(b)
    return ka==kb and (ta==0 or tb==0 or abs(ta-tb)<=win)
