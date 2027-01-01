"""Uses DMXP from real programs that start together, crash, fork and reset the region.

    cargo build --release --example reset_region && cargo build --release
    python3 tests_py/feature.py

Works in a region of its own, unless DMXP_REGION is set. **It deletes that region.**
"""
import os, subprocess as sp, sys, time, random
os.environ.setdefault("DMXP_REGION", "featuretest")
import _path  # noqa: F401
from dmxp import ChannelFull, Consumer, DMXPError, Producer
ROOT=os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ME=[sys.executable, "-B", os.path.abspath(__file__)]
CTL=os.environ.get("CTL") or os.path.join(ROOT, "target/release/examples/reset_region")
FAILED=[]
def ctl(*a):
    r=sp.run([CTL,*a],capture_output=True,text=True,timeout=30); return r.returncode,(r.stdout+r.stderr).strip()
def spawn(*a): return sp.Popen(ME+[str(x) for x in a],stdout=sp.PIPE,text=True)
def child(cmd,*a):
    if cmd=="send":
        ch,tag,n,size=int(a[0]),a[1],int(a[2]),int(a[3])
        with Producer(ch) as p:
            for i in range(n): p.send(f"{tag}:{i}:".encode().ljust(size,b"."))
    elif cmd=="hold":
        p=Producer(int(a[0])); p.send("held"); print("ready",flush=True); time.sleep(60)
    elif cmd=="flood":
        p=Producer(int(a[0])); print("ready",flush=True); m=b"f"*int(a[1])
        while True:
            try: p.try_send(m)
            except ChannelFull: pass
def drain(c,quiet=0.3):
    out=[]
    while (m:=c.receive(quiet)) is not None: out.append(m.data)
    return out
def report(name,ok,detail):
    if not ok: FAILED.append(name)
    print(f"{'PASS' if ok else 'FAIL'}  {name}: {detail}",flush=True)
def main():
    ctl("force")
    ps=[spawn("send",1,f"p{k}",20,64) for k in range(16)]; codes=[p.wait(30) for p in ps]
    got=drain(Consumer(1)); report("16 programs start at once",codes==[0]*16 and len(set(got))==320,f"{len(set(got))}/320 messages, exit codes {set(codes)}")

    spawn("send",2,"small",3,50).wait(20); spawn("send",2,"large",3,100_000).wait(20); spawn("send",3,"other",1,50).wait(20)
    got=drain(Consumer(2)); report("unread messages survive other programs starting and exiting",[len(g) for g in got]==[50]*3+[100_000]*3,f"sizes {[len(g) for g in got]}")

    h=spawn("hold",4); h.stdout.readline(); rc,txt=ctl(); report("reset refused while a program is running",rc!=0,txt)
    h.kill(); h.wait(); spawn("send",4,"after",1,50).wait(20)
    got=drain(Consumer(4)); report("restart after kill -9 keeps the queue",len(got)==2 and got[0]==b"held",f"{len(got)}/2 messages")

    rounds,bad,slow=25,[],0
    for i in range(rounds):
        ctl("force"); ps=[spawn("send",1,"x",1,64) for _ in range(3)]
        time.sleep(random.uniform(0.02,0.12)); [p.kill() for p in ps]; [p.wait() for p in ps]
        t=time.time(); r=sp.run(ME+["send","5","ok","1","64"],capture_output=True,text=True,timeout=40); slow=max(slow,time.time()-t)
        if r.returncode: bad.append(r.stderr.strip().splitlines()[-1])
    report("next program starts after kill -9 during startup",not bad,f"{rounds-len(bad)}/{rounds} rounds, slowest {slow:.2f}s {bad[:1]}")

    ctl("force")
    for size in (64,4000):
        stuck=0; n=25
        for i in range(n):
            ch=10+i+(100 if size>64 else 0); f=spawn("flood",ch,size); f.stdout.readline(); c=Consumer(ch)
            end=time.time()+random.uniform(0.02,0.08)
            while time.time()<end: c.receive(0)
            f.kill(); f.wait(); drain(c,0.05)
            with Producer(ch) as p: p.send("marker")
            m=c.receive(0.5); stuck+=(m is None or m.data!=b"marker"); c.close()
        report(f"channel still works after kill -9 while sending {size} B",stuck==0,f"{stuck}/{n} channels stuck")

    ctl("force"); p=Producer(1); p.send("a"); r,w=os.pipe()
    if (pid:=os.fork())==0:
        try: p.send("from child"); p.close(); os.write(w,b"send succeeded")
        except BaseException as e: os.write(w,str(e).encode())
        os._exit(0)
    os.waitpid(pid,0); m=os.read(r,300).decode(); p.send("b"); got=drain(Consumer(1))
    report("forked child and parent both send with one handle",m=="send succeeded" and got==[b"a",b"from child",b"b"],f"{m}; received {got}")
    rc,txt=ctl("force"); c=None
    try: p.send("lost?"); s="send succeeded"
    except DMXPError as e: s=str(e)
    spawn("send",1,"new",1,50).wait(20); got=drain(Consumer(1)); report("old handle is refused after a forced reset",s!="send succeeded",f"{s}; new region holds {[g[:5] for g in got]}")
    p.close()
if len(sys.argv)>1: child(*sys.argv[1:])
else:
    main()
    sys.exit(bool(FAILED))
