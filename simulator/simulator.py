#!/usr/bin/env python3
import argparse, json, math, heapq, subprocess, sys, os, time
from collections import defaultdict

ST_ARR='ARRIVED'; ST_PPRE_RUN='P_PRE_RUNNING'; ST_PUP='P_UP_WAIT'; ST_PPROC_READY='P_PROC_READY'; ST_PPROC_RUN='P_PROC_RUNNING'; ST_PDOWN='P_DOWN_WAIT'; ST_PPOST_READY='P_POST_READY'; ST_PPOST_RUN='P_POST_RUNNING'; ST_DPRE_READY='D_PRE_READY'; ST_DPRE_RUN='D_PRE_RUNNING'; ST_DUP='D_UP_WAIT'; ST_DPROC_READY='D_PROC_READY'; ST_DPROC_RUN='D_PROC_RUNNING'; ST_DDOWN='D_DOWN_WAIT'; ST_DPOST_READY='D_POST_READY'; ST_DPOST_RUN='D_POST_RUNNING'; ST_FIN='FINISHED'

class ProtocolError(Exception): pass

def clamp01(x): return max(0.0,min(1.0,x))

class Sim:
    def __init__(self, sc, exe, timeout=2.0, verbose=False):
        self.sc=sc; self.exe=exe; self.timeout=timeout; self.verbose=verbose
        sy=sc['system']; sp=sc['score']
        self.K=int(sy['K']); self.S=float(sy['S']); self.lat=float(sy['latency_in_ms']); self.bw=float(sy['bandwidth_gbps']); self.bpt=int(sy['bytes_per_token']); self.L=int(sy['num_layers'])
        self.SLO1=float(sp['SLO1']); self.SLO2=float(sp['SLO2']); self.tpUB=float(sp['tp_UB']); self.tpbase=float(sp['tp_base']); self.distbase=float(sp['dist_base']); self.wtp=float(sp['w_tp']); self.wc=float(sp['w_c'])
        self.table=sc['table']; self.cols=['prefill_pre','prefill_proc','prefill_post','decode_pre','decode_proc','decode_post']
        self.curves={c:[] for c in self.cols}
        for row in self.table:
            b=int(row['batch_size'])
            for c in self.cols:
                v=float(row.get(c,-1))
                if v>=0: self.curves[c].append((b,v))
        for c in self.cols: self.curves[c].sort()
        self.reqs=[]
        for rid,r in enumerate(sc['requests']):
            self.reqs.append(dict(rid=rid, arrival=float(r['arrival']), lin=int(r['lin']), lout=int(r['lout']), remote=-1, state=None, next_layer=0, tokens=0, ppost=None, token_times=[]))
        self.edge_busy=False; self.cloud_busy=[False]*self.K
        self.events=[]; self.evseq=0; self.assignseq=0
        self.up_tail=0.0; self.down_tail=0.0
        self.now=0.0
        for r in self.reqs: self.push_event(r['arrival'],'ARR',{'rid':r['rid']},order=r['rid'])
        self.proc=None

    def interp(self,col,x):
        a=self.curves[col]
        if not a: raise ProtocolError(f'no task-time entries for {col}')
        if x<=a[0][0]: return a[0][1]
        if x>=a[-1][0]: return a[-1][1]
        lo=0; hi=len(a)-1
        while lo+1<hi:
            m=(lo+hi)//2
            if a[m][0]<=x: lo=m
            else: hi=m
        x0,y0=a[lo]; x1,y1=a[hi]
        return y0+(y1-y0)*(x-x0)/(x1-x0)

    def transfer_dur(self, length):
        return self.lat + 8.0*(length*self.bpt)/(self.bw*1e6)

    def push_event(self,t,typ,data,order=None):
        self.evseq+=1
        if order is None: order=self.evseq
        heapq.heappush(self.events,(float(t),self.evseq,typ,data,order))

    def queue_transfer(self,t,dirn,remote,kind,rids,length,queue_order):
        if dirn=='UP':
            start=max(t,self.up_tail); fin=start+self.transfer_dur(length); self.up_tail=fin
        else:
            start=max(t,self.down_tail); fin=start+self.transfer_dur(length); self.down_tail=fin
        data={'dir':dirn,'remote':remote,'kind':kind,'rids':list(rids),'length':length,'size':length*self.bpt}
        self.push_event(fin,'XDN',data,order=queue_order)

    def startup(self):
        p=self.proc
        sy=self.sc['system']; sp=self.sc['score']
        p.stdin.write(f"{self.K} {self.S:.9f} {self.lat:.9f} {self.bw:.9f} {self.bpt} {self.L}\n")
        p.stdin.write(f"{self.SLO1:.9f} {self.SLO2:.9f} {self.tpUB:.9f} {self.tpbase:.9f} {self.distbase:.9f} {self.wtp:.9f} {self.wc:.9f}\n")
        p.stdin.write(str(len(self.table))+"\n")
        for row in self.table:
            vals=[str(int(row['batch_size']))]
            for c in self.cols: vals.append(f"{float(row.get(c,-1)):.9f}")
            p.stdin.write(' '.join(vals)+"\n")
        p.stdin.flush()

    def read_line(self):
        line=self.proc.stdout.readline()
        if line=='':
            raise ProtocolError('solver closed stdout unexpectedly')
        return line.strip()

    def parse_assignments(self):
        line=self.read_line()
        while line=='': line=self.read_line()
        try: n=int(line)
        except: raise ProtocolError(f'expected assignment count, got {line!r}')
        if not (0<=n<=self.K+1): raise ProtocolError(f'illegal assignment count {n}')
        out=[]
        for j in range(n):
            line=self.read_line()
            while line=='': line=self.read_line()
            tok=line.split();
            if len(tok)<3: raise ProtocolError(f'bad assignment: {line}')
            server=tok[0]; step=tok[1:3]
            out.append((server,tok[1:],j,line))
        return out

    def require_req(self,rid,state):
        if not (0<=rid<len(self.reqs)): raise ProtocolError(f'bad rid {rid}')
        r=self.reqs[rid]
        if r['state']!=state: raise ProtocolError(f'rid {rid} state {r["state"]}, expected {state}')
        return r

    def schedule(self, server, spec, line_order, raw):
        self.assignseq+=1; ao=self.assignseq
        if server=='E':
            if self.edge_busy: raise ProtocolError('edge busy')
        elif server.startswith('C'):
            try:k=int(server[1:])
            except: raise ProtocolError(f'bad server {server}')
            if not (0<=k<self.K): raise ProtocolError(f'bad cloud {server}')
            if self.cloud_busy[k]: raise ProtocolError(f'{server} busy')
        else: raise ProtocolError(f'bad server {server}')
        if len(spec)<2: raise ProtocolError(f'bad task {raw}')
        A,B=spec[0],spec[1]
        dur=None; meta={'server':server,'raw':raw,'assign_order':ao}
        if server=='E' and A=='P' and B=='PRE':
            if len(spec)!=4: raise ProtocolError(raw)
            k=int(spec[2]); rid=int(spec[3]);
            if not (0<=k<self.K): raise ProtocolError('bad P PRE remote')
            r=self.require_req(rid,ST_ARR); r['remote']=k; r['state']=ST_PPRE_RUN
            dur=self.interp('prefill_pre',r['lin']); meta.update(kind='PPRE',rid=rid,remote=k,dur=dur)
        elif server.startswith('C') and A=='P' and B=='PROC':
            if len(spec)!=6: raise ProtocolError(raw)
            ls,le,k,rid=map(int,spec[2:6]); sk=int(server[1:])
            if k!=sk: raise ProtocolError('P PROC wrong server field')
            r=self.require_req(rid,ST_PPROC_READY)
            if r['remote']!=k: raise ProtocolError('P PROC wrong remote')
            if not (0<=ls<le<=self.L) or ls!=r['next_layer']: raise ProtocolError('illegal P PROC piece')
            full=self.interp('prefill_proc',r['lin']); dur=(le-ls)/self.L*full
            r['next_layer']=le; r['state']=ST_PPROC_RUN; meta.update(kind='PPROC',rid=rid,remote=k,ls=ls,le=le,dur=dur)
        elif server=='E' and A=='P' and B=='POST':
            if len(spec)!=4: raise ProtocolError(raw)
            k=int(spec[2]);rid=int(spec[3]); r=self.require_req(rid,ST_PPOST_READY)
            if r['remote']!=k: raise ProtocolError('P POST wrong remote')
            r['state']=ST_PPOST_RUN; dur=self.interp('prefill_post',r['lin']); meta.update(kind='PPOST',rid=rid,remote=k,dur=dur)
        elif server=='E' and A=='D' and B=='PRE':
            if len(spec)<5 or int(spec[2])!=-1: raise ProtocolError(raw)
            m=int(spec[3]); ids=list(map(int,spec[4:]));
            if m<1 or len(ids)!=m or len(set(ids))!=m: raise ProtocolError('bad D PRE group')
            for rid in ids: self.require_req(rid,ST_DPRE_READY)
            for rid in ids: self.reqs[rid]['state']=ST_DPRE_RUN
            dur=self.interp('decode_pre',m); meta.update(kind='DPRE',rids=ids,dur=dur)
        elif server.startswith('C') and A=='D' and B=='PROC':
            if len(spec)<5: raise ProtocolError(raw)
            k=int(spec[2]);m=int(spec[3]);ids=list(map(int,spec[4:]));sk=int(server[1:])
            if k!=sk or m<1 or len(ids)!=m or len(set(ids))!=m: raise ProtocolError('bad D PROC group')
            for rid in ids:
                r=self.require_req(rid,ST_DPROC_READY)
                if r['remote']!=k: raise ProtocolError('D PROC mixed remote')
            for rid in ids:self.reqs[rid]['state']=ST_DPROC_RUN
            dur=self.interp('decode_proc',m);meta.update(kind='DPROC',rids=ids,remote=k,dur=dur)
        elif server=='E' and A=='D' and B=='POST':
            if len(spec)<5 or int(spec[2])!=-1: raise ProtocolError(raw)
            m=int(spec[3]);ids=list(map(int,spec[4:]));
            if m<1 or len(ids)!=m or len(set(ids))!=m: raise ProtocolError('bad D POST group')
            for rid in ids:self.require_req(rid,ST_DPOST_READY)
            for rid in ids:self.reqs[rid]['state']=ST_DPOST_RUN
            dur=self.interp('decode_post',m);meta.update(kind='DPOST',rids=ids,dur=dur)
        else: raise ProtocolError(f'illegal task: {raw}')
        if server=='E': self.edge_busy=True
        else: self.cloud_busy[int(server[1:])]=True
        self.push_event(self.now+self.S+dur,'TDN',meta,order=ao)

    def process_group(self,t,group):
        # TDN side effects in assignment-line order. Other events are independent.
        events_out=[]
        tdns=sorted([x for x in group if x[2]=='TDN'], key=lambda x:x[4])
        others=[x for x in group if x[2]!='TDN']
        # ARR/XDN first for state; line order has no scheduling priority for participant.
        for _,_,typ,d,ordr in sorted(others,key=lambda x:x[1]):
            if typ=='ARR':
                r=self.reqs[d['rid']]; r['state']=ST_ARR
                events_out.append(f"ARR {r['rid']} {r['lin']}")
            elif typ=='XDN':
                for rid in d['rids']:
                    r=self.reqs[rid]
                    if d['kind']=='PRE':
                        if d['dir']=='UP':
                            if r['state']!=ST_PUP: raise ProtocolError('PRE UP XDN state')
                            r['state']=ST_PPROC_READY
                        else:
                            if r['state']!=ST_PDOWN: raise ProtocolError('PRE DOWN XDN state')
                            r['state']=ST_PPOST_READY
                    else:
                        if d['dir']=='UP':
                            if r['state']!=ST_DUP: raise ProtocolError('DEC UP XDN state')
                            r['state']=ST_DPROC_READY
                        else:
                            if r['state']!=ST_DDOWN: raise ProtocolError('DEC DOWN XDN state')
                            r['state']=ST_DPOST_READY
                events_out.append(f"XDN {d['dir']} {d['remote']} {d['size']} {d['kind']} {len(d['rids'])} "+' '.join(map(str,d['rids'])))
        # Process task completions and queue transfers in assignment order.
        for _,_,typ,d,ordr in tdns:
            server=d['server']
            if server=='E': self.edge_busy=False
            else: self.cloud_busy[int(server[1:])]=False
            kind=d['kind']
            # canonical TDN task spec from raw is already acceptable.
            # Remove server prefix from raw.
            raw=d['raw']; spec=raw.split(maxsplit=1)[1]
            events_out.append(f"TDN {server} {spec} {d['dur']:.9f}")
            if kind=='PPRE':
                r=self.reqs[d['rid']]; r['state']=ST_PUP
                self.queue_transfer(t,'UP',r['remote'],'PRE',[r['rid']],r['lin'],d['assign_order'])
            elif kind=='PPROC':
                r=self.reqs[d['rid']]
                if d['le']<self.L:
                    r['state']=ST_PPROC_READY
                else:
                    r['state']=ST_PDOWN
                    self.queue_transfer(t,'DOWN',r['remote'],'PRE',[r['rid']],r['lin'],d['assign_order'])
            elif kind=='PPOST':
                r=self.reqs[d['rid']]; r['state']=ST_DPRE_READY; r['ppost']=t
            elif kind=='DPRE':
                groups=defaultdict(list)
                for rid in d['rids']:
                    r=self.reqs[rid]; r['state']=ST_DUP; groups[r['remote']].append(rid)
                for remote in sorted(groups):
                    ids=groups[remote]
                    self.queue_transfer(t,'UP',remote,'DEC',ids,len(ids),d['assign_order']*16+remote)
            elif kind=='DPROC':
                ids=d['rids']
                for rid in ids:self.reqs[rid]['state']=ST_DDOWN
                self.queue_transfer(t,'DOWN',d['remote'],'DEC',ids,len(ids),d['assign_order'])
            elif kind=='DPOST':
                for rid in d['rids']:
                    r=self.reqs[rid]; r['tokens']+=1; r['token_times'].append(t)
                    if r['tokens']>=r['lout']:
                        r['state']=ST_FIN; events_out.append(f"FIN {rid}")
                    else:r['state']=ST_DPRE_READY
        return events_out

    def send_frame(self,t,lines):
        if self.verbose:
            print(f'\n@ {t:.9f}',file=sys.stderr)
            for z in lines: print('  <',z,file=sys.stderr)
        self.proc.stdin.write(f"{t:.9f}\n{len(lines)}\n")
        for z in lines:self.proc.stdin.write(z+'\n')
        self.proc.stdin.flush()
        ass=self.parse_assignments()
        if self.verbose:
            for _,_,_,raw in ass: print('  >',raw,file=sys.stderr)
        used=set()
        for server,spec,j,raw in ass:
            if server in used: raise ProtocolError('resource assigned twice in one response')
            used.add(server); self.schedule(server,spec,j,raw)

    def score(self):
        earliest=min(r['arrival'] for r in self.reqs)
        latest=max(r['token_times'][-1] for r in self.reqs)
        total=sum(r['lout'] for r in self.reqs)
        elapsed=latest-earliest
        tp=total/elapsed if elapsed>0 else float('inf')
        normtp=clamp01((tp-self.tpbase)/(self.tpUB-self.tpbase))
        tdr=sum(r['ppost']-r['arrival'] for r in self.reqs)/len(self.reqs)
        gaps=[]
        for r in self.reqs:
            a=r['token_times']
            gaps.extend(a[i]-a[i-1] for i in range(1,len(a)))
        tpot=sum(gaps)/len(gaps) if gaps else 0.0
        et=max(0.0,(tdr-self.SLO1)/self.SLO1); ep=max(0.0,(tpot-self.SLO2)/self.SLO2)
        dist=math.hypot(et,ep)
        if self.distbase>0: normc=clamp01(1.0-dist/self.distbase)
        else: normc=1.0 if dist==0 else 0.0
        ns=self.wtp*normtp+self.wc*normc
        return {'points':1000*ns,'tp':tp,'mean_tdr':tdr,'mean_tpot':tpot,'dist':dist,'norm_tp':normtp,'norm_c':normc,'normalized_score':ns,'elapsed':elapsed,'total_tokens':total}

    def run(self):
        self.proc=subprocess.Popen([self.exe],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,bufsize=1)
        try:
            self.startup()
            while True:
                if not self.events:
                    if all(r['state']==ST_FIN for r in self.reqs): break
                    raise ProtocolError('stuck: unfinished requests and no future event')
                t=self.events[0][0]; self.now=t; group=[]
                while self.events and abs(self.events[0][0]-t)<=1e-12: group.append(heapq.heappop(self.events))
                lines=self.process_group(t,group)
                self.send_frame(t,lines)
                if all(r['state']==ST_FIN for r in self.reqs):
                    self.proc.stdin.write('END\n'); self.proc.stdin.flush(); break
            try:self.proc.stdin.close()
            except:pass
            self.proc.wait(timeout=self.timeout)
            if self.proc.returncode not in (0,None): raise ProtocolError(f'solver exit code {self.proc.returncode}')
            return self.score()
        except Exception:
            try:self.proc.kill()
            except:pass
            err=''
            try:err=self.proc.stderr.read()
            except:pass
            if err: print('solver stderr:\n'+err,file=sys.stderr)
            raise


def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('scenario');ap.add_argument('solver');ap.add_argument('--verbose',action='store_true')
    a=ap.parse_args()
    sc=json.load(open(a.scenario))
    sim=Sim(sc,a.solver,verbose=a.verbose)
    try:r=sim.run()
    except ProtocolError as e:
        print(json.dumps({'ok':False,'error':str(e)},indent=2));sys.exit(2)
    print(json.dumps({'ok':True,**r},indent=2))
if __name__=='__main__':main()
