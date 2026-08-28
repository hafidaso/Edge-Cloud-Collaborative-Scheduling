#!/usr/bin/env python3
import json, math, random, os, argparse

SIZES=[1,2,4,8,16,32,64,128,256,512,1024,2048,4096]

def sat(x,base,scale,alpha=0.72,cap=None):
    v=base+scale*(x**alpha)
    return min(v,cap) if cap else v

def make_table(p):
    rows=[]
    for m in SIZES:
        rows.append({
            'batch_size':m,
            'prefill_pre': sat(m,p['ppre_b'],p['ppre_s'],0.62,p.get('ppre_cap')),
            'prefill_proc': sat(m,p['pproc_b'],p['pproc_s'],0.82,p.get('pproc_cap')),
            'prefill_post': sat(m,p['ppost_b'],p['ppost_s'],0.62,p.get('ppost_cap')),
            'decode_pre': sat(m,p['dpre_b'],p['dpre_s'],0.60,p.get('dpre_cap')),
            'decode_proc': sat(m,p['dproc_b'],p['dproc_s'],0.72,p.get('dproc_cap')),
            'decode_post': sat(m,p['dpost_b'],p['dpost_s'],0.60,p.get('dpost_cap')),
        })
    return rows

def reqs(rng,n,arrival_mode):
    out=[]; t=0.0
    for i in range(n):
        if arrival_mode=='burst':
            if i%24==0 and i: t += rng.uniform(15,80)
            else: t += rng.uniform(0,1.0)
        elif arrival_mode=='stream': t += rng.expovariate(1/5.0)
        elif arrival_mode=='dense': t += rng.uniform(0,0.08)
        elif arrival_mode=='two_wave':
            if i==n//2:t+=200
            else:t+=rng.uniform(0,0.2)
        lin=rng.randint(32,1024) if rng.random()<.9 else rng.randint(1025,4096)
        # Long outputs expose persistent cloud load and tail behavior.
        lout=max(1,min(128,int(rng.lognormvariate(2.5,0.75))))
        out.append({'arrival':round(t,9),'lin':lin,'lout':lout})
    return out

PRESETS={
'cloud_bound':dict(K=8,S=2.0,lat=0.08,bw=80,bpt=4096,L=48, arr='dense', n=120,
 p=dict(ppre_b=.4,ppre_s=.018,pproc_b=4,pproc_s=.22,ppost_b=.4,ppost_s=.015,dpre_b=.20,dpre_s=.018,dproc_b=2.5,dproc_s=.24,dpost_b=.20,dpost_s=.018)),
'link_latency':dict(K=8,S=3.0,lat=8.0,bw=1.0,bpt=64000,L=32, arr='burst', n=100,
 p=dict(ppre_b=.5,ppre_s=.025,pproc_b=3,pproc_s=.12,ppost_b=.5,ppost_s=.02,dpre_b=.3,dpre_s=.02,dproc_b=1.2,dproc_s=.08,dpost_b=.3,dpost_s=.02)),
'link_bandwidth':dict(K=6,S=2.0,lat=.3,bw=.08,bpt=125000,L=24, arr='stream', n=70,
 p=dict(ppre_b=.5,ppre_s=.02,pproc_b=2.5,pproc_s=.10,ppost_b=.5,ppost_s=.02,dpre_b=.25,dpre_s=.015,dproc_b=1.0,dproc_s=.06,dpost_b=.25,dpost_s=.015)),
'edge_bound':dict(K=8,S=8.0,lat=.2,bw=50,bpt=2048,L=32, arr='dense', n=150,
 p=dict(ppre_b=.8,ppre_s=.05,pproc_b=1.5,pproc_s=.06,ppost_b=.8,ppost_s=.05,dpre_b=1.0,dpre_s=.16,dproc_b=.5,dproc_s=.025,dpost_b=1.0,dpost_s=.16)),
'balanced_burst':dict(K=4,S=4.0,lat=1.5,bw=5,bpt=32000,L=64, arr='two_wave', n=96,
 p=dict(ppre_b=.5,ppre_s=.03,pproc_b=3,pproc_s=.15,ppost_b=.5,ppost_s=.03,dpre_b=.3,dpre_s=.04,dproc_b=1.8,dproc_s=.10,dpost_b=.3,dpost_s=.04)),
}

def make_case(name,seed,wtp=.9,slo1=5000.0,slo2=100.0,tp_ub=5.0,tp_base=0.0,dist_base=50.0,compute_scale=1.0):
    q=PRESETS[name]; rng=random.Random(seed)
    sy={'K':q['K'],'S':q['S'],'latency_in_ms':q['lat'],'bandwidth_gbps':q['bw'],'bytes_per_token':q['bpt'],'num_layers':q['L']}
    # Broad targets: local lab is for policy ranking, not reproducing hidden score constants.
    score={'SLO1':slo1,'SLO2':slo2,'tp_UB':tp_ub,'tp_base':tp_base,
           'dist_base':dist_base,'w_tp':wtp,'w_c':1-wtp}
    table=make_table(q['p'])
    if compute_scale != 1.0:
        for row in table:
            for col in ('prefill_pre','prefill_proc','prefill_post','decode_pre','decode_proc','decode_post'):
                row[col] *= compute_scale
    return {'system':sy,'score':score,'table':table,'requests':reqs(rng,q['n'],q['arr'])}

def main():
    ap=argparse.ArgumentParser();ap.add_argument('outdir');ap.add_argument('--seeds',type=int,default=4)
    ap.add_argument('--wtp',type=float,default=.9)
    ap.add_argument('--slo1',type=float,default=5000.0)
    ap.add_argument('--slo2',type=float,default=100.0)
    ap.add_argument('--tp-ub',type=float,default=5.0)
    ap.add_argument('--tp-base',type=float,default=0.0)
    ap.add_argument('--dist-base',type=float,default=50.0)
    ap.add_argument('--compute-scale',type=float,default=1.0)
    a=ap.parse_args()
    os.makedirs(a.outdir,exist_ok=True)
    manifest=[]
    for name in PRESETS:
        for s in range(a.seeds):
            fn=f'{name}_{s}.json'; path=os.path.join(a.outdir,fn)
            json.dump(make_case(name,1000+s,a.wtp,a.slo1,a.slo2,a.tp_ub,a.tp_base,a.dist_base,a.compute_scale),open(path,'w'),indent=2)
            manifest.append(fn)
    json.dump(manifest,open(os.path.join(a.outdir,'manifest.json'),'w'),indent=2)
    print(f'wrote {len(manifest)} cases to {a.outdir}')
if __name__=='__main__':main()
