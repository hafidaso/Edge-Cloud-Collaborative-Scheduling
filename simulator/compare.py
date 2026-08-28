#!/usr/bin/env python3
import argparse,json,os,subprocess,sys,statistics

def run(sim,case,exe):
    p=subprocess.run([sys.executable,sim,case,exe],capture_output=True,text=True,timeout=30)
    if p.returncode!=0:
        return {'ok':False,'error':p.stdout[-500:]+p.stderr[-500:]}
    return json.loads(p.stdout)

def main():
    ap=argparse.ArgumentParser();ap.add_argument('suite');ap.add_argument('solvers',nargs='+');a=ap.parse_args()
    sim=os.path.join(os.path.dirname(__file__),'simulator.py')
    manifest=json.load(open(os.path.join(a.suite,'manifest.json')))
    names=[os.path.basename(x) for x in a.solvers]
    totals={n:[] for n in names}; wins={n:0 for n in names}
    print('case\t'+'\t'.join(names))
    for fn in manifest:
        vals=[]
        for n,exe in zip(names,a.solvers):
            r=run(sim,os.path.join(a.suite,fn),exe)
            if not r.get('ok'): v=float('-inf')
            else:v=r['points'];totals[n].append(v)
            vals.append(v)
        mx=max(vals)
        for n,v in zip(names,vals):
            if v==mx:wins[n]+=1
        print(fn+'\t'+'\t'.join('ERR' if v==-float('inf') else f'{v:.3f}' for v in vals))
    print('\nSUMMARY')
    for n in names:
        x=totals[n]
        print(f'{n}: mean={statistics.mean(x):.3f} median={statistics.median(x):.3f} wins={wins[n]}/{len(manifest)}')
if __name__=='__main__':main()
