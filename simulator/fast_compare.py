#!/usr/bin/env python3
import sys, os, glob, json, subprocess
from concurrent.futures import ProcessPoolExecutor

suites = [
    'suite',
    'suite_t9',
    'suite_t14',
    'suite_t10_dproc',
    'suite_t3_barrier',
    'suite_loose50_cohort',
    'suite_sparse65_lst',
    'suite_tp80_fast',
    'suite_tp80_slow',
    'suite_tp80_width'
]

def run_one(args):
    json_path, bin_a, bin_b = args
    try:
        res_a = subprocess.run(['python3', 'simulator.py', json_path, bin_a], capture_output=True, text=True, timeout=10)
        res_b = subprocess.run(['python3', 'simulator.py', json_path, bin_b], capture_output=True, text=True, timeout=10)
        pts_a = json.loads(res_a.stdout)['points']
        pts_b = json.loads(res_b.stdout)['points']
        return json_path, pts_a, pts_b, pts_b - pts_a
    except Exception as e:
        return json_path, 0, 0, 0

def main():
    if len(sys.argv) < 3:
        print("Usage: python3 fast_compare.py <bin_anchor> <bin_candidate> [suite_name]")
        sys.exit(1)
    bin_a, bin_b = sys.argv[1], sys.argv[2]
    target_suite = sys.argv[3] if len(sys.argv) > 3 else None

    tasks = []
    for s in suites:
        if target_suite and s != target_suite:
            continue
        files = sorted(glob.glob(f'{s}/*.json'))
        for f in files:
            if 'manifest' in f: continue
            tasks.append((f, bin_a, bin_b))

    print(f"Running comparison on {len(tasks)} test cases using parallel workers...", flush=True)
    with ProcessPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(run_one, tasks))

    exact = 0
    gains = 0
    losses = 0
    total_delta = 0.0
    suite_stats = {}

    for path, pts_a, pts_b, delta in results:
        suite = path.split('/')[0]
        if suite not in suite_stats:
            suite_stats[suite] = {'exact': 0, 'gains': 0, 'losses': 0, 'delta': 0.0, 'count': 0}
        st = suite_stats[suite]
        st['count'] += 1
        st['delta'] += delta
        total_delta += delta

        if abs(delta) < 1e-5:
            exact += 1
            st['exact'] += 1
        elif delta > 0:
            gains += 1
            st['gains'] += 1
            print(f"  GAIN in {path}: {pts_a:.3f} -> {pts_b:.3f} (+{delta:.4f})", flush=True)
        else:
            losses += 1
            st['losses'] += 1
            print(f"  LOSS in {path}: {pts_a:.3f} -> {pts_b:.3f} ({delta:.4f})", flush=True)

    print("\n" + "="*70, flush=True)
    for s, st in suite_stats.items():
        print(f"Suite {s:<22}: {st['count']:>3} tests | exact={st['exact']:>3}, gains={st['gains']:>2}, losses={st['losses']:>2} | mean_delta={st['delta']/st['count']:+.4f}", flush=True)
    print("="*70, flush=True)
    print(f"TOTAL: {len(results)} tests | Exact: {exact}, Gains: {gains}, Losses: {losses} | Mean Delta: {total_delta/len(results):+.6f}", flush=True)

if __name__ == '__main__':
    main()
