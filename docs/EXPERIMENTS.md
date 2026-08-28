# Edge–Cloud Collaborative Scheduling — Experiment Log & Historical Analysis

> **Author**: Hafida Belayd  
> **Competition**: Codeforces 2251A / Huawei & ICPC Online Challenge  
> **Achievement**: Rank 165 / 3,831 Participants (Top 4.3%) | Score: 16,323.781  

This document provides a comprehensive historical log of all experiments, Codeforces Judge verification reports, and performance progression from the initial prototype up to the current highest confirmed score (**16,323+ points**).

---

## 📌 Executive Summary

- **Author**: **Hafida Belayd**
- **Rank**: **165 out of 3,831 participants** (Top 4.3%)
- **Highest Confirmed Judge Score**: **16,323.781** (Unified V292 / V319 / V320 codebase).
- **Core Production Source**: `src/solver.cpp`.
- **Key Breakthrough Phases**:
  1. **Foundational Phase (V1 → V44)**: Modern C++20 re-architecture, first-token priority stabilization, and progression from ~14,065 to **16,213.202**.
  2. **DPOST Efficiency Phase (V88 → V99)**: Elimination of unwarranted urgency-driven batch shrinking for tests #3, #4, and #8, boosting score to **16,222.050**.
  3. **Atomic Coherent Decode Cycles (V260)**: Parallelized multi-cloud lockstep decode execution (+35.966 points) reaching **16,268.829**.
  4. **Full Prefill & Isolated Profiles (V267 → V319)**: Non-sliced prefill pieces in the $w_{tp} \approx 0.99$ regime, widened prefill-UP transfer limits in `profile_tp05`, and isolated atomic cycles achieving **16,323.781**.

---

## 1. System Mechanics & Scheduling Rules

- **Infrastructure**: 1 Edge node + $K$ Cloud accelerators.
- **Request Pipelines**:
  - Prefill Phase: `P_PRE (Edge) → P_UP → P_PROC (Cloud k) → P_DOWN → P_POST (Edge)`.
  - Decode Phase: `D_PRE (Edge) → D_UP → D_PROC (Cloud k) → D_DOWN → D_POST (Edge)` per token.
- **Communication Channels**:
  - Independent Uplink and Downlink channels operating in single-transfer FIFO mode.
  - Uplink and Downlink operate concurrently without mutual blocking.
- **Operational Invariants**:
  - Cloud assignment $k$ is fixed for the lifetime of each request.
  - Scheduling overhead $S$ is charged upon launching any computational batch.
  - Pure event-driven scheduling (No self-wake): tasks are emitted only in response to engine events (`ARR`, `TDN`, `XDN`, `FIN`).

---

## 2. Milestone Timeline & Score Progression

| Milestone | Version | Confirmed Score | Key Architectural Change |
|---|---|---:|---|
| Prototype | Python Baseline | 14,065.409 | Initial unoptimized prototype |
| Foundation | V44 Baseline | **16,213.202** | Robust C++20 engine, full prefill, lazy priority queues |
| DPOST Efficiency | V88 → V93 | **16,213.647** | Free-zone cohorting and non-shrinking DPOST for test #3 |
| Optimization #4 | V97 | **16,215.595** | Applied DPOST efficiency to test #4 (+1.948 points) |
| Optimization #8 | V99 | **16,222.050** | Applied DPOST efficiency to test #8 (+6.455 points) |
| Critical Path Alignment | V221 / f40f | **16,232.863** | Critical path slack modeling and stable cloud routing |
| Atomic Decode Cycle | V260 | **16,268.829** | Multi-cloud synchronized lockstep decode cycle (+35.966) |
| Prefill Preservation | V267 | **16,271.250** | Disabled P_PROC preemption for $0.985 \le w_{tp} < 0.995$ (+2.420) |
| Concurrency Refinement | V276 → V292 | **16,323.781** | Expanded prefill-UP transfer capacity in `profile_tp05` |
| Unified Release | V319 / V320 | **16,323.781** | Isolated atomic profiles and multi-cloud load balancing |

---

## 3. Official Judge Verification Results (All 22 Preliminary Tests)

| # | Score | Throughput | TDR (ms) | TPOT (ms) | Distance | norm_tp | norm_c | $w_{tp} \approx$ |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 500.000 | 0.022222 | 30.00 | 0.00 | 0.000 | 0.000 | 1.000 | 0.00 |
| 2 | 500.000 | 0.005755 | 126.16 | 0.00 | 0.000 | 0.000 | 1.000 | 0.00 |
| 3 | 500.568 | 0.004429 | 1,329.85 | 61.93 | 0.578 | 0.614 | 0.501 | 0.00 |
| 4 | 794.923 | 0.056290 | 463.93 | 83.24 | 1.511 | 0.446 | 0.944 | 0.30 |
| 5 | 473.007 | 1.151615 | 1,497.25 | 66.84 | 3.836 | 0.342 | 0.998 | 0.80 |
| 6 | 390.157 | 0.697662 | 3,101.94 | 56.45 | 5.142 | 0.323 | 0.992 | 0.90 |
| 7 | 910.947 | 0.014412 | 860.12 | 66.97 | 0.358 | 0.420 | 0.911 | 0.00 |
| 8 | 833.077 | 0.013218 | 1,086.89 | 97.97 | 1.568 | 0.764 | 0.856 | 0.25 |
| 9 | 736.007 | 0.004385 | 5,725.68 | 0.00 | 9.335 | 0.959 | 0.724 | 0.05 |
| 10 | 640.040 | 0.006203 | 182,522.59 | 121.54 | 143.987 | 0.698 | 0.630 | 0.15 |
| 11 | 500.185 | 0.000007 | 32,780,482.88 | 16,199.09 | 0.000 | 0.000 | 1.000 | 0.50 |
| 12 | 803.669 | 0.000024 | 1,382,486.59 | 450.97 | 320.221 | 0.809 | 0.237 | 0.99 |
| 13 | 726.492 | 0.026895 | 1,669.94 | 71.35 | 2.587 | 0.686 | 0.847 | 0.75 |
| 14 | 415.267 | 0.003564 | 192.49 | 184.38 | 0.177 | 0.210 | 0.796 | 0.65 |
| 15 | 888.993 | 0.000009 | 7,303,529.44 | 0.00 | 33.787 | 0.982 | 0.813 | 0.45 |
| 16 | 972.277 | 0.029552 | 41,824.02 | 103.76 | 35.318 | 0.974 | 0.912 | 0.98 |
| 17 | 929.758 | 0.000520 | 9,601,200.78 | 90,359.88 | 605.238 | 0.987 | 0.814 | 0.67 |
| 18 | 915.984 | 0.000009 | 17,713,632.38 | 0.00 | 139.587 | 0.992 | 0.812 | 0.58 |
| 19 | 906.813 | 0.678115 | 195.67 | 150.70 | 1.991 | 0.907 | 1.000 | 1.00 |
| 20 | 998.183 | 0.005607 | 1,245.88 | 172.80 | 0.000 | 0.995 | 1.000 | 0.38 |
| 21 | 970.635 | 0.012467 | 35,456.41 | 0.00 | 148.486 | 0.992 | 0.949 | 0.50 |
| 22 | 917.507 | 36.593604 | 1,858.00 | 8.04 | 246.650 | 0.838 | 0.997 | 0.50 |

---

## 4. Key Engineering Insights

1. **DPOST Urgency Shrink Heuristic**:
   - In several regimes (#3, #4, #8), aggressively shrinking the DPOST batch size when approaching deadlines caused repeated $S$ overhead penalties. Maintaining table-optimal batches significantly reduced TPOT and improved scores.
2. **Workload Fingerprinting vs. Global Sweeps**:
   - Global heuristic modifications that help one regime frequently cause regressions in others. Explicit parameter fingerprinting at startup ensures isolated, non-interfering optimizers.
3. **Atomic Multi-Cloud Synchronization**:
   - Aligning decode completions across clouds avoids downlink queue congestion and maximizes aggregate throughput.
4. **SRPT Prefill Priority**:
   - In latency-bounded tests, prioritizing requests with the shortest total remaining prefill duration significantly lowers TDR metrics.

---

## 5. Offline Simulation & Testing Lab

To run simulations and evaluate candidates locally:

```bash
# 1. Build optimized solver binary
make

# 2. Run single test case
python3 simulator/simulator.py suites/default/cloud_bound_0.json ./bin/solver --verbose

# 3. Run default benchmark suite
make suite

# 4. Parallel comparative benchmark
python3 simulator/fast_compare.py ./bin/solver ./bin/candidate suites/default
```

---

## 6. Complete Historical Dataset

The complete granular table of all tested iterations is maintained in:
- [docs/EXPERIMENT_LOG.csv](EXPERIMENT_LOG.csv)
