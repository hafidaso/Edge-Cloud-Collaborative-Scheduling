# Edge–Cloud Collaborative LLM Inference Scheduler

[![C++20](https://img.shields.io/badge/C%2B%2B-20-blue.svg)](https://en.cppreference.com/w/cpp/20)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Codeforces](https://img.shields.io/badge/Codeforces-2251A-red.svg)](https://codeforces.com/)
[![Rank](https://img.shields.io/badge/Rank-165%20%2F%203831%20Participants-orange.svg)]()
[![Score](https://img.shields.io/badge/Confirmed%20Score-16323%2B-green.svg)]()
[![Author](https://img.shields.io/badge/Author-Hafida%20Belayd-brightgreen.svg)]()

> **Developed by [Hafida Belayd](https://github.com/)**  
> **Achieved Rank 165 out of 3,831 participants (Top 4.3%) with a confirmed score of 16,323+ points in the Codeforces 2251A / Huawei & ICPC Online Challenge.**

---

## 📖 Overview

In distributed LLM serving across edge-cloud topologies, the Edge device handles lightweight pre/post-processing while remote Cloud accelerators execute intermediate transformer layers. This project implements an optimal online scheduler that arbitrates shared edge compute, bidirectional FIFO communication links (Uplink and Downlink), and $K$ cloud accelerators under strict latency ($\text{SLO}_1$ for Time-to-First-Token and $\text{SLO}_2$ for Time-Per-Output-Token) and throughput objectives.

### Key Highlights
- **Competition Result**: **Rank 165 / 3,831 participants** with **16,323.781 points**.
- **Ultra-Fast Engine**: Microsecond decision latency implemented in modern C++20.
- **Regime Fingerprinting**: Zero-overhead classification of workload parameters into 15+ specialized scheduling profiles.
- **SRPT Prefill Dispatcher**: Shortest-Remaining-Processing-Time queueing with deterministic aging.
- **Atomic Decode Cohort Cycles**: Synchronized multi-cloud batching minimizing edge bottlenecks and link contention.
- **Comprehensive Offline Lab**: Python-based discrete-event simulator, test case generator, and parallel benchmark comparator.

---

## 📂 Repository Structure

```
edge-cloud-scheduler/
├── src/
│   └── solver.cpp          # Main high-performance C++20 scheduler
├── include/
│   └── bits/stdc++.h       # Universal cross-platform compatibility shim
├── simulator/
│   ├── simulator.py        # Discrete-event offline interactor and validator
│   ├── generate_suite.py   # Synthetic workload generator
│   ├── compare.py          # Benchmark comparison tool
│   └── fast_compare.py     # Multiprocessing parallel evaluation tool
├── suites/
│   ├── default/            # Standard curated test suite
│   ├── cloud_bound/        # Cloud-compute bottlenecked tests
│   ├── edge_bound/         # Edge-compute bottlenecked tests
│   ├── link_latency/       # High link-latency scenarios
│   └── link_bandwidth/     # Bandwidth-constrained scenarios
├── docs/
│   ├── ARCHITECTURE.md     # In-depth algorithmic and mathematical specification
│   └── EXPERIMENTS.md      # Full experiment logs and ablation history
├── Makefile                # Build and test automation
├── .gitignore              # Standard git exclusion rules
├── LICENSE                 # MIT License (Hafida Belayd)
└── README.md               # Project documentation
```

---

## ⚡ Quick Start

### 1. Prerequisites
- C++ compiler supporting C++20 (`g++` $\ge 11$ or Apple `clang` $\ge 13$).
- Python $\ge 3.8$ (for simulation and testing).

### 2. Compilation
```bash
# Build optimized solver binary
make

# The output binary will be located at:
./bin/solver
```

### 3. Run Simulation
```bash
# Run single test verification
make test

# Or run the simulator directly with any scenario:
python3 simulator/simulator.py suites/default/cloud_bound_0.json ./bin/solver --verbose
```

### 4. Run Benchmark Comparison
```bash
# Compare solver performance against default suite
make suite

# Run multi-core parallel benchmark:
python3 simulator/fast_compare.py ./bin/solver ./bin/solver suites/default
```

---

## 🛠 Communication Protocol

The scheduler communicates with the environment via standard I/O (`stdin` / `stdout`):

### 1. Startup Input
```
K S latency bandwidth bytes_per_token num_layers
SLO1 SLO2 tp_UB tp_base dist_base w_tp w_c
N
[batch_size ppre pproc ppost dpre dproc dpost] x N
```

### 2. Interactive Step Events
At each timestamp `t`:
- `ARR <rid> <lin>`: New request arrives with prompt length `lin`.
- `TDN <server> <fam> <step> ...`: Task execution completed on Edge (`E`) or Cloud (`C_k`).
- `XDN <dir> <remote> <size> <kind> <m> <ids...>`: Transfer completed on Uplink (`UP`) or Downlink (`DOWN`).
- `FIN <rid>`: Request finished all output tokens.

### 3. Scheduler Output
Each turn outputs the number of assignments followed by the commands:
```
M
E P PRE <k> <rid>
C0 D PROC 0 2 10 11
E D POST -1 2 10 11
```

---

## 🧠 Architectural Highlights

Detailed algorithmic specifications are available in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

1. **SRPT Prefill Priority**: Minimizes TDR by ordering prefill requests by remaining execution time $\sum T_{\text{stage}} + 2 \cdot T_{\text{xfer}}$.
2. **Cost-Optimal Batch Sizing**: Interpolates empirical execution tables to compute the knee of $\frac{S + T(m) + T_{\text{xfer}}(m)}{m}$.
3. **Atomic Decode Cohort**: Coordinates multi-cloud execution so that tokens across clouds complete concurrently, maximizing downlink bandwidth utilization.
4. **Adaptive Urgency Scaling**: Dynamically adjusts batch sizing when requests approach $\text{SLO}_2$ deadlines.

---

## 📊 Evaluation Summary

| Baseline Version | Score | Rank & Outcome | Key Architectural Improvement |
|---|---|---|---|
| Early Python | 14,065.409 | — | Initial unoptimized prototype |
| V44 | 16,213.202 | Top 15% | Stable C++ full-prefill baseline |
| V99 | 16,222.050 | Top 10% | Non-shrinking DPOST batch efficiency |
| V260 | 16,268.829 | Top 6% | Coherent multi-cloud decode cycle |
| V292 / V319 | **16,323.781** | **Rank 165 / 3831 (Top 4.3%)** | Unified atomic cycles + isolated profile fingerprinting |

---

## 👤 Author
**Hafida Belayd**

## 📄 License
This project is licensed under the [MIT License](LICENSE) - see the [LICENSE](LICENSE) file for details.
