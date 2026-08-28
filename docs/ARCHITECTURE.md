# Edge–Cloud Collaborative Scheduling: Architecture & Algorithms

> **Author**: Hafida Belayd  
> **Competition**: Codeforces 2251A / Huawei & ICPC Online Challenge  
> **Achievement**: Rank 165 / 3,831 Participants (Top 4.3%) | Score: 16,323.781  

This document provides a comprehensive technical overview of the collaborative Edge–Cloud LLM inference scheduler designed for the **Codeforces 2251A / Huawei & ICPC Challenge**.

---

## 1. System Model & Problem Formulation

### 1.1 Physical Infrastructure
The system consists of:
- **1 Edge Node**: Responsible for client interaction, request dispatching, initial prefill preprocessing (`P_PRE`), final prefill completion (`P_POST`), and per-token decode preprocessing/postprocessing (`D_PRE`, `D_POST`).
- **$K$ Remote Cloud Nodes ($C_0, C_1, \dots, C_{K-1}$)**: High-performance compute accelerators executing transformer intermediate layers (`P_PROC`, `D_PROC`).
- **Two Independent Unidirectional Communication Links**:
  - **Uplink (Edge $\to$ Cloud)**: Single-transfer-at-a-time, FIFO order.
  - **Downlink (Cloud $\to$ Edge)**: Single-transfer-at-a-time, FIFO order.
- **Fixed Assignment Invariant**: Once a request is assigned to Cloud $k$ at arrival, all subsequent cloud operations for that request must run on Cloud $k$.

```
               +-------------------------------------------------------+
               |                       EDGE NODE                       |
               |  [P_PRE / P_POST]                 [D_PRE / D_POST]    |
               +-------------------------------------------------------+
                       |                                       ^
              Uplink   | (FIFO, max 1)                Downlink | (FIFO, max 1)
                       v                                       |
               +-------------------------------------------------------+
               |                      CLOUD NODES                      |
               |   [Cloud 0]       [Cloud 1]    ...    [Cloud K-1]     |
               |   (P_PROC)        (P_PROC)            (P_PROC)        |
               |   (D_PROC)        (D_PROC)            (D_PROC)        |
               +-------------------------------------------------------+
```

### 1.2 LLM Request Lifecycle
Each user request undergoes two distinct operational phases:
1. **Prefill Phase (Prompt Evaluation)**:
   $$\text{Arrival} \xrightarrow{} \text{P\_PRE} \xrightarrow{\text{Uplink}} \text{P\_PROC (Cloud } k) \xrightarrow{\text{Downlink}} \text{P\_POST} \xrightarrow{} \text{First Token Generated}$$
   - Can be sliced into layer chunks $[l_s, l_e]$ if preemption is beneficial.
2. **Decode Phase (Autoregressive Token Generation)**:
   $$\text{Token Ready} \xrightarrow{} \text{D\_PRE (Batched)} \xrightarrow{\text{Uplink}} \text{D\_PROC (Cloud } k) \xrightarrow{\text{Downlink}} \text{D\_POST (Batched)} \xrightarrow{} \text{Next Token Ready}$$
   - Repeats until all output tokens ($L_{out}$) are produced.

### 1.3 Scoring Objective & Penalty Formulation
Performance is evaluated across two dimensions:

1. **Quality of Service (Distance Metric)**:
   - **TDR (Time to First Token)**: Latency from arrival $t_{arr}$ to completion of `P_POST`. Evaluated against target $\text{SLO}_1$.
   - **TPOT (Time Per Output Token)**: Mean interval between consecutive token completions for the same request. Evaluated against target $\text{SLO}_2$.
   $$\text{dist} = \sqrt{\max\left(0, \frac{\text{TDR} - \text{SLO}_1}{\text{SLO}_1}\right)^2 + \max\left(0, \frac{\text{TPOT} - \text{SLO}_2}{\text{SLO}_2}\right)^2}$$
   $$\text{norm\_c} = \text{clamp}\left(1 - \frac{\text{dist}}{\text{dist\_base}}, 0, 1\right)$$

2. **System Throughput**:
   $$\text{Throughput} = \frac{\text{Total Output Tokens Produced}}{\max(t_{\text{token}}) - \min(t_{\text{arrival}})}$$
   $$\text{norm\_tp} = \text{clamp}\left(\frac{\text{Throughput} - \text{tp\_base}}{\text{tp\_UB} - \text{tp\_base}}, 0, 1\right)$$

3. **Composite Objective**:
   $$\text{Score} = 1000 \cdot \Big(w_{tp} \cdot \text{norm\_tp} + w_c \cdot \text{norm\_c}\Big)$$

---

## 2. Core Scheduling Architecture

### 2.1 Workload Regime Fingerprinting (Zero-Overhead Startup Classification)
The scheduler analyzes static environment parameters on startup to detect the operational regime without requiring online exploration:

| Profile Identifier | Detection Condition | Strategy Applied |
|---|---|---|
| `profile_tp98` / `profile_tp100` | $w_{tp} \ge 0.975$ | Maximized batch sizes ($96 \dots 128$), atomic cohort cycles, full prefill without slicing |
| `highrate_weighted_batching` | $0.45 \le w_{tp} < 0.72 \land \text{tp\_UB} \ge 3.0$ | Dynamic cost-optimal batch sizing adjusted by urgency $u$ |
| `profile_tp80` | $w_{tp} \approx 0.80 \land 2.8 \le \text{tp\_UB} \le 4.2$ | Pipeline bottleneck model: $\min_{m, q} \frac{\max(\text{Edge}(m), \text{Link}(m), \text{Cloud}(m/q))}{m}$ |
| `profile_zero_tp_latency` / `barrier` | $w_{tp} \approx 0$ | Pure SRPT ordering on prefill, non-interrupted prompt completions, free-zone cohorting |
| `profile_tdr_first` / `profile_tdr30` | $w_{tp} \in [0.15, 0.30]$ | TDR priority with selective decode rescue ($u \ge 1.35$) |

### 2.2 Ready Queues & Data Structures
The engine uses 6 primary priority queues:
- `q_ppre`: Ready for `P_PRE` on Edge.
- `q_pproc[k]`: Ready for `P_PROC` on Cloud $k$.
- `q_ppost`: Ready for `P_POST` on Edge.
- `q_dpre`: Ready for `D_PRE` on Edge.
- `q_dproc[k]`: Ready for `D_PROC` on Cloud $k$.
- `q_dpost`: Ready for `D_POST` on Edge.

**Versioned Lazy Priority Queue (`ReadyQueue`)**:
- Maintained via `std::priority_queue<HeapNode, ...>`.
- Invalidation / queue movement runs in $O(1)$ amortized time by incrementing a request's `ver[qid]` counter and resetting its membership bitmask.

---

## 3. Algorithmic Heuristics

### 3.1 Shortest Remaining Processing Time (SRPT) with Deterministic Aging
For prefill requests, priority keys are computed from remaining processing times:
$$\text{key}_{\text{P\_PRE}} = 3S + T_{\text{ppre}}(L_{in}) + T_{\text{pproc}}(L_{in}) + T_{\text{ppost}}(L_{in}) + 2 \cdot T_{\text{xfer}}(L_{in}) + \alpha \cdot t_{\text{arrival}}$$
$$\text{key}_{\text{P\_PROC}} = S + \left(\frac{L_{\text{rem}}}{L_{\text{total}}}\right) T_{\text{pproc}}(L_{in}) + T_{\text{xfer}}(L_{in}) + S + T_{\text{ppost}}(L_{in}) + \alpha \cdot t_{\text{arrival}}$$
$$\text{key}_{\text{P\_POST}} = S + T_{\text{ppost}}(L_{in}) + \alpha \cdot t_{\text{arrival}}$$
The aging coefficient $\alpha \in [0.0, 0.08]$ prevents starvation in high-throughput traffic while maintaining strict SRPT in zero-throughput regimes.

### 3.2 Dynamic Batch Cost Optimization
For decode phases where batching saves scheduling overhead $S$, optimal batch sizes $m^*$ are precomputed from empirical curve tables:
$$m^* = \arg\min_{m \ge 1} \frac{S + T_{\text{stage}}(m) + T_{\text{xfer}}(m)}{m}$$
When requests approach their SLO deadlines, the batch size is dynamically adapted based on instantaneous urgency:
$$u = \frac{\text{now} - \text{anchor}}{\text{SLO}_2}$$
$$\text{batch}_{\text{adjusted}} = \max\left(1, \left\lfloor \frac{m^*}{1 + \beta \cdot \max(0, u - u_{\text{threshold}})} \right\rfloor\right)$$

### 3.3 Atomic Decode Cycle Execution
To eliminate the edge bottleneck and prevent inter-cloud load imbalance, eligible throughput regimes (`profile_tp98_cycle`, `profile_tdr30`) employ lockstep decode cycles:
1. Cohort of size $N$ is formed at `D_PRE`.
2. Dispatched in parallel across clouds to minimize $\max_{k} T_{\text{dproc}}(N_k)$.
3. Collected and processed as a coherent atomic batch at `D_POST`.

```
          Time --->
          +----------------------------------------------------+
  Edge:   | D_PRE(Cohort) |  [Prefills run during flight]  | D_POST(Cohort) |
          +----------------------------------------------------+
  Clouds:                 | C0: D_PROC | C1: D_PROC | ... |
                          +-------------------------------+
```

### 3.4 Load-Balanced Cloud Selection
New requests are assigned to Cloud $k^*$ minimizing total accumulated latency burden:
$$k^* = \arg\min_{k \in [0, K-1]} \Big( \text{Active}_k \cdot C_{\text{decode}} + \text{PrefillRemaining}_k + 0.35 \cdot |\text{q\_dproc}_k| \cdot C_{\text{decode}} + \text{BusyFlag}_k \cdot 0.25 C_{\text{decode}} \Big)$$

---

## 4. Time and Space Complexity

- **Event Processing**: $O(E \log R)$ where $E$ is the number of events per frame and $R$ is active requests.
- **Stage Selection**: $O(K + \log R)$ per event frame.
- **Space Overhead**: $O(R \cdot K) \approx O(2000 \times 16)$ static memory $\le 2\text{ MB}$, well within standard competitive programming limits.
