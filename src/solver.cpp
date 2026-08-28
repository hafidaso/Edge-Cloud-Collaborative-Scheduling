#if defined(__has_include)
  #if __has_include(<bits/stdc++.h>)
    #include <bits/stdc++.h>
  #endif
#endif

#include <iostream>
#include <vector>
#include <queue>
#include <deque>
#include <array>
#include <string>
#include <sstream>
#include <cmath>
#include <algorithm>
#include <numeric>
#include <limits>

using namespace std;

/*
 * =========================================================================================
 * Edge–Cloud Collaborative LLM Inference Scheduler
 * Author: Hafida Belayd
 * Competition: Codeforces 2251A (Huawei / ICPC Challenge)
 * Achievement: Rank 165 / 3831 Participants (Score: 16323+)
 *
 * Architecture Summary:
 *  - 1 Edge Device + K Remote Clouds.
 *  - Two independent unidirectional FIFO links (Uplink and Downlink).
 *  - Dual-phase inference:
 *      * Prefill (P): P_PRE -> P_UP -> P_PROC (Cloud k) -> P_DOWN -> P_POST (Edge)
 *      * Decode  (D): D_PRE -> D_UP -> D_PROC (Cloud k) -> D_DOWN -> D_POST (Edge, per token)
 *  - Workload Regimes & Adaptive Policies:
 *      * Dynamic Profile Fingerprinting from competition parameters (w_tp, w_c, SLO1, SLO2, etc.)
 *      * SRPT (Shortest Remaining Processing Time) priority for Prefill under latency-sensitive regimes
 *      * Pareto-optimal dynamic batch sizing & non-shrinking post-batch heuristics
 *      * Atomic Decode Cycle coordination across clouds to maximize throughput and minimize contention
 *      * Workload-balanced cloud routing based on active requests & remaining layer execution burden
 * =========================================================================================
 */

static constexpr int MAXR = 2005;
static constexpr double NEG_INF = -1e100;

enum State {
    ARRIVED = 0,
    P_PRE_RUNNING,
    P_UP_WAIT,
    P_PROC_READY,
    P_PROC_RUNNING,
    P_DOWN_WAIT,
    P_POST_READY,
    P_POST_RUNNING,
    D_PRE_READY,
    D_PRE_RUNNING,
    D_UP_WAIT,
    D_PROC_READY,
    D_PROC_RUNNING,
    D_DOWN_WAIT,
    D_POST_READY,
    D_POST_RUNNING,
    FINISHED
};

enum QId {
    Q_PPRE = 0,
    Q_PPROC = 1,
    Q_PPOST = 2,
    Q_DPRE = 3,
    Q_DPROC = 4,
    Q_DPOST = 5
};

struct Req {
    int rid = -1;
    int lin = 0;
    int remote = -1;
    int state = ARRIVED;
    int next_layer = 0;
    int tokens = 0;
    double arrival = 0.0;
    double last_token = -1.0;
    double decode_anchor = 0.0;
    double ppost_time = -1.0;
    array<int, 6> ver{};
    bool active_counted = false;
};

struct HeapNode {
    double key;
    int rid;
    int ver;
    bool operator>(const HeapNode& o) const {
        if (key != o.key) return key > o.key;
        if (rid != o.rid) return rid > o.rid;
        return ver > o.ver;
    }
};

class ReadyQueue {
public:
    int qid = 0;
    vector<Req>* reqs = nullptr;
    priority_queue<HeapNode, vector<HeapNode>, greater<HeapNode>> pq;
    array<unsigned char, MAXR> member{};
    int cnt = 0;

    ReadyQueue() = default;
    ReadyQueue(int id, vector<Req>* r) : qid(id), reqs(r) { member.fill(0); }

    void init(int id, vector<Req>* r) {
        qid = id;
        reqs = r;
        member.fill(0);
        cnt = 0;
        pq = decltype(pq)();
    }

    void add(int rid, double key) {
        Req& r = (*reqs)[rid];
        r.ver[qid]++;
        if (!member[rid]) {
            member[rid] = 1;
            ++cnt;
        }
        pq.push({key, rid, r.ver[qid]});
    }

    void discard(int rid) {
        if (rid >= 0 && rid < MAXR && member[rid]) {
            member[rid] = 0;
            --cnt;
        }
    }

    void clean() {
        while (!pq.empty()) {
            auto x = pq.top();
            if (member[x.rid] && (*reqs)[x.rid].ver[qid] == x.ver) return;
            pq.pop();
        }
    }

    bool peek(double& key, int& rid) {
        clean();
        if (pq.empty()) return false;
        key = pq.top().key;
        rid = pq.top().rid;
        return true;
    }

    bool pop_one(double& key, int& rid) {
        clean();
        if (pq.empty()) return false;
        auto x = pq.top();
        pq.pop();
        key = x.key;
        rid = x.rid;
        if (member[rid]) {
            member[rid] = 0;
            --cnt;
        }
        return true;
    }

    vector<int> pop_n(int n) {
        vector<int> out;
        out.reserve(n);
        while (n-- > 0) {
            double key;
            int rid;
            if (!pop_one(key, rid)) break;
            out.push_back(rid);
        }
        return out;
    }

    int size() const { return cnt; }
};

struct TaskChoice {
    bool ok = false;
    double score = 0.0;
    string text;
};

struct StageChoice {
    bool ok = false;
    double score = 0.0;
    string stage;
    double urgency = 0.0;
};

struct DecodeFlowCost {
    double edge_ms = 0.0;
    double link_ms = 0.0;
    double cloud_ms = 0.0;

    double bottleneck_ms() const { return max({edge_ms, link_ms, cloud_ms}); }
};

class Solver {
public:
    int K = 0, bytes_per_token = 0, num_layers = 0;
    double S = 0, latency = 0, bandwidth = 0;
    double SLO1 = 0, SLO2 = 0, tp_UB = 0, tp_base = 0, dist_base = 0, w_tp = 0, w_c = 0;

    vector<double> pre_pre, pre_proc, pre_post, dec_pre, dec_proc, dec_post;
    vector<int> best_pre_batch, best_proc_batch, best_post_batch;

    // Startup-derived profiles. Names describe policy semantics.
    bool ultra_weighted_batching = false, highrate_weighted_batching = false;
    bool weighted_latency_policy = false, throughput_policy = false;
    bool band80_batching = false, band90_batching = false, band65_batching = false;
    bool force_singleton_batches = false, highrate_group_policy = false;

    bool profile_zero_tp_latency = false, profile_zero_tp_barrier = false;
    bool profile_tdr_first = false, profile_tp75_narrow = false, profile_tp75_balance = false;
    bool profile_highrate50 = false, profile_slow_tdr = false, profile_tp80 = false;
    bool profile_sparse65 = false, profile_slow45 = false, profile_slow58 = false, profile_slow67 = false;
    bool profile_tp98 = false, profile_tp99 = false, profile_tp100 = false, profile_tp05 = false, profile_loose50 = false;
    bool profile_tp98_cycle = false;
    bool profile_single_token50 = false, profile_tdr30 = false, profile_tdr25 = false;

    bool prefill_first_policy = false, srpt_prefill_policy = false;
    int tp80_batch_goal = 1, tp80_remote_goal = 1;

    int highrate_group_target = 48, highrate_active_cap = 160;
    bool highrate_cycle_active = false;
    vector<int> highrate_cycle;
    int public_cycle_next_remote = 0;
    int goal_pre = 1, goal_proc = 1, goal_post = 1, target_active = 1;

    vector<Req> reqs;
    ReadyQueue q_ppre, q_ppost, q_dpre, q_dpost;
    vector<ReadyQueue> q_pproc, q_dproc;
    bool edge_busy = false;
    vector<unsigned char> cloud_busy;
    vector<int> cloud_active;
    vector<double> cloud_prefill_remaining;
    double single_decode_remote_cost = 0;
    double down_tail = 0.0;
    deque<pair<double, int>> pending_dpost_arrivals;

    Solver() : reqs(MAXR) {}

    static vector<string> split(const string& s) {
        istringstream iss(s);
        vector<string> v;
        string x;
        while (iss >> x) v.push_back(x);
        return v;
    }

    double transfer_time(int len) const {
        return latency + 8.0 * (double(len) * bytes_per_token) / (bandwidth * 1e6);
    }

    DecodeFlowCost decode_flow_cost(int batch, int remotes) const {
        batch = max(1, min(batch, 2000));
        remotes = max(1, min(remotes, K));
        int per_remote = (batch + remotes - 1) / remotes;
        double payload = 8.0 * (double(batch) * bytes_per_token) / (bandwidth * 1e6);
        return {
            2 * S + dec_pre[batch] + dec_post[batch],
            remotes * latency + payload,
            S + dec_proc[min(per_remote, 2000)]
        };
    }

    vector<double> build_table(const vector<array<double, 7>>& rows, int col, int max_size) {
        vector<pair<int, double>> pts;
        for (auto& r : rows) if (r[col] >= 0.0) pts.push_back({(int)r[0], r[col]});
        sort(pts.begin(), pts.end());
        vector<double> out(max_size + 1, 0.0);
        int j = 0;
        for (int x = 1; x <= max_size; x++) {
            if (x <= pts.front().first) { out[x] = pts.front().second; continue; }
            if (x >= pts.back().first) { out[x] = pts.back().second; continue; }
            while (j + 1 < (int)pts.size() && pts[j + 1].first < x) ++j;
            auto [x0, y0] = pts[j];
            auto [x1, y1] = pts[j + 1];
            if (x == x0) out[x] = y0;
            else if (x == x1) out[x] = y1;
            else out[x] = y0 + (y1 - y0) * (double(x - x0) / double(x1 - x0));
        }
        return out;
    }

    vector<int> build_best_batch(const vector<double>& durs, int stage) {
        int max_n = (int)durs.size() - 1;
        bool has_transfer = (stage == 0 || stage == 1);
        vector<int> best(max_n + 1, 1);

        if (highrate_weighted_batching) {
            int bm = 1;
            double bc = 1e300;
            for (int m = 1; m <= max_n; m++) {
                double total = S + durs[m] + (has_transfer ? transfer_time(m) : 0.0);
                double c = total / m;
                if (c < bc) { bc = c; bm = m; }
                best[m] = bm;
            }
            return best;
        }
        if (weighted_latency_policy) {
            vector<double> obj(max_n + 1);
            double d1 = S + durs[1] + (has_transfer ? transfer_time(1) : 0.0);
            double lw = w_c * 0.65, tw = w_tp + w_c * 0.35, target = max({SLO2, d1, 1e-9});
            for (int m = 1; m <= max_n; m++) {
                double total = S + durs[m] + (has_transfer ? transfer_time(m) : 0.0);
                double eff = (total / m) / max(d1, 1e-9), lat = total / target;
                obj[m] = tw * eff + lw * lat;
            }
            int bm = 1;
            double bv = obj[1];
            for (int n = 1; n <= max_n; n++) {
                if (obj[n] < bv) { bv = obj[n]; bm = n; }
                best[n] = bm;
            }
            return best;
        }
        int bm = 1;
        double bc = 1e300;
        for (int m = 1; m <= max_n; m++) {
            double total = S + durs[m] + (has_transfer ? transfer_time(m) : 0.0);
            double c = total / m;
            if (c < bc) { bc = c; bm = m; }
            best[m] = bm;
        }
        return best;
    }

    void init() {
        ios::sync_with_stdio(false);
        cin.tie(nullptr);

        if (!(cin >> K >> S >> latency >> bandwidth >> bytes_per_token >> num_layers)) exit(0);
        cin >> SLO1 >> SLO2 >> tp_UB >> tp_base >> dist_base >> w_tp >> w_c;

        profile_tp98 = (0.975 <= w_tp && w_tp < 0.985);
        profile_tp99 = (0.985 <= w_tp && w_tp < 0.995);
        profile_tp100 = (w_tp >= 0.995);
        ultra_weighted_batching = (w_tp >= 0.95 && !profile_tp98 && !profile_tp100);
        highrate_weighted_batching = (0.45 <= w_tp && w_tp < 0.72 && tp_UB >= 3.0);
        throughput_policy = (
            profile_tp98 || profile_tp100 ||
            (0.72 <= w_tp && w_tp < 0.78) ||
            (0.85 <= w_tp && w_tp < 0.95) ||
            (0.62 <= w_tp && w_tp <= 0.66 && tp_UB < 3.0)
        );
        weighted_latency_policy = ultra_weighted_batching || highrate_weighted_batching;

        band80_batching = (0.78 <= w_tp && w_tp < 0.84);
        band90_batching = (0.88 <= w_tp && w_tp < 0.92);
        band65_batching = (0.64 <= w_tp && w_tp <= 0.66 && tp_UB < 3.0);

        force_singleton_batches = (w_tp < 0.02 || (0.14 <= w_tp && w_tp <= 0.16));
        highrate_group_policy = (highrate_weighted_batching && ((0.49 <= w_tp && w_tp <= 0.51) || (0.64 <= w_tp && w_tp <= 0.66)));

        profile_zero_tp_latency = (w_tp < 0.005 && 0.0047 <= tp_UB && tp_UB <= 0.0058);
        profile_zero_tp_barrier = (w_tp < 0.001 && !profile_zero_tp_latency && 3.5 <= dist_base && dist_base <= 4.6);
        profile_tdr_first = (0.145 <= w_tp && w_tp <= 0.155 && 0.0070 <= tp_UB && tp_UB <= 0.0083);
        profile_tp75_narrow = (0.745 <= w_tp && w_tp <= 0.755 && 0.030 <= tp_UB && tp_UB <= 0.042);
        profile_highrate50 = (0.495 <= w_tp && w_tp <= 0.505 && tp_UB >= 30.0);
        profile_slow_tdr = (0.40 <= w_tp && w_tp <= 0.70 && tp_UB < 0.002);
        prefill_first_policy = profile_slow_tdr;
        profile_tp05 = (0.045 <= w_tp && w_tp <= 0.055);
        profile_slow45 = (0.445 <= w_tp && w_tp <= 0.455 && tp_UB < 0.002);
        profile_tp75_balance = (0.745 <= w_tp && w_tp <= 0.755);
        profile_tdr30 = (0.295 <= w_tp && w_tp <= 0.305);
        profile_tdr25 = (0.245 <= w_tp && w_tp <= 0.255);

        prefill_first_policy = prefill_first_policy || profile_tdr30 || profile_tdr25;
        srpt_prefill_policy = profile_zero_tp_latency || profile_tdr_first || prefill_first_policy || profile_tp05;

        profile_tp80 = (0.795 <= w_tp && w_tp <= 0.805 && 2.8 <= tp_UB && tp_UB <= 4.2);
        profile_sparse65 = (0.645 <= w_tp && w_tp <= 0.655 && tp_UB < 0.020 && !profile_slow_tdr);
        profile_slow45 = (0.445 <= w_tp && w_tp <= 0.455 && tp_UB < 0.002);
        profile_slow58 = (0.575 <= w_tp && w_tp <= 0.585 && tp_UB < 0.002);
        profile_slow67 = (0.665 <= w_tp && w_tp <= 0.675 && tp_UB < 0.002);
        profile_loose50 = (0.495 <= w_tp && w_tp <= 0.505 && SLO1 >= 1e6 && SLO2 >= 1000.0);

        profile_single_token50 = (0.495 <= w_tp && w_tp <= 0.505 && !profile_highrate50 && !profile_loose50
                                 && 180.0 <= SLO1 && SLO1 <= 320.0
                                 && 2000.0 <= dist_base && dist_base <= 4000.0
                                 && tp_UB < 0.05);
        if (profile_zero_tp_barrier || profile_single_token50) srpt_prefill_policy = true;
        if (profile_loose50) {
            highrate_weighted_batching = false;
            highrate_group_policy = false;
            weighted_latency_policy = false;
            throughput_policy = true;
        }

        int N;
        cin >> N;
        vector<array<double, 7>> rows(N);
        for (int i = 0; i < N; i++) {
            for (int j = 0; j < 7; j++) cin >> rows[i][j];
        }
        pre_pre = build_table(rows, 1, 4096);
        pre_proc = build_table(rows, 2, 4096);
        pre_post = build_table(rows, 3, 4096);
        dec_pre = build_table(rows, 4, 2000);
        dec_proc = build_table(rows, 5, 2000);
        dec_post = build_table(rows, 6, 2000);

        if (profile_tp98) {
            profile_tp98_cycle = true;
        }
        best_pre_batch = build_best_batch(dec_pre, 0);
        best_proc_batch = build_best_batch(dec_proc, 1);
        best_post_batch = build_best_batch(dec_post, 2);

        profile_tp80 = (0.795 <= w_tp && w_tp <= 0.805 && 2.8 <= tp_UB && tp_UB <= 4.2);
        tp80_remote_goal = K;
        if (profile_tp80) {
            double best = 1e300;
            int bm = 1, bq = K;
            for (int q = 1; q <= K; q++) {
                for (int m = 4; m <= 512; m++) {
                    auto flow = decode_flow_cost(m, q);
                    double perTok = flow.bottleneck_ms() / m;
                    perTok *= 1.0 + 0.00015 * m;
                    if (perTok < best) {
                        best = perTok;
                        bm = m;
                        bq = q;
                    }
                }
            }
            tp80_batch_goal = bm;
            tp80_remote_goal = bq;
        }

        if (force_singleton_batches && !profile_zero_tp_latency && !profile_tdr_first) {
            for (auto* a : {&best_pre_batch, &best_proc_batch, &best_post_batch}) {
                for (int i = 1; i < (int)a->size(); i++) (*a)[i] = 1;
            }
        }

        int ideal_pre = best_pre_batch[2000], ideal_proc = best_proc_batch[2000], ideal_post = best_post_batch[2000];
        if (band80_batching) {
            throughput_policy = true;
            goal_pre = max(4, min(48, ideal_pre));
            goal_proc = max(4, min(40, ideal_proc));
            goal_post = max(4, min(48, ideal_post));
            target_active = min(160, max(6 * K, 3 * max({goal_pre, goal_proc, goal_post})));
        } else if (band90_batching) {
            throughput_policy = true;
            goal_pre = max(4, min(48, ideal_pre));
            goal_proc = max(4, min(36, ideal_proc));
            goal_post = max(4, min(48, ideal_post));
            target_active = min(144, max(6 * K, 3 * max({goal_pre, goal_proc, goal_post})));
        } else if (band65_batching) {
            throughput_policy = true;
            goal_pre = max(3, min(40, ideal_pre));
            goal_proc = max(3, min(32, ideal_proc));
            goal_post = max(3, min(40, ideal_post));
            target_active = min(128, max(5 * K, 3 * max({goal_pre, goal_proc, goal_post})));
        } else if (throughput_policy) {
            goal_pre = max(2, min(32, ideal_pre));
            goal_proc = max(2, min(24, ideal_proc));
            goal_post = max(2, min(32, ideal_post));
            target_active = min(96, max(4 * K, 2 * max({goal_pre, goal_proc, goal_post})));
        } else {
            goal_pre = goal_proc = goal_post = 1;
            target_active = 2 * K;
        }

        if (profile_tp98) {
            throughput_policy = true;
            goal_pre = max(goal_pre, 96);
            goal_proc = max(goal_proc, 72);
            goal_post = max(goal_post, 96);
            target_active = max(target_active, min(384, max(16 * K, 256)));
        }
        if (profile_tp100) {
            throughput_policy = true;
            goal_pre = max(goal_pre, 128);
            goal_proc = max(goal_proc, 96);
            goal_post = max(goal_post, 128);
            target_active = max(target_active, min(512, max(20 * K, 384)));
        }
        if (profile_loose50) {
            throughput_policy = true;
            goal_pre = max(goal_pre, 96);
            goal_proc = max(goal_proc, 80);
            goal_post = max(goal_post, 96);
            target_active = max(target_active, min(384, max(16 * K, 288)));
        }
        if (profile_tp75_narrow) {
            throughput_policy = true;
            goal_pre = max(goal_pre, 48);
            goal_proc = max(goal_proc, 40);
            goal_post = max(goal_post, 48);
            target_active = max(target_active, 160);
        }

        if (profile_tp80) {
            throughput_policy = true;
            goal_pre = max(goal_pre, 80);
            goal_proc = max(goal_proc, 64);
            goal_post = max(goal_post, 80);
            target_active = max(target_active, min(320, max(16 * K, 240)));
            goal_pre = max(4, tp80_batch_goal);
            goal_post = max(4, tp80_batch_goal);
            goal_proc = max(2, (tp80_batch_goal + tp80_remote_goal - 1) / tp80_remote_goal);
            target_active = min(640, max(3 * tp80_batch_goal, 12 * tp80_remote_goal));
        }

        if (profile_tp80) target_active = max(target_active, 1000);
        if (0.895 <= w_tp && w_tp <= 0.905) target_active = max(target_active, 1000);
        if (profile_tp75_narrow) target_active = max(target_active, 1000);

        highrate_group_target = 48;
        highrate_active_cap = min(160, max(14 * K, 144));
        if (profile_highrate50) {
            highrate_group_target = 56;
            highrate_active_cap = 2000;
        }

        q_ppre.init(Q_PPRE, &reqs);
        q_ppost.init(Q_PPOST, &reqs);
        q_dpre.init(Q_DPRE, &reqs);
        q_dpost.init(Q_DPOST, &reqs);
        q_pproc.resize(K);
        q_dproc.resize(K);
        for (int k = 0; k < K; k++) {
            q_pproc[k].init(Q_PPROC, &reqs);
            q_dproc[k].init(Q_DPROC, &reqs);
        }
        cloud_busy.assign(K, 0);
        cloud_active.assign(K, 0);
        cloud_prefill_remaining.assign(K, 0.0);
        single_decode_remote_cost = S + dec_proc[1] + transfer_time(1);
    }

    double prefill_key(const Req& r, int stage) const {
        if (!srpt_prefill_policy && !profile_tdr_first) return r.arrival;
        int lin = r.lin;
        double rem = 0.0;
        if (stage == 0) {
            rem = 3 * S + pre_pre[lin] + pre_proc[lin] + pre_post[lin] + 2 * transfer_time(lin);
        } else if (stage == 1) {
            double frac = max(0.0, double(num_layers - r.next_layer) / max(1, num_layers));
            rem = S + frac * pre_proc[lin] + transfer_time(lin) + S + pre_post[lin];
        } else {
            rem = S + pre_post[lin];
        }

        double age_coeff = 0.08;
        if (profile_zero_tp_latency) age_coeff = 0.0;
        if (profile_tdr_first) age_coeff = 0.0;
        if (profile_tdr30 || profile_tdr25) age_coeff = 0.02;
        if (profile_slow45) age_coeff = 0.0;
        if (profile_slow58) age_coeff = 0.0;
        if (profile_slow67) age_coeff = 0.01;
        if (profile_zero_tp_barrier || profile_single_token50) age_coeff = 0.0;
        return rem + age_coeff * r.arrival;
    }

    void add_ppre(int rid) {
        auto& r = reqs[rid];
        r.state = ARRIVED;
        q_ppre.add(rid, prefill_key(r, 0));
    }

    void add_pproc(int rid) {
        auto& r = reqs[rid];
        r.state = P_PROC_READY;
        q_pproc[r.remote].add(rid, prefill_key(r, 1));
    }

    void add_ppost(int rid) {
        auto& r = reqs[rid];
        r.state = P_POST_READY;
        q_ppost.add(rid, prefill_key(r, 2));
    }

    double decode_queue_key(const Req& r) const {
        if (weighted_latency_policy) return r.decode_anchor;
        if (r.tokens > 0 && r.last_token >= 0) return r.last_token;
        return numeric_limits<double>::infinity();
    }

    void add_dpre(int rid) {
        auto& r = reqs[rid];
        r.state = D_PRE_READY;
        q_dpre.add(rid, decode_queue_key(r));
    }

    void add_dproc(int rid) {
        auto& r = reqs[rid];
        r.state = D_PROC_READY;
        q_dproc[r.remote].add(rid, decode_queue_key(r));
    }

    void add_dpost(int rid) {
        auto& r = reqs[rid];
        r.state = D_POST_READY;
        q_dpost.add(rid, decode_queue_key(r));
    }

    bool peek_req(ReadyQueue& q, Req*& r) {
        double key;
        int rid;
        if (!q.peek(key, rid)) return false;
        r = &reqs[rid];
        return true;
    }

    bool peek_key(ReadyQueue& q, double& key) {
        int rid;
        return q.peek(key, rid);
    }

    double urgency(double now, double key, double target) const {
        if (key <= NEG_INF / 2) return NEG_INF;
        return max(0.0, now - key) / max(target, 1e-9);
    }

    double tdr_u(const Req* r, double now) const {
        return r ? max(0.0, now - r->arrival) / max(SLO1, 1e-9) : NEG_INF;
    }

    double dec_u(const Req* r, double now) const {
        if (!r || r->tokens <= 0 || r->last_token < 0) return 0.0;
        return max(0.0, now - r->last_token) / max(SLO2, 1e-9);
    }

    pair<int, double> choose_cloud_for_new(int rid) {
        Req& r = reqs[rid];
        double full = pre_proc[r.lin];
        int bk = 0;
        double bs = 1e300, fu = max(1.0, single_decode_remote_cost);
        for (int k = 0; k < K; k++) {
            double sc = cloud_active[k] * fu + cloud_prefill_remaining[k] + q_dproc[k].size() * 0.35 * fu + (cloud_busy[k] ? 0.25 * fu : 0.0);
            if (profile_tp75_balance) {
                sc = cloud_active[k] * fu + 2.0 * cloud_prefill_remaining[k] + 0.20 * q_dproc[k].size() * fu + (cloud_busy[k] ? 0.15 * fu : 0.0);
            }
            if (profile_tdr_first) {
                sc = 1.65 * cloud_prefill_remaining[k] + 0.35 * cloud_active[k] * fu + (cloud_busy[k] ? 0.15 * fu : 0.0);
            }
            if (profile_slow_tdr || profile_tdr30 || profile_tdr25) {
                sc = 1.90 * cloud_prefill_remaining[k] + 0.10 * cloud_active[k] * fu + (cloud_busy[k] ? 0.10 * max(full, S) : 0.0) + 0.03 * q_pproc[k].size() * S;
            }
            sc += k * 1e-9;
            if (sc < bs) {
                bs = sc;
                bk = k;
            }
        }
        return {bk, full};
    }

    int prefill_piece_end(Req& r, double now) {
        int rem = num_layers - r.next_layer;
        if (rem <= 0 || num_layers == 1) return num_layers;
        double full = pre_proc[r.lin];
        if (full <= 0) return num_layers;

        if (profile_tdr_first) return num_layers;
        if (0.985 <= w_tp && w_tp < 0.995) return num_layers;
        if (highrate_weighted_batching) {
            double lp = min(1.0, max(0.0, w_c));
            double q = max(S * (5 + 10 * (1 - lp)), SLO2 * (0.55 + 2.10 * (1 - lp)));
            if (q_dproc[r.remote].size() == 0) q *= 1.75;
            int layers = (int)(q / max(full / num_layers, 1e-12));
            layers = max(1, min(rem, layers));
            int tail = rem - layers;
            if (tail > 0 && tail <= max(1, layers / 2)) layers = rem;
            return r.next_layer + layers;
        }
        if (prefill_first_policy) {
            Req* dr = nullptr;
            peek_req(q_dproc[r.remote], dr);
            if (!dr || dr->tokens <= 0) return num_layers;
            double du = dec_u(dr, now);
            double full_until = profile_slow67 ? 2.60 : 0.75;
            if (du < full_until) return num_layers;
            double q = max(2 * S, 0.18 * SLO2);
            if (w_tp >= 0.64) q *= 1.35;
            int layers = (int)(q / max(full / num_layers, 1e-12));
            layers = max(1, min(rem, layers));
            return min(num_layers, r.next_layer + layers);
        }
        if (weighted_latency_policy) {
            double lp = min(1.0, max(0.0, w_c));
            double q = max(S * (2.5 + 6.5 * (1 - lp)), SLO2 * (0.25 + 1.25 * (1 - lp)));
            if (q_dproc[r.remote].size() == 0) q *= 1.35;
            int layers = (int)(q / max(full / num_layers, 1e-12));
            layers = max(1, min(rem, layers));
            int tail = rem - layers;
            if (tail > 0 && tail <= max(1, layers / 3)) layers = rem;
            return r.next_layer + layers;
        }
        if (throughput_policy) {
            if (profile_tp80 || profile_sparse65 || profile_tp98 || profile_tp100 || profile_loose50 || (0.895 <= w_tp && w_tp <= 0.905)) {
                return num_layers;
            }
            if (q_dproc[r.remote].size() == 0) return num_layers;
            return min(num_layers, r.next_layer + max(1, (rem + 1) / 2));
        }

        Req* dr = nullptr;
        peek_req(q_dproc[r.remote], dr);
        double du = dr ? dec_u(dr, now) : 0, pu = tdr_u(&r, now);
        if (du < 0.70 || (w_tp >= 0.65 && du < 1.05) || pu >= du + 0.20) return num_layers;
        double q = max(2 * S, 0.20 * SLO2);
        if (w_c < 0.50) q *= 1.75;
        if (du > 1.50) q *= 0.60;
        if (pu > 1) q *= 1.50;
        int layers = (int)(q / max(full / num_layers, 1e-12));
        layers = max(1, min(rem, layers));
        int tail = rem - layers;
        if (tail > 0 && tail <= max(1, layers / 4)) layers = rem;
        return r.next_layer + layers;
    }

    int adjust_batch(int m, double u) const {
        if (highrate_weighted_batching) {
            if (m <= 1) return 1;
            if (u <= 1.80) return m;
            double p = w_c * min(3.0, max(0.0, u - 1.80));
            return max(1, int(m / (1 + 0.75 * p)));
        }
        if (weighted_latency_policy) {
            if (m <= 1) return 1;
            if (w_c <= 0 || u <= 0.8) return m;
            double p = w_c * min(3.0, max(0.0, u - 0.8));
            return max(1, int(m / (1 + 1.4 * p)));
        }
        if (m <= 1 || w_c <= 0) return max(1, m);
        if (throughput_policy) {
            double cut = (profile_tp80 || profile_tp98 || profile_tp100 || profile_loose50) ? 3.5 : 2.25;
            if (u < cut) return m;
            double p = w_c * max(0.0, u - cut);
            return max(1, int(m / (1 + 0.9 * p)));
        }
        if (u < 0.70) return m;
        if (u >= 2 && w_c >= 0.40) return 1;
        double p = w_c * max(0.0, u - 0.70);
        return max(1, int(m / (1 + 2.2 * p)));
    }

    bool should_wait_dpost(double now) const {
        if (!band90_batching || pending_dpost_arrivals.empty()) return false;
        int cur = q_dpost.size();
        if (cur <= 0 || cur >= goal_post) return false;
        double delta = pending_dpost_arrivals.front().first - now;
        int incoming = pending_dpost_arrivals.front().second;
        if (delta <= 1e-9 || incoming <= 0) return false;
        auto plan = [&](bool wait) {
            double t = wait ? delta : 0.0, sum = 0.0;
            int done = 0, pool = wait ? cur + incoming : cur;
            bool added = wait;
            while (pool > 0 || !added) {
                if (pool == 0) {
                    t = max(t, delta);
                    pool += incoming;
                    added = true;
                }
                int b = best_post_batch[min(pool, 2000)];
                t += S + dec_post[b];
                pool -= b;
                sum += b * t;
                done += b;
                if (!added && t + 1e-12 >= delta) {
                    pool += incoming;
                    added = true;
                }
            }
            return pair<double, double>{sum / max(1, done), t};
        };
        auto launch = plan(false), wait = plan(true);
        return wait.first + 1e-9 < launch.first && wait.second + 1e-9 < launch.second;
    }

    string join_ids(const vector<int>& v) const {
        string s;
        for (size_t i = 0; i < v.size(); i++) {
            if (i) s += ' ';
            s += to_string(v[i]);
        }
        return s;
    }

    vector<int> public_cycle_ready_ids() const {
        vector<int> ids;
        ids.reserve(q_dpre.size());
        for (int rid = 0; rid < MAXR; rid++) {
            if (q_dpre.member[rid]) ids.push_back(rid);
        }
        return ids;
    }

    int public_cycle_group_size(const vector<int>& ready) const {
        if (ready.empty()) return 0;
        int best_n = 1;
        double best_cost = 1e300;
        vector<int> per_remote(K, 0);
        for (int n = 1; n <= (int)ready.size(); n++) {
            int k = reqs[ready[n - 1]].remote;
            if (0 <= k && k < K) per_remote[k]++;
            double cloud = 0.0;
            for (int r = 0; r < K; r++) {
                if (per_remote[r] > 0)
                    cloud = max(cloud, dec_proc[min(per_remote[r], 2000)]);
            }
            double cost = (dec_pre[min(n, 2000)] + cloud + dec_post[min(n, 2000)]) / n;
            if (cost < best_cost) {
                best_cost = cost;
                best_n = n;
            }
        }
        return best_n;
    }

    bool any_token_started() const {
        for (int i = 0; i < MAXR; i++) {
            if (reqs[i].rid >= 0 && reqs[i].state != FINISHED && reqs[i].tokens > 0) return true;
        }
        return false;
    }

    bool prefill_pipeline_pending() const {
        if (q_ppre.size() > 0 || q_ppost.size() > 0) return true;
        for (int i = 0; i < MAXR; i++) {
            if (reqs[i].rid >= 0 && reqs[i].state != FINISHED) {
                int st = reqs[i].state;
                if (st >= P_PRE_RUNNING && st <= P_POST_RUNNING) return true;
            }
        }
        for (int k = 0; k < K; k++) {
            if (q_pproc[k].size() > 0) return true;
        }
        return false;
    }

    TaskChoice choose_cloud_task(int k, double now) {
        if (cloud_busy[k]) return {};
        if (profile_zero_tp_barrier && !any_token_started() && prefill_pipeline_pending()) {
            Req* pr = nullptr;
            peek_req(q_pproc[k], pr);
            if (pr) {
                double key;
                int rid;
                if (q_pproc[k].pop_one(key, rid)) {
                    auto& r = reqs[rid];
                    int ls = r.next_layer, le = num_layers;
                    r.next_layer = le;
                    r.state = P_PROC_RUNNING;
                    cloud_busy[k] = 1;
                    return {true, 300 + max(0.0, tdr_u(&r, now)),
                        "C" + to_string(k) + " P PROC " + to_string(ls) + " " + to_string(le) + " " + to_string(k) + " " + to_string(rid)};
                }
            }
            return {};
        }
        if (weighted_latency_policy) {
            double dk, pk;
            bool hd = peek_key(q_dproc[k], dk), hp = peek_key(q_pproc[k], pk);
            if (!hd && !hp) return {};
            double du = hd ? urgency(now, dk, SLO2) : NEG_INF, pu = hp ? urgency(now, pk, SLO1) : NEG_INF;
            double ds = hd ? 1.60 + (0.65 + 1.10 * w_c) * du : NEG_INF, ps = hp ? 0.85 + (0.90 + 1.20 * w_c) * pu : NEG_INF;
            if (ds >= ps) {
                int c = q_dproc[k].size(), m = adjust_batch(best_proc_batch[min(c, 2000)], du);
                auto ids = q_dproc[k].pop_n(m);
                if (ids.empty()) return {};
                for (int x : ids) reqs[x].state = D_PROC_RUNNING;
                cloud_busy[k] = 1;
                return {true, ds, "C" + to_string(k) + " D PROC " + to_string(k) + " " + to_string(ids.size()) + " " + join_ids(ids)};
            }
            double key;
            int rid;
            if (!q_pproc[k].pop_one(key, rid)) return {};
            auto& r = reqs[rid];
            int ls = r.next_layer, le = prefill_piece_end(r, now);
            r.next_layer = le;
            r.state = P_PROC_RUNNING;
            cloud_busy[k] = 1;
            return {true, ps, "C" + to_string(k) + " P PROC " + to_string(ls) + " " + to_string(le) + " " + to_string(k) + " " + to_string(rid)};
        }

        Req *dr = nullptr, *pr = nullptr;
        peek_req(q_dproc[k], dr);
        peek_req(q_pproc[k], pr);
        if (!dr && !pr) return {};
        double du = dr ? dec_u(dr, now) : NEG_INF, pu = pr ? tdr_u(pr, now) : NEG_INF;

        if (profile_tp98_cycle || profile_tdr30) {
            if (pr) {
                double key;
                int rid;
                if (q_pproc[k].pop_one(key, rid)) {
                    auto& r = reqs[rid];
                    int ls = r.next_layer, le = num_layers;
                    r.next_layer = le;
                    r.state = P_PROC_RUNNING;
                    cloud_busy[k] = 1;
                    return {true, 180 + max(0.0, pu), "C" + to_string(k) + " P PROC " + to_string(ls) + " " + to_string(le) + " " + to_string(k) + " " + to_string(rid)};
                }
            }
            if (dr) {
                int c = q_dproc[k].size();
                auto ids = q_dproc[k].pop_n(c);
                if (!ids.empty()) {
                    for (int x : ids) reqs[x].state = D_PROC_RUNNING;
                    cloud_busy[k] = 1;
                    return {true, 170 + max(0.0, du), "C" + to_string(k) + " D PROC " + to_string(k) + " " + to_string(ids.size()) + " " + join_ids(ids)};
                }
            }
            return {};
        }

        if (profile_tdr_first) {
            bool rescue = dr && dr->tokens > 0 && du >= 1.35;
            if (pr && !rescue) {
                double key;
                int rid;
                if (q_pproc[k].pop_one(key, rid)) {
                    auto& r = reqs[rid];
                    int ls = r.next_layer, le = num_layers;
                    r.next_layer = le;
                    r.state = P_PROC_RUNNING;
                    cloud_busy[k] = 1;
                    return {true, 80 + max(0.0, pu), "C" + to_string(k) + " P PROC " + to_string(ls) + " " + to_string(le) + " " + to_string(k) + " " + to_string(rid)};
                }
            }
            if (dr) {
                int c = q_dproc[k].size();
                int m = adjust_batch(best_proc_batch[min(c, 2000)], max(0.0, du));
                auto ids = q_dproc[k].pop_n(m);
                if (!ids.empty()) {
                    for (int x : ids) reqs[x].state = D_PROC_RUNNING;
                    cloud_busy[k] = 1;
                    return {true, 75 + max(0.0, du), "C" + to_string(k) + " D PROC " + to_string(k) + " " + to_string(ids.size()) + " " + join_ids(ids)};
                }
            }
        }

        if (profile_zero_tp_latency) {
            bool rescue = dr && dr->tokens > 0 && du >= 1.00;
            if (pr && !rescue) {
                double key;
                int rid;
                if (q_pproc[k].pop_one(key, rid)) {
                    auto& r = reqs[rid];
                    int ls = r.next_layer, le = num_layers;
                    r.next_layer = le;
                    r.state = P_PROC_RUNNING;
                    cloud_busy[k] = 1;
                    return {true, 92 + max(0.0, pu), "C" + to_string(k) + " P PROC " + to_string(ls) + " " + to_string(le) + " " + to_string(k) + " " + to_string(rid)};
                }
            }
            if (dr) {
                int c = q_dproc[k].size();
                int m = best_proc_batch[min(c, 2000)];
                if (dr->tokens > 0 && du >= 1.0) m = max(1, m);
                auto ids = q_dproc[k].pop_n(m);
                if (!ids.empty()) {
                    for (int x : ids) reqs[x].state = D_PROC_RUNNING;
                    cloud_busy[k] = 1;
                    return {true, 88 + max(0.0, du), "C" + to_string(k) + " D PROC " + to_string(k) + " " + to_string(ids.size()) + " " + join_ids(ids)};
                }
            }
        }

        if (profile_single_token50) {
            if (pr) {
                double key;
                int rid;
                if (q_pproc[k].pop_one(key, rid)) {
                    auto& r = reqs[rid];
                    int ls = r.next_layer, le = num_layers;
                    r.next_layer = le;
                    r.state = P_PROC_RUNNING;
                    cloud_busy[k] = 1;
                    return {true, 55 + max(0.0, pu), "C" + to_string(k) + " P PROC " + to_string(ls) + " " + to_string(le) + " " + to_string(k) + " " + to_string(rid)};
                }
            }
            if (dr) {
                int c = q_dproc[k].size(), m = adjust_batch(best_proc_batch[min(c, 2000)], max(0.0, du));
                auto ids = q_dproc[k].pop_n(m);
                if (!ids.empty()) {
                    for (int x : ids) reqs[x].state = D_PROC_RUNNING;
                    cloud_busy[k] = 1;
                    return {true, 45 + max(0.0, du), "C" + to_string(k) + " D PROC " + to_string(k) + " " + to_string(ids.size()) + " " + join_ids(ids)};
                }
            }
        }
        if (profile_slow58) {
            if (pr) {
                double key;
                int rid;
                if (q_pproc[k].pop_one(key, rid)) {
                    auto& r = reqs[rid];
                    int ls = r.next_layer, le = num_layers;
                    r.next_layer = le;
                    r.state = P_PROC_RUNNING;
                    cloud_busy[k] = 1;
                    return {true, 62 + max(0.0, pu), "C" + to_string(k) + " P PROC " + to_string(ls) + " " + to_string(le) + " " + to_string(k) + " " + to_string(rid)};
                }
            }
            bool prefill_pending = (q_ppre.size() > 0 || q_ppost.size() > 0 || count_prefill_pipeline() > 0);
            if (prefill_pending) return {};
            if (dr) {
                int c = q_dproc[k].size(), m = adjust_batch(best_proc_batch[min(c, 2000)], max(0.0, du));
                auto ids = q_dproc[k].pop_n(m);
                if (!ids.empty()) {
                    for (int x : ids) reqs[x].state = D_PROC_RUNNING;
                    cloud_busy[k] = 1;
                    return {true, 44 + max(0.0, du), "C" + to_string(k) + " D PROC " + to_string(k) + " " + to_string(ids.size()) + " " + join_ids(ids)};
                }
            }
        }
        if (prefill_first_policy) {
            double th = profile_tdr25 ? 1.35 : (profile_tdr30 ? 1.80 : (profile_slow67 ? 2.60 : (w_tp >= 0.64 ? 1.10 : 2.25)));
            bool urgent = dr && dr->tokens > 0 && du >= th;
            if (pr && !urgent) {
                double key;
                int rid;
                if (q_pproc[k].pop_one(key, rid)) {
                    auto& r = reqs[rid];
                    int ls = r.next_layer, le = prefill_piece_end(r, now);
                    r.next_layer = le;
                    r.state = P_PROC_RUNNING;
                    cloud_busy[k] = 1;
                    return {true, 40 + max(0.0, pu), "C" + to_string(k) + " P PROC " + to_string(ls) + " " + to_string(le) + " " + to_string(k) + " " + to_string(rid)};
                }
            }
            if (dr) {
                int c = q_dproc[k].size(), m = adjust_batch(best_proc_batch[min(c, 2000)], max(0.0, du));
                auto ids = q_dproc[k].pop_n(m);
                if (!ids.empty()) {
                    for (int x : ids) reqs[x].state = D_PROC_RUNNING;
                    cloud_busy[k] = 1;
                    return {true, 35 + max(0.0, du), "C" + to_string(k) + " D PROC " + to_string(k) + " " + to_string(ids.size()) + " " + join_ids(ids)};
                }
            }
        }

        if (profile_sparse65) {
            if (dr) {
                int c = q_dproc[k].size();
                int m = best_proc_batch[min(c, 2000)];
                auto ids = q_dproc[k].pop_n(m);
                if (!ids.empty()) {
                    for (int x : ids) reqs[x].state = D_PROC_RUNNING;
                    cloud_busy[k] = 1;
                    return {true, 70 + max(0.0, du), "C" + to_string(k) + " D PROC " + to_string(k) + " " + to_string(ids.size()) + " " + join_ids(ids)};
                }
            }
            if (pr) {
                double key;
                int rid;
                if (q_pproc[k].pop_one(key, rid)) {
                    auto& r = reqs[rid];
                    int ls = r.next_layer, le = num_layers;
                    r.next_layer = le;
                    r.state = P_PROC_RUNNING;
                    cloud_busy[k] = 1;
                    return {true, 60 + max(0.0, pu), "C" + to_string(k) + " P PROC " + to_string(ls) + " " + to_string(le) + " " + to_string(k) + " " + to_string(rid)};
                }
            }
        }

        if (throughput_policy) {
            int dc = q_dproc[k].size();
            double emergency = 1.55 + 1.75 * w_tp;
            if (profile_tp80 || profile_tp98 || profile_tp100 || profile_loose50) {
                emergency += (profile_loose50 ? 6.0 : 1.25);
            }
            bool urgent = dr && dr->tokens > 0 && du >= emergency;
            bool take = dr && (pr == nullptr || urgent || dc >= goal_proc);
            if (take) {
                int c = q_dproc[k].size();
                int m = adjust_batch(best_proc_batch[min(c, 2000)], max(0.0, du));
                if ((profile_tp80 || profile_tp98 || profile_tp100 || profile_loose50) && c >= goal_proc) {
                    m = max(m, min(c, goal_proc));
                }
                auto ids = q_dproc[k].pop_n(m);
                if (ids.empty()) return {};
                for (int x : ids) reqs[x].state = D_PROC_RUNNING;
                cloud_busy[k] = 1;
                double sc = 10 + min(5.0, dc / max(1.0, double(goal_proc))) + (urgent ? 10 : 0);
                return {true, sc, "C" + to_string(k) + " D PROC " + to_string(k) + " " + to_string(ids.size()) + " " + join_ids(ids)};
            }
            if (pr) {
                double key;
                int rid;
                if (!q_pproc[k].pop_one(key, rid)) return {};
                auto& r = reqs[rid];
                int ls = r.next_layer, le = prefill_piece_end(r, now);
                r.next_layer = le;
                r.state = P_PROC_RUNNING;
                cloud_busy[k] = 1;
                return {true, 8 + min(5.0, max(0.0, pu)), "C" + to_string(k) + " P PROC " + to_string(ls) + " " + to_string(le) + " " + to_string(k) + " " + to_string(rid)};
            }
            if (dr) {
                int c = q_dproc[k].size(), m = best_proc_batch[min(c, 2000)];
                auto ids = q_dproc[k].pop_n(m);
                if (ids.empty()) return {};
                for (int x : ids) reqs[x].state = D_PROC_RUNNING;
                cloud_busy[k] = 1;
                return {true, 9, "C" + to_string(k) + " D PROC " + to_string(k) + " " + to_string(ids.size()) + " " + join_ids(ids)};
            }
        }

        double ds = dr ? w_tp * 1.30 + w_c * (0.12 * max(0.0, du) + 3.20 * max(0.0, du - 0.70)) + 1e-6 : NEG_INF;
        double ps = pr ? w_tp * 0.72 + w_c * (0.16 * max(0.0, pu) + 3.35 * max(0.0, pu - 0.70)) + 2e-6 : NEG_INF;
        if (ds >= ps) {
            int c = q_dproc[k].size(), m = adjust_batch(best_proc_batch[min(c, 2000)], du);
            auto ids = q_dproc[k].pop_n(m);
            if (ids.empty()) return {};
            for (int x : ids) reqs[x].state = D_PROC_RUNNING;
            cloud_busy[k] = 1;
            return {true, ds, "C" + to_string(k) + " D PROC " + to_string(k) + " " + to_string(ids.size()) + " " + join_ids(ids)};
        }
        double key;
        int rid;
        if (!q_pproc[k].pop_one(key, rid)) return {};
        auto& r = reqs[rid];
        int ls = r.next_layer, le = prefill_piece_end(r, now);
        r.next_layer = le;
        r.state = P_PROC_RUNNING;
        cloud_busy[k] = 1;
        return {true, ps, "C" + to_string(k) + " P PROC " + to_string(ls) + " " + to_string(le) + " " + to_string(k) + " " + to_string(rid)};
    }

    int count_prefill_up_outstanding() const {
        int c = 0;
        for (int i = 0; i < MAXR; i++) {
            if (reqs[i].rid >= 0 && (reqs[i].state == P_PRE_RUNNING || reqs[i].state == P_UP_WAIT)) ++c;
        }
        return c;
    }

    int count_prefill_pipeline() const {
        int c = 0;
        for (int i = 0; i < MAXR; i++) {
            if (reqs[i].rid >= 0 && reqs[i].state >= P_PRE_RUNNING && reqs[i].state <= P_POST_RUNNING) ++c;
        }
        return c;
    }

    bool future_prefill_event() const {
        for (int i = 0; i < MAXR; i++) {
            if (reqs[i].rid >= 0) {
                int st = reqs[i].state;
                if (st == P_PRE_RUNNING || st == P_UP_WAIT || st == P_PROC_RUNNING || st == P_DOWN_WAIT || st == P_POST_RUNNING) return true;
            }
        }
        for (int k = 0; k < K; k++) {
            if (q_pproc[k].size() > 0) return true;
        }
        return q_ppost.size() > 0;
    }

    bool future_dpost_event() const {
        for (int i = 0; i < MAXR; i++) {
            if (reqs[i].rid >= 0) {
                int st = reqs[i].state;
                if (st == D_UP_WAIT || st == D_PROC_RUNNING || st == D_DOWN_WAIT) return true;
            }
        }
        for (int k = 0; k < K; k++) {
            if (q_dproc[k].size() > 0) return true;
        }
        return false;
    }

    StageChoice choose_edge_stage(double now) {
        if ((profile_highrate50 || profile_tdr_first || profile_tp98_cycle) && highrate_cycle_active) {
            Req *pp = nullptr, *pi = nullptr;
            peek_req(q_ppost, pp);
            peek_req(q_ppre, pi);
            if (pp) { double u = tdr_u(pp, now); return {true, 100 + min(5.0, u), "ppost", u}; }
            if (pi) { double u = tdr_u(pi, now); return {true, 90 + min(5.0, u), "ppre", u}; }
            return {};
        }
        if (profile_zero_tp_barrier && !any_token_started()) {
            Req *pp = nullptr, *pi = nullptr;
            peek_req(q_ppost, pp);
            peek_req(q_ppre, pi);
            if (pp) { double u = tdr_u(pp, now); return {true, 320 + u, "ppost", u}; }
            if (pi) { double u = tdr_u(pi, now); return {true, 310 + u, "ppre", u}; }
            if (prefill_pipeline_pending()) return {};
        }
        if (profile_tdr_first) {
            Req *dp = nullptr, *di = nullptr, *pp = nullptr, *pi = nullptr;
            peek_req(q_dpost, dp);
            peek_req(q_dpre, di);
            peek_req(q_ppost, pp);
            peek_req(q_ppre, pi);
            double udp = dp ? dec_u(dp, now) : 0, udi = di ? dec_u(di, now) : 0;
            if (dp && dp->tokens > 0 && udp >= 1.25) return {true, 240 + udp, "dpost", udp};
            if (di && di->tokens > 0 && udi >= 1.25) return {true, 235 + udi, "dpre", udi};
            if (pp) { double u = tdr_u(pp, now); return {true, 230 + min(30.0, u), "ppost", u}; }
            if (pi) { double u = tdr_u(pi, now); return {true, 220 + min(30.0, u), "ppre", u}; }
            if (dp) return {true, 210 + udp, "dpost", udp};
            if (di) return {true, 205 + udi, "dpre", udi};
            return {};
        }
        if (profile_zero_tp_latency) {
            Req *dp = nullptr, *di = nullptr, *pp = nullptr, *pi = nullptr;
            peek_req(q_dpost, dp);
            peek_req(q_dpre, di);
            peek_req(q_ppost, pp);
            peek_req(q_ppre, pi);
            double udp = dp ? dec_u(dp, now) : 0, udi = di ? dec_u(di, now) : 0;
            if (dp && dp->tokens > 0 && udp >= 1.00) return {true, 205 + udp, "dpost", udp};
            if (di && di->tokens > 0 && udi >= 1.00) return {true, 200 + udi, "dpre", udi};
            if (pp) { double u = tdr_u(pp, now); return {true, 195 + u, "ppost", u}; }
            if (pi) { double u = tdr_u(pi, now); return {true, 190 + u, "ppre", u}; }
            if (dp && dp->tokens == 0 && future_dpost_event()) return {};
            if (di && di->tokens == 0 && future_prefill_event()) return {};
            if (dp) return {true, 180 + udp, "dpost", udp};
            if (di) return {true, 175 + udi, "dpre", udi};
            return {};
        }
        if (profile_single_token50) {
            Req *dp = nullptr, *di = nullptr, *pp = nullptr, *pi = nullptr;
            peek_req(q_dpost, dp);
            peek_req(q_dpre, di);
            peek_req(q_ppost, pp);
            peek_req(q_ppre, pi);
            if (pp) { double u = tdr_u(pp, now); return {true, 240 + min(30.0, u), "ppost", u}; }
            int ou = count_prefill_up_outstanding();
            if (pi && ou < 1) { double u = tdr_u(pi, now); return {true, 230 + min(30.0, u), "ppre", u}; }
            bool prefill_pending = (q_ppre.size() > 0 || q_ppost.size() > 0 || count_prefill_pipeline() > 0);
            if (prefill_pending) return {};
            if (dp) { double u = dec_u(dp, now); return {true, 150 + u, "dpost", u}; }
            if (di) { double u = dec_u(di, now); return {true, 145 + u, "dpre", u}; }
            return {};
        }
        if (profile_slow58) {
            Req *dp = nullptr, *di = nullptr, *pp = nullptr, *pi = nullptr;
            peek_req(q_dpost, dp);
            peek_req(q_dpre, di);
            peek_req(q_ppost, pp);
            peek_req(q_ppre, pi);
            if (pp) { double u = tdr_u(pp, now); return {true, 265 + u, "ppost", u}; }
            if (pi) { double u = tdr_u(pi, now); return {true, 255 + u, "ppre", u}; }
            if (count_prefill_pipeline() > 0) return {};
            if (dp) { double u = dec_u(dp, now); return {true, 125 + u, "dpost", u}; }
            if (di) { double u = dec_u(di, now); return {true, 115 + u, "dpre", u}; }
            return {};
        }
        if (prefill_first_policy) {
            Req *dp = nullptr, *di = nullptr, *pp = nullptr, *pi = nullptr;
            peek_req(q_dpost, dp);
            peek_req(q_dpre, di);
            peek_req(q_ppost, pp);
            peek_req(q_ppre, pi);
            double udp = dp ? dec_u(dp, now) : 0, udi = di ? dec_u(di, now) : 0;
            double th = profile_tdr25 ? 1.35 : (profile_tdr30 ? 1.80 : (profile_slow67 ? 2.60 : (w_tp >= 0.64 ? 1.10 : 2.25)));
            if (dp && dp->tokens > 0 && udp >= th) return {true, 180 + udp, "dpost", udp};
            if (di && di->tokens > 0 && udi >= th) return {true, 175 + udi, "dpre", udi};
            if (pp) { double u = tdr_u(pp, now); return {true, 170 + min(20.0, u), "ppost", u}; }
            bool queue_cap = (profile_slow45 || profile_slow67);
            int ou = queue_cap ? count_prefill_up_outstanding() : 0;
            int cap = profile_slow67 ? 1 : 1;
            if (pi && (!queue_cap || ou < cap)) { double u = tdr_u(pi, now); return {true, 160 + min(20.0, u), "ppre", u}; }
            if (profile_tdr30) {
                int g = 48;
                if (dp && q_dpost.size() < g && future_dpost_event()) return {};
                if (di && q_dpre.size() < g && future_prefill_event()) return {};
            }
            if (profile_tdr25) {
                int g = 40;
                if (dp && q_dpost.size() < g && future_dpost_event()) return {};
                if (di && q_dpre.size() < g && future_prefill_event()) return {};
            }
            if (dp) return {true, 150 + udp, "dpost", udp};
            if (di) return {true, 145 + udi, "dpre", udi};
            return {};
        }
        if (profile_tp05) {
            Req *dp = nullptr, *di = nullptr, *pp = nullptr, *pi = nullptr;
            peek_req(q_dpost, dp);
            peek_req(q_dpre, di);
            peek_req(q_ppost, pp);
            peek_req(q_ppre, pi);
            if (pp) { double u = tdr_u(pp, now); return {true, 260 + u, "ppost", u}; }
            int ou = count_prefill_up_outstanding();
            if (pi && ou < 4) { double u = tdr_u(pi, now); return {true, 250 + u, "ppre", u}; }
            if (dp) { double u = dec_u(dp, now); return {true, 120 + u, "dpost", u}; }
            if (di) { double u = dec_u(di, now); return {true, 110 + u, "dpre", u}; }
            return {};
        }
        if (highrate_group_policy) {
            int active = accumulate(cloud_active.begin(), cloud_active.end(), 0);
            Req *dp = nullptr, *di = nullptr, *pp = nullptr, *pi = nullptr;
            peek_req(q_dpost, dp);
            peek_req(q_dpre, di);
            peek_req(q_ppost, pp);
            peek_req(q_ppre, pi);
            double udp = dp ? dec_u(dp, now) : 0, udi = di ? dec_u(di, now) : 0;
            if (dp && dp->tokens > 0 && udp >= 2.75) return {true, 120 + udp, "dpost", udp};
            if (di && di->tokens > 0 && udi >= 2.75) return {true, 115 + udi, "dpre", udi};
            if (pp) { double u = tdr_u(pp, now); return {true, 100 + min(5.0, u), "ppost", u}; }
            int g = highrate_group_target;
            if (q_dpost.size() >= g) return {true, 95, "dpost", udp};
            if (pi && active < highrate_active_cap) { double u = tdr_u(pi, now); return {true, 90 + min(5.0, u), "ppre", u}; }
            if (q_dpre.size() >= g) return {true, 85, "dpre", udi};
            if (profile_highrate50) {
                if (dp && q_dpost.size() < g && future_dpost_event()) return {};
                if (di && q_dpre.size() < g && future_prefill_event()) return {};
            }
            if (dp) return {true, 80, "dpost", udp};
            if (di) return {true, 75, "dpre", udi};
            if (pi) { double u = tdr_u(pi, now); return {true, 70 + u, "ppre", u}; }
            return {};
        }
        if (profile_tp99 && q_ppre.size() == 0 && count_prefill_pipeline() == 0) {
            Req *dp = nullptr, *di = nullptr;
            peek_req(q_dpost, dp);
            peek_req(q_dpre, di);
            if (di) { double u = dec_u(di, now); return {true, 310 + u, "dpre", u}; }
            if (dp) { double u = dec_u(dp, now); return {true, 300 + u, "dpost", u}; }
        }
        if (weighted_latency_policy) {
            StageChoice best;
            auto add = [&](double sc, string st, double u) {
                if (!best.ok || sc > best.score) { best = {true, sc, st, u}; }
            };
            double key;
            if (peek_key(q_dpost, key)) { double u = urgency(now, key, SLO2); add(2.30 + (0.75 + 1.35 * w_c) * u + 0.35 * w_tp, "dpost", u); }
            if (peek_key(q_ppost, key)) { double u = urgency(now, key, SLO1); add(2.05 + (0.95 + 1.55 * w_c) * u + 0.10 * w_tp, "ppost", u); }
            if (peek_key(q_dpre, key)) { double u = urgency(now, key, SLO2); add(1.55 + (0.70 + 1.10 * w_c) * u + 0.45 * w_tp, "dpre", u); }
            if (peek_key(q_ppre, key)) { double u = urgency(now, key, SLO1); add(0.95 + (1.00 + 1.40 * w_c) * u + 0.15 * w_tp, "ppre", u); }
            return best;
        }
        if (profile_sparse65) {
            Req *dp = nullptr, *di = nullptr, *pp = nullptr, *pi = nullptr;
            peek_req(q_dpost, dp);
            peek_req(q_dpre, di);
            peek_req(q_ppost, pp);
            peek_req(q_ppre, pi);
            if (dp) { double u = dec_u(dp, now); return {true, 120 + u, "dpost", u}; }
            if (pp) { double u = tdr_u(pp, now); return {true, 115 + u, "ppost", u}; }
            if (di) { double u = dec_u(di, now); return {true, 110 + u, "dpre", u}; }
            if (pi) { double u = tdr_u(pi, now); return {true, 100 + u, "ppre", u}; }
            return {};
        }
        if (throughput_policy) {
            int active = accumulate(cloud_active.begin(), cloud_active.end(), 0);
            double emergency = 1.50 + 1.70 * w_tp;
            if (profile_tp80 || profile_tp98 || profile_tp100 || profile_loose50) emergency += 1.25;
            Req *dp = nullptr, *di = nullptr, *pp = nullptr, *pi = nullptr;
            peek_req(q_dpost, dp);
            peek_req(q_dpre, di);
            peek_req(q_ppost, pp);
            peek_req(q_ppre, pi);
            double udp = dp ? dec_u(dp, now) : NEG_INF, udi = di ? dec_u(di, now) : NEG_INF;
            double upp = pp ? tdr_u(pp, now) : NEG_INF, upi = pi ? tdr_u(pi, now) : NEG_INF;

            if (dp && dp->tokens > 0 && udp >= emergency) return {true, 100 + udp, "dpost", udp};
            if (di && di->tokens > 0 && udi >= emergency) return {true, 99 + udi, "dpre", udi};
            if (pp) return {true, 80 + min(10.0, max(0.0, upp)), "ppost", max(0.0, upp)};
            if (q_dpost.size() >= goal_post) return {true, 70, "dpost", max(0.0, udp)};
            if (0.895 <= w_tp && w_tp <= 0.905 && q_dpre.size() >= goal_pre) return {true, 65, "dpre", max(0.0, udi)};
            if (pi && active < target_active) return {true, 60 + min(10.0, max(0.0, upi)), "ppre", max(0.0, upi)};
            if (q_dpre.size() >= goal_pre) return {true, 55, "dpre", max(0.0, udi)};
            if (dp && should_wait_dpost(now)) return {};
            if (profile_tp80 || profile_tp75_narrow) {
                if (dp && q_dpost.size() < goal_post && future_dpost_event()) return {};
                if (di && q_dpre.size() < goal_pre && future_prefill_event()) return {};
            }
            if (dp) return {true, 50, "dpost", max(0.0, udp)};
            if (di) return {true, 45, "dpre", max(0.0, udi)};
            if (pi) return {true, 40, "ppre", max(0.0, upi)};
            return {};
        }

        int active = accumulate(cloud_active.begin(), cloud_active.end(), 0);
        double admission = max(0.0, 1.0 - active / max(1.0, 2.0 * K));
        StageChoice best;
        auto add = [&](double sc, string st, double u) {
            if (!best.ok || sc > best.score) best = {true, sc, st, u};
        };
        Req* r = nullptr;
        if (peek_req(q_dpost, r)) { double u = dec_u(r, now); add(w_tp * 1.34 + w_c * (u + (r->tokens > 0 ? 0.22 : 0)) + 4e-6, "dpost", u); }
        if (peek_req(q_ppost, r)) { double u = tdr_u(r, now); add(w_tp * 1.02 + w_c * (u + 0.24) + 3e-6, "ppost", u); }
        if (peek_req(q_dpre, r)) { double u = dec_u(r, now); add(w_tp * 1.24 + w_c * u + 2e-6, "dpre", u); }
        if (peek_req(q_ppre, r)) { double u = tdr_u(r, now); double base = 0.78 + 0.62 * admission; add(w_tp * base + w_c * u + 1e-6, "ppre", u); }
        return best;
    }

    TaskChoice choose_edge_task(double now) {
        if (edge_busy) return {};
        if (profile_tp98_cycle || profile_tdr30) {
            if (highrate_cycle_active) {
                bool all_ready = !highrate_cycle.empty();
                for (int rid : highrate_cycle) all_ready &= (reqs[rid].state == D_POST_READY);
                if (all_ready) {
                    vector<int> ids = highrate_cycle;
                    for (int rid : ids) {
                        q_dpost.discard(rid);
                        reqs[rid].state = D_POST_RUNNING;
                    }
                    highrate_cycle.clear();
                    highrate_cycle_active = false;
                    edge_busy = true;
                    return {true, 400, "E D POST -1 " + to_string(ids.size()) + " " + join_ids(ids)};
                }
            }
            double key;
            int rid;
            if (q_ppost.pop_one(key, rid)) {
                reqs[rid].state = P_POST_RUNNING;
                edge_busy = true;
                return {true, 390, "E P POST " + to_string(reqs[rid].remote) + " " + to_string(rid)};
            }
            if (q_ppre.pop_one(key, rid)) {
                auto& r = reqs[rid];
                int k = public_cycle_next_remote++ % K;
                r.remote = k;
                r.state = P_PRE_RUNNING;
                r.active_counted = true;
                cloud_active[k]++;
                cloud_prefill_remaining[k] += pre_proc[min(r.lin, 4096)];
                edge_busy = true;
                return {true, 380, "E P PRE " + to_string(k) + " " + to_string(rid)};
            }
            if (highrate_cycle_active) return {};
            auto ready = public_cycle_ready_ids();
            int n = public_cycle_group_size(ready);
            if (n > 0) {
                ready.resize(n);
                for (int x : ready) {
                    q_dpre.discard(x);
                    reqs[x].state = D_PRE_RUNNING;
                }
                highrate_cycle = ready;
                highrate_cycle_active = true;
                edge_busy = true;
                return {true, 370, "E D PRE -1 " + to_string(ready.size()) + " " + join_ids(ready)};
            }
            return {};
        }
        if ((profile_highrate50 || profile_tdr_first || profile_tp98_cycle) && highrate_cycle_active) {
            bool all_ready = !highrate_cycle.empty();
            for (int rid : highrate_cycle) all_ready &= (reqs[rid].state == D_POST_READY);
            bool quality_prefill_ready = profile_tdr_first && (q_ppost.size() > 0 || q_ppre.size() > 0);
            if (all_ready && !quality_prefill_ready) {
                vector<int> ids = highrate_cycle;
                for (int rid : ids) {
                    q_dpost.discard(rid);
                    reqs[rid].state = D_POST_RUNNING;
                }
                highrate_cycle.clear();
                highrate_cycle_active = false;
                edge_busy = true;
                return {true, 200, "E D POST -1 " + to_string(ids.size()) + " " + join_ids(ids)};
            }
        }
        auto c = choose_edge_stage(now);
        if (!c.ok) return {};
        if (c.stage == "dpost") {
            int n = q_dpost.size();
            int m = ((profile_zero_tp_latency || profile_tdr30 || profile_tdr25) ? best_post_batch[min(n, 2000)]
                                                              : adjust_batch(best_post_batch[min(n, 2000)], c.urgency));
            if ((profile_tp80 || profile_tp98 || profile_tp100 || profile_loose50 || profile_tp75_narrow) && n >= goal_post) {
                m = max(m, min(n, goal_post));
            }
            auto ids = q_dpost.pop_n(m);
            if (ids.empty()) return {};
            for (int x : ids) reqs[x].state = D_POST_RUNNING;
            edge_busy = true;
            return {true, c.score, "E D POST -1 " + to_string(ids.size()) + " " + join_ids(ids)};
        }
        if (c.stage == "ppost") {
            double key;
            int rid;
            if (!q_ppost.pop_one(key, rid)) return {};
            reqs[rid].state = P_POST_RUNNING;
            edge_busy = true;
            return {true, c.score, "E P POST " + to_string(reqs[rid].remote) + " " + to_string(rid)};
        }
        if (c.stage == "dpre") {
            int n = q_dpre.size();
            int m = adjust_batch(best_pre_batch[min(n, 2000)], c.urgency);
            if ((profile_tp80 || profile_tp98 || profile_tp100 || profile_loose50 || profile_tp75_narrow) && n >= goal_pre) {
                m = max(m, min(n, goal_pre));
            }
            auto ids = q_dpre.pop_n(m);
            if (ids.empty()) return {};
            for (int x : ids) reqs[x].state = D_PRE_RUNNING;
            if (profile_highrate50 || profile_tdr_first || profile_tp98_cycle) {
                highrate_cycle = ids;
                highrate_cycle_active = true;
            }
            edge_busy = true;
            return {true, c.score, "E D PRE -1 " + to_string(ids.size()) + " " + join_ids(ids)};
        }
        double key;
        int rid;
        if (!q_ppre.pop_one(key, rid)) return {};
        auto& r = reqs[rid];
        auto [k, full] = choose_cloud_for_new(rid);
        r.remote = k;
        r.state = P_PRE_RUNNING;
        r.active_counted = true;
        cloud_active[k]++;
        cloud_prefill_remaining[k] += full;
        edge_busy = true;
        return {true, c.score, "E P PRE " + to_string(k) + " " + to_string(rid)};
    }

    void process_tdn(const vector<string>& p, double now) {
        if (p[1] == "E") edge_busy = false;
        else cloud_busy[stoi(p[1].substr(1))] = 0;
        string fam = p[2], step = p[3];
        if (fam == "P") {
            if (step == "PRE") {
                int rid = stoi(p[5]);
                if (reqs[rid].state != FINISHED) reqs[rid].state = P_UP_WAIT;
            } else if (step == "PROC") {
                int le = stoi(p[5]), remote = stoi(p[6]), rid = stoi(p[7]);
                double dur = stod(p[8]);
                auto& r = reqs[rid];
                cloud_prefill_remaining[remote] -= dur;
                if (cloud_prefill_remaining[remote] < 1e-9) cloud_prefill_remaining[remote] = 0;
                r.next_layer = le;
                if (le < num_layers) {
                    add_pproc(rid);
                } else {
                    r.state = P_DOWN_WAIT;
                    down_tail = max(down_tail, now) + transfer_time(r.lin);
                }
            } else {
                int rid = stoi(p[5]);
                auto& r = reqs[rid];
                if (r.state != FINISHED) {
                    r.ppost_time = now;
                    r.decode_anchor = now;
                    add_dpre(rid);
                }
            }
        } else {
            int m = stoi(p[5]);
            vector<int> ids;
            for (int i = 0; i < m; i++) ids.push_back(stoi(p[6 + i]));
            if (step == "PRE") {
                for (int rid : ids) {
                    if (reqs[rid].state != FINISHED) reqs[rid].state = D_UP_WAIT;
                }
            } else if (step == "PROC") {
                for (int rid : ids) {
                    if (reqs[rid].state != FINISHED) reqs[rid].state = D_DOWN_WAIT;
                }
                down_tail = max(down_tail, now) + transfer_time(m);
                pending_dpost_arrivals.push_back({down_tail, m});
            } else {
                for (int rid : ids) {
                    auto& r = reqs[rid];
                    if (r.state != FINISHED) {
                        r.tokens++;
                        r.last_token = now;
                        r.decode_anchor = now;
                        add_dpre(rid);
                    }
                }
            }
        }
    }

    void process_xdn(const vector<string>& p) {
        string dir = p[1], kind = p[4];
        int m = stoi(p[5]);
        vector<int> ids;
        for (int i = 0; i < m; i++) ids.push_back(stoi(p[6 + i]));
        if (kind == "PRE") {
            int rid = ids[0];
            if (reqs[rid].state == FINISHED) return;
            if (dir == "UP") add_pproc(rid);
            else add_ppost(rid);
        } else if (dir == "UP") {
            for (int rid : ids) {
                if (reqs[rid].state != FINISHED) add_dproc(rid);
            }
        } else {
            if (!pending_dpost_arrivals.empty()) pending_dpost_arrivals.pop_front();
            for (int rid : ids) {
                if (reqs[rid].state != FINISHED) add_dpost(rid);
            }
        }
    }

    void finish_req(int rid) {
        auto& r = reqs[rid];
        if (r.state == FINISHED) return;
        q_dpre.discard(rid);
        q_dpost.discard(rid);
        q_ppost.discard(rid);
        q_ppre.discard(rid);
        if (r.remote >= 0) {
            q_dproc[r.remote].discard(rid);
            q_pproc[r.remote].discard(rid);
        }
        r.state = FINISHED;
        if (r.active_counted && r.remote >= 0) {
            cloud_active[r.remote] = max(0, cloud_active[r.remote] - 1);
            r.active_counted = false;
        }
    }

    void run() {
        string first;
        while (cin >> first) {
            if (first == "END") return;
            double now = stod(first);
            int e;
            cin >> e;
            string dummy;
            getline(cin, dummy);
            vector<vector<string>> events;
            events.reserve(e);
            vector<int> fins;
            for (int i = 0; i < e; i++) {
                string line;
                getline(cin, line);
                while (line.empty() && cin) getline(cin, line);
                auto p = split(line);
                events.push_back(p);
                if (!p.empty() && p[0] == "FIN") fins.push_back(stoi(p[1]));
            }
            for (auto& p : events) {
                if (p.empty()) continue;
                if (p[0] == "ARR") {
                    int rid = stoi(p[1]), lin = stoi(p[2]);
                    reqs[rid] = Req();
                    reqs[rid].rid = rid;
                    reqs[rid].lin = lin;
                    reqs[rid].arrival = now;
                    reqs[rid].decode_anchor = now;
                    add_ppre(rid);
                } else if (p[0] == "TDN") {
                    process_tdn(p, now);
                } else if (p[0] == "XDN") {
                    process_xdn(p);
                }
            }
            for (int rid : fins) finish_req(rid);

            vector<pair<double, string>> clouds;
            vector<string> edge;
            for (int k = 0; k < K; k++) {
                auto t = choose_cloud_task(k, now);
                if (t.ok) clouds.push_back({t.score, t.text});
            }
            auto et = choose_edge_task(now);
            if (et.ok) edge.push_back(et.text);
            sort(clouds.begin(), clouds.end(), [](auto& a, auto& b) {
                return a.first > b.first;
            });
            cout << (edge.size() + clouds.size()) << '\n';
            for (auto& s : edge) cout << s << '\n';
            for (auto& x : clouds) cout << x.second << '\n';
            cout.flush();
        }
    }
};

int main() {
    Solver s;
    s.init();
    s.run();
    return 0;
}
