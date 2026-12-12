import argparse
import json
import math
import os
import platform
import sys
import threading
import time
from array import array

import numpy as np

from ring import SyncRing
from rwlock import GlobalLock, RWLock

CHECK_EVERY = 64
READ_K = 16


def make_lock(sync, policy):
    if sync == "global":
        return GlobalLock()
    return RWLock(policy)


def writer_loop(idx, ring, phase, out):
    taus = array("q")
    wait_sum = 0
    wait_max = 0
    cs_sum = 0
    total = 0
    append = ring.append_timed
    add = taus.append
    while True:
        total += 1
        event = (idx, total, total & 7)
        t_call, t_acq, t_rel, t_ret = append(event)
        p = phase[0]
        if p == 1:
            wait = t_acq - t_call
            add(t_ret - t_call)
            wait_sum += wait
            if wait > wait_max:
                wait_max = wait
            cs_sum += t_rel - t_acq
        elif p == 2:
            wait = min(t_acq, phase[2]) - max(t_call, phase[1])
            if wait > 0:
                wait_sum += wait
                if wait > wait_max:
                    wait_max = wait
            break
    out[idx] = {"role": "w", "taus": taus, "wait_sum": wait_sum, "wait_max": wait_max, "cs_sum": cs_sum, "total": total, "violations": 0}


def reader_loop(idx, ring, phase, out):
    taus = array("q")
    wait_sum = 0
    wait_max = 0
    cs_sum = 0
    total = 0
    violations = 0
    last = ring.last_timed
    add = taus.append
    while True:
        total += 1
        result, t_call, t_acq, t_rel, t_ret = last(READ_K)
        p = phase[0]
        if p == 1:
            wait = t_acq - t_call
            add(t_ret - t_call)
            wait_sum += wait
            if wait > wait_max:
                wait_max = wait
            cs_sum += t_rel - t_acq
            if total % CHECK_EVERY == 0:
                if len(result) > READ_K:
                    violations += 1
                else:
                    prev = None
                    for seq, _ in result:
                        if prev is not None and seq != prev - 1:
                            violations += 1
                            break
                        prev = seq
        elif p == 2:
            wait = min(t_acq, phase[2]) - max(t_call, phase[1])
            if wait > 0:
                wait_sum += wait
                if wait > wait_max:
                    wait_max = wait
            break
    out[idx] = {"role": "r", "taus": taus, "wait_sum": wait_sum, "wait_max": wait_max, "cs_sum": cs_sum, "total": total, "violations": violations}


def mixed_loop(idx, ring, phase, out, n_w, n_r):
    rec = {
        "w": {"taus": array("q"), "wait_sum": 0, "wait_max": 0, "cs_sum": 0},
        "r": {"taus": array("q"), "wait_sum": 0, "wait_max": 0, "cs_sum": 0},
    }
    total = 0
    append = ring.append_timed
    last = ring.last_timed
    done = False
    while not done:
        for _ in range(n_w):
            total += 1
            t_call, t_acq, t_rel, t_ret = append((idx, total, total & 7))
            p = phase[0]
            if p == 1:
                r = rec["w"]
                r["taus"].append(t_ret - t_call)
                r["wait_sum"] += t_acq - t_call
                r["cs_sum"] += t_rel - t_acq
            elif p == 2:
                done = True
                break
        if done:
            break
        for _ in range(n_r):
            total += 1
            _, t_call, t_acq, t_rel, t_ret = last(READ_K)
            p = phase[0]
            if p == 1:
                r = rec["r"]
                r["taus"].append(t_ret - t_call)
                r["wait_sum"] += t_acq - t_call
                r["cs_sum"] += t_rel - t_acq
            elif p == 2:
                done = True
                break
    out[idx] = {"mixed": rec, "total": total}


def percentile(sorted_arr, q):
    k = max(1, math.ceil(q * len(sorted_arr)))
    return float(sorted_arr[k - 1])


def role_stats(items, n_threads, duration):
    ops = [len(it["taus"]) for it in items]
    all_tau = np.concatenate([np.frombuffer(it["taus"], dtype=np.int64) for it in items]) if items else np.array([], dtype=np.int64)
    all_tau = np.sort(all_tau)
    n_ops = int(all_tau.size)
    if n_ops == 0:
        all_tau = np.zeros(1, dtype=np.int64)
    mu = sum(ops) / len(ops)
    sigma = math.sqrt(sum((c - mu) ** 2 for c in ops) / len(ops))
    wait_sum = sum(it["wait_sum"] for it in items)
    cs_sum = sum(it["cs_sum"] for it in items)
    p50 = percentile(all_tau, 0.5) / 1000
    p99 = percentile(all_tau, 0.99) / 1000
    h = p99 / p50 if p50 else 0.0
    return {
        "threads": n_threads,
        "ops": n_ops,
        "X": n_ops / duration,
        "x_per_thread": n_ops / duration / n_threads,
        "p50_us": p50,
        "p99_us": p99,
        "h": h,
        "wait_max_ms": max(it["wait_max"] for it in items) / 1e6,
        "w": wait_sum / 1e9 / (n_threads * duration),
        "cv": sigma / mu if mu else 0.0,
        "cs_mean_us": cs_sum / n_ops / 1000 if n_ops else 0.0,
        "per_thread_ops": ops,
    }


def verify(ring, written_total, read_violations):
    core = ring.core
    problems = []
    if core.seq != written_total:
        problems.append("seq != кількість викликів append")
    if core.count != min(core.capacity, core.seq):
        problems.append("count != min(capacity, seq)")
    snap = core.last(core.capacity)
    seqs = [s for s, _ in snap]
    if len(snap) != core.count:
        problems.append("довжина знімка != count")
    if seqs and (seqs[0] != core.seq - 1 or any(a - b != 1 for a, b in zip(seqs, seqs[1:]))):
        problems.append("номери не спадають послідовно")
    last_local = {}
    for _, (wid, local, _) in snap:
        if wid in last_local and local >= last_local[wid]:
            problems.append("порядок подій одного потоку порушено")
            break
        last_local[wid] = local
    if read_violations:
        problems.append("last() повернув некоректні номери: %d" % read_violations)
    return problems


def run(args):
    n = args.n
    n_w = (n + 1) // 2
    n_r = n // 2
    lock = make_lock(args.sync, args.policy)
    ring = SyncRing(args.capacity, lock)
    phase = [0, 0, 0]
    out = {}
    if args.mode == "x1":
        threads = [threading.Thread(target=mixed_loop, args=(1, ring, phase, out, n_w, n_r))]
    else:
        threads = []
        for idx in range(1, n + 1):
            target = writer_loop if idx % 2 == 1 else reader_loop
            threads.append(threading.Thread(target=target, args=(idx, ring, phase, out)))
    for t in threads:
        t.start()
    time.sleep(args.warmup)
    t0 = time.perf_counter()
    phase[1] = time.perf_counter_ns()
    phase[0] = 1
    time.sleep(args.duration)
    phase[2] = time.perf_counter_ns()
    phase[0] = 2
    t1 = time.perf_counter()
    for t in threads:
        t.join()
    duration = t1 - t0
    result = {
        "mode": args.mode,
        "sync": args.sync,
        "policy": args.policy if args.sync == "rw" else None,
        "n": n,
        "n_w": n_w,
        "n_r": n_r,
        "capacity": args.capacity,
        "duration_s": duration,
        "python": platform.python_version(),
        "gil": getattr(sys, "_is_gil_enabled", lambda: True)(),
        "switch_interval_s": sys.getswitchinterval(),
        "logical_cores": os.cpu_count(),
    }
    if args.mode == "x1":
        rec = out[1]["mixed"]
        items = {"w": rec["w"], "r": rec["r"]}
        w = role_stats([items["w"]], 1, duration)
        r = role_stats([items["r"]], 1, duration)
        result["write"] = w
        result["read"] = r
        result["X"] = w["X"] + r["X"]
        result["written_total"] = out[1]["total"]
        total_w = ring.core.seq
        result["problems"] = verify(ring, total_w, 0)
    else:
        writers = [out[i] for i in range(1, n + 1, 2)]
        readers = [out[i] for i in range(2, n + 1, 2)]
        w = role_stats(writers, n_w, duration)
        r = role_stats(readers, n_r, duration)
        result["write"] = w
        result["read"] = r
        result["X"] = w["X"] + r["X"]
        result["phi_w"] = w["X"] / result["X"]
        result["phi_r"] = r["X"] / result["X"]
        written_total = sum(it["total"] for it in writers)
        violations = sum(it["violations"] for it in readers)
        result["written_total"] = written_total
        result["read_violations"] = violations
        result["problems"] = verify(ring, written_total, violations)
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--sync", choices=["global", "rw"], required=True)
    parser.add_argument("--policy", choices=list(RWLock.POLICIES), default="fair")
    parser.add_argument("--mode", choices=["run", "x1"], default="run")
    parser.add_argument("--n", type=int, default=12)
    parser.add_argument("--capacity", type=int, default=8192)
    parser.add_argument("--duration", type=float, default=10.0)
    parser.add_argument("--warmup", type=float, default=1.0)
    parser.add_argument("--out")
    args = parser.parse_args()
    result = run(args)
    print(json.dumps({k: v for k, v in result.items() if k not in ("write", "read")}, ensure_ascii=False))
    for role in ("write", "read"):
        s = result[role]
        print(role, {k: (round(v, 4) if isinstance(v, float) else v) for k, v in s.items() if k != "per_thread_ops"}, s["per_thread_ops"])
    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(result, f, ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
