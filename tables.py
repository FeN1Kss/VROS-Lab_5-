import glob
import json
import statistics
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

R = "results"


def load(prefix):
    files = sorted(glob.glob(f"{R}/{prefix}_run[0-9].json"))
    return [json.load(open(f, encoding="utf-8")) for f in files]


def med_role(runs, role):
    keys = [k for k, v in runs[0][role].items() if isinstance(v, (int, float))]
    return {k: statistics.median(r[role][k] for r in runs) for k in keys}


def combine(prefix):
    runs = load(prefix)
    base = {"runs": len(runs), "write": med_role(runs, "write"), "read": med_role(runs, "read")}
    base["X"] = statistics.median(r["X"] for r in runs)
    base["Xs"] = [r["X"] for r in runs]
    ordered = sorted(runs, key=lambda r: r["X"])
    median_run = ordered[len(ordered) // 2]
    base["per_thread_ops"] = [None] * runs[0]["n"]
    nw = runs[0]["n_w"]
    for i, c in enumerate(median_run["write"]["per_thread_ops"]):
        base["per_thread_ops"][2 * i] = c
    for i, c in enumerate(median_run["read"]["per_thread_ops"]):
        base["per_thread_ops"][2 * i + 1] = c
    base["problems"] = [p for r in runs for p in r["problems"]]
    base["meta"] = {k: runs[0][k] for k in ("python", "gil", "switch_interval_s", "logical_cores", "n", "n_w", "n_r", "capacity")}
    base["duration_s"] = statistics.median(r["duration_s"] for r in runs)
    return base


def ratio(a, b):
    if b == 0:
        return ("diff", a - b)
    return ("ratio", a / b)


def fmt(x, d=2):
    if isinstance(x, tuple):
        return f"{x[1]:.{d}f}" if x[0] == "ratio" else f"{x[1]:+.{d}f} (різниця)"
    if abs(x) >= 1000:
        return f"{x:,.0f}".replace(",", " ")
    return f"{x:.{d}f}"


def main():
    G = combine("global")
    RW = combine("rw_fair")
    X1G = combine("x1_global")
    X1RW = combine("x1_rw_fair")
    meta = G["meta"]
    n, nw, nr = meta["n"], meta["n_w"], meta["n_r"]
    tw = X1G["write"]["cs_mean_us"]
    tr = X1G["read"]["cs_mean_us"]
    tbar = (nw * tw + nr * tr) / n
    bound = 1e6 / tbar
    out = []
    out.append("## Таблиця 1")
    out.append(f"n={n}, n_w={nw}, n_r={nr}, Python {meta['python']} (GIL={meta['gil']}), switchinterval={meta['switch_interval_s']} с, логічних ядер {meta['logical_cores']}")
    out.append(f"X_1(глобальний)={X1G['X']:.0f}, X_1(RWLock)={X1RW['X']:.0f}")
    out.append(f"Проблеми інваріантів: G={G['problems']}, RW={RW['problems']}, X1G={X1G['problems']}, X1RW={X1RW['problems']}")
    for name, d in (("Таблиця 2 (глобальний замок)", G), ("Таблиця 3 (RWLock)", RW)):
        out.append(f"## {name}")
        out.append("| Роль | Операцій за D | X | p50 мкс | p99 мкс | t_wait max мс | w | cv |")
        for role, label in (("write", "Запис"), ("read", "Читання")):
            s = d[role]
            out.append(f"| {label} | {s['ops']:.0f} | {s['X']:.0f} | {s['p50_us']:.1f} | {s['p99_us']:.1f} | {s['wait_max_ms']:.2f} | {s['w']:.3f} | {s['cv']:.3f} |")
        out.append(f"| Разом | {d['write']['ops'] + d['read']['ops']:.0f} | {d['X']:.0f} | | | | | |")
        out.append(f"X за трьома прогонами: {[round(x) for x in d['Xs']]}; D (медіана) {d['duration_s']:.3f}")
    out.append(f"t_cs,w={tw:.3f} мкс, t_cs,r={tr:.3f} мкс, t̄_cs={tbar:.3f} мкс, 1/t̄_cs={bound:.0f} оп/с")
    out.append(f"t_cs RWLock одним потоком: w={X1RW['write']['cs_mean_us']:.3f}, r={X1RW['read']['cs_mean_us']:.3f}")
    out.append(f"t_cs у конкуренції (G): w={G['write']['cs_mean_us']:.3f}, r={G['read']['cs_mean_us']:.3f}; (RW): w={RW['write']['cs_mean_us']:.3f}, r={RW['read']['cs_mean_us']:.3f}")
    out.append("## Таблиця 4")
    out.append("| Потік | Роль | Глобальний | RWLock |")
    for i in range(n):
        out.append(f"| {i + 1} | {'запис' if i % 2 == 0 else 'читання'} | {G['per_thread_ops'][i]} | {RW['per_thread_ops'][i]} |")
    out.append("## Таблиця 5")
    SG = G["X"] / X1G["X"]
    SR = RW["X"] / X1RW["X"]
    rows = [
        ("S(n), G", SG),
        ("E(n), G", SG / n),
        ("S(n), RW", SR),
        ("E(n), RW", SR / n),
        ("S_w", RW["write"]["X"] / G["write"]["X"]),
        ("S_r", RW["read"]["X"] / G["read"]["X"]),
        ("S_Σ", RW["X"] / G["X"]),
        ("ρ", G["X"] * tbar / 1e6),
        ("X(G)/(1/t̄_cs)", G["X"] / bound),
    ]
    for k, v in rows:
        out.append(f"| {k} | {v:.4f} |")
    out.append("## Таблиця 6")
    out.append("| Показник | G запис | G читання | RW запис | RW читання | RW/G запис | RW/G читання |")
    metrics = [
        ("X", "X", 0),
        ("x", "x_per_thread", 0),
        ("p50", "p50_us", 1),
        ("p99", "p99_us", 1),
        ("h", "h", 2),
        ("t_wait max", "wait_max_ms", 2),
        ("w", "w", 3),
        ("cv", "cv", 3),
    ]
    for label, key, d in metrics:
        vals = [G["write"][key], G["read"][key], RW["write"][key], RW["read"][key]]
        out.append(f"| {label} | " + " | ".join(f"{v:.{d}f}" for v in vals) + f" | {fmt(ratio(vals[2], vals[0]), 3)} | {fmt(ratio(vals[3], vals[1]), 3)} |")
    phis = [G["write"]["X"] / G["X"], G["read"]["X"] / G["X"], RW["write"]["X"] / RW["X"], RW["read"]["X"] / RW["X"]]
    out.append("| φ | " + " | ".join(f"{v:.3f}" for v in phis) + f" | {fmt(ratio(phis[2], phis[0]), 3)} | {fmt(ratio(phis[3], phis[1]), 3)} |")

    extra = {}
    for pol in ("reader", "writer"):
        if glob.glob(f"{R}/rw_{pol}_run[0-9].json"):
            extra[pol] = combine(f"rw_{pol}")
    if extra:
        out.append("## Політики RWLock")
        out.append("| Політика | X | X_w | X_r | wait max запис мс | wait max читання мс | w_w | w_r | cv_w | cv_r | p99 запис | p99 читання |")
        for pol, d in (("fair", RW), *extra.items()):
            out.append(f"| {pol} | {d['X']:.0f} | {d['write']['X']:.0f} | {d['read']['X']:.0f} | {d['write']['wait_max_ms']:.1f} | {d['read']['wait_max_ms']:.1f} | {d['write']['w']:.3f} | {d['read']['w']:.3f} | {d['write']['cv']:.3f} | {d['read']['cv']:.3f} | {d['write']['p99_us']:.0f} | {d['read']['p99_us']:.0f} |")
            out.append(f"  проблеми: {d['problems']}; X по прогонах {[round(x) for x in d['Xs']]}")

    text = "\n".join(out)
    open(f"{R}/tables.md", "w", encoding="utf-8").write(text)
    print(text)

    fig, axes = plt.subplots(1, 2, figsize=(10, 3.8))
    xs = range(1, n + 1)
    width = 0.4
    for ax, (label, vals_g, vals_rw) in zip(axes, (("Глобальний замок", G["per_thread_ops"], None), ("RWLock (fair)", RW["per_thread_ops"], None))):
        colors = ["#2a6f97" if i % 2 == 0 else "#e07a1f" for i in range(n)]
        ax.bar(xs, vals_g, color=colors)
        ax.set_title(label)
        ax.set_xlabel("Номер потоку (непарні — запис, парні — читання)")
        ax.set_ylabel("Операцій за D")
        ax.set_xticks(list(xs))
    plt.tight_layout()
    plt.savefig("report/img/per_thread.png", dpi=140)


if __name__ == "__main__":
    main()
