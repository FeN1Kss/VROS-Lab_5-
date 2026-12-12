import subprocess
import sys

PY = sys.executable
RUNS = 3


def launch(name, *extra):
    cmd = [PY, "-X", "utf8", "bench.py", *extra, "--out", f"results/{name}.json"]
    print(" ".join(cmd), flush=True)
    subprocess.run(cmd, check=True, stdout=open(f"results/{name}.log", "w", encoding="utf-8"))


def main():
    for i in range(1, RUNS + 1):
        launch(f"global_run{i}", "--sync", "global")
        launch(f"rw_fair_run{i}", "--sync", "rw", "--policy", "fair")
        launch(f"x1_global_run{i}", "--sync", "global", "--mode", "x1")
        launch(f"x1_rw_fair_run{i}", "--sync", "rw", "--policy", "fair", "--mode", "x1")
    for policy in ("reader", "writer"):
        for i in range(1, RUNS + 1):
            launch(f"rw_{policy}_run{i}", "--sync", "rw", "--policy", policy)
    print("DONE", flush=True)


if __name__ == "__main__":
    main()
