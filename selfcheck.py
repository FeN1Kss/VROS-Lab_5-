import threading
import time

from ring import RingBuffer, SyncRing
from rwlock import GlobalLock, RWLock


def check_ring():
    ring = RingBuffer(8)
    assert ring.last(16) == []
    for i in range(5):
        ring.append(("e", i))
    assert [s for s, _ in ring.last(16)] == [4, 3, 2, 1, 0]
    for i in range(5, 30):
        ring.append(("e", i))
    result = ring.last(16)
    assert len(result) == 8
    assert [s for s, _ in result] == list(range(29, 21, -1))
    assert [e[1] for _, e in result] == list(range(29, 21, -1))
    assert ring.count == 8 and ring.seq == 30


def check_reads_do_not_mutate():
    ring = RingBuffer(64)
    for i in range(100):
        ring.append(i)
    before = ring.state()
    for _ in range(1000):
        ring.last(16)
    assert ring.state() == before


def check_rwlock(policy):
    lock = RWLock(policy)
    state = {"readers": 0, "writers": 0, "max_readers": 0, "bad": 0}
    guard = threading.Lock()
    stop = time.perf_counter() + 1.0

    def reader():
        while time.perf_counter() < stop:
            lock.acquire_read()
            with guard:
                state["readers"] += 1
                state["max_readers"] = max(state["max_readers"], state["readers"])
                if state["writers"]:
                    state["bad"] += 1
            time.sleep(0.0005)
            with guard:
                state["readers"] -= 1
            lock.release_read()

    def writer():
        while time.perf_counter() < stop:
            lock.acquire_write()
            with guard:
                state["writers"] += 1
                if state["writers"] > 1 or state["readers"]:
                    state["bad"] += 1
            time.sleep(0.0005)
            with guard:
                state["writers"] -= 1
            lock.release_write()

    threads = [threading.Thread(target=reader) for _ in range(4)] + [threading.Thread(target=writer) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert state["bad"] == 0, (policy, state)
    assert state["max_readers"] > 1, (policy, state)


def check_sync_ring(lock):
    ring = SyncRing(256, lock)
    errors = []

    def writer(wid):
        for i in range(2000):
            ring.append((wid, i))

    def reader():
        for _ in range(2000):
            res = ring.last(16)
            seqs = [s for s, _ in res]
            if len(res) > 16 or any(a - b != 1 for a, b in zip(seqs, seqs[1:])):
                errors.append(seqs)

    threads = [threading.Thread(target=writer, args=(i,)) for i in range(3)] + [threading.Thread(target=reader) for _ in range(3)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    assert ring.core.seq == 6000


if __name__ == "__main__":
    check_ring()
    check_reads_do_not_mutate()
    for p in RWLock.POLICIES:
        check_rwlock(p)
        check_sync_ring(RWLock(p))
    check_sync_ring(GlobalLock())
    print("ok")
