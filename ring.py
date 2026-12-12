from time import perf_counter_ns


class RingBuffer:
    def __init__(self, capacity):
        self.capacity = capacity
        self.slots = [None] * capacity
        self.head = 0
        self.count = 0
        self.seq = 0

    def append(self, event):
        seq = self.seq
        self.slots[self.head] = (seq, event)
        head = self.head + 1
        self.head = 0 if head == self.capacity else head
        self.seq = seq + 1
        if self.count < self.capacity:
            self.count += 1
        return seq

    def last(self, k):
        n = k if k < self.count else self.count
        slots = self.slots
        cap = self.capacity
        head = self.head
        return [slots[(head - 1 - j) % cap] for j in range(n)]

    def state(self):
        return (self.head, self.count, self.seq, tuple(self.slots))


class SyncRing:
    def __init__(self, capacity, lock):
        self.core = RingBuffer(capacity)
        self.lock = lock

    def append(self, event):
        lock = self.lock
        lock.acquire_write()
        try:
            return self.core.append(event)
        finally:
            lock.release_write()

    def last(self, k):
        lock = self.lock
        lock.acquire_read()
        try:
            return self.core.last(k)
        finally:
            lock.release_read()

    def append_timed(self, event):
        lock = self.lock
        t_call = perf_counter_ns()
        lock.acquire_write()
        t_acq = perf_counter_ns()
        try:
            self.core.append(event)
        finally:
            t_rel = perf_counter_ns()
            lock.release_write()
        return t_call, t_acq, t_rel, perf_counter_ns()

    def last_timed(self, k):
        lock = self.lock
        t_call = perf_counter_ns()
        lock.acquire_read()
        t_acq = perf_counter_ns()
        try:
            result = self.core.last(k)
        finally:
            t_rel = perf_counter_ns()
            lock.release_read()
        return result, t_call, t_acq, t_rel, perf_counter_ns()
