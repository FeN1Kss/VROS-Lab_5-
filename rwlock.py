import threading
from collections import deque


class Entry:
    __slots__ = ("is_reader",)

    def __init__(self, is_reader):
        self.is_reader = is_reader


class GlobalLock:
    def __init__(self):
        self.mutex = threading.Lock()
        self.acquire_read = self.acquire_write = self.mutex.acquire
        self.release_read = self.release_write = self.mutex.release


class RWLock:
    POLICIES = ("fair", "reader", "writer")

    def __init__(self, policy="fair"):
        if policy not in self.POLICIES:
            raise ValueError(policy)
        self.policy = policy
        self.cond = threading.Condition(threading.Lock())
        self.readers = 0
        self.writer = False
        self.waiting_readers = 0
        self.waiting_writers = 0
        self.queue = deque()

    def reader_ok(self, entry):
        if self.writer:
            return False
        if self.policy == "reader":
            return True
        if self.policy == "writer":
            return self.waiting_writers == 0
        for other in self.queue:
            if other is entry:
                return True
            if not other.is_reader:
                return False
        return True

    def writer_ok(self, entry):
        if self.writer or self.readers:
            return False
        if self.policy == "reader":
            return self.waiting_readers == 0
        if self.policy == "writer":
            return True
        return self.queue[0] is entry

    def acquire_read(self):
        with self.cond:
            entry = Entry(True)
            self.queue.append(entry)
            self.waiting_readers += 1
            while not self.reader_ok(entry):
                self.cond.wait()
            self.waiting_readers -= 1
            self.queue.remove(entry)
            self.readers += 1

    def release_read(self):
        with self.cond:
            self.readers -= 1
            if self.readers == 0:
                self.cond.notify_all()

    def acquire_write(self):
        with self.cond:
            entry = Entry(False)
            self.queue.append(entry)
            self.waiting_writers += 1
            while not self.writer_ok(entry):
                self.cond.wait()
            self.waiting_writers -= 1
            self.queue.remove(entry)
            self.writer = True

    def release_write(self):
        with self.cond:
            self.writer = False
            self.cond.notify_all()
