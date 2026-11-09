class ReceiveBuffer:

    def __init__(self, initial_seq, capacity=65535):
        self.rcv_nxt = initial_seq
        self.capacity = capacity
        self._ready = bytearray()
        self._ooo = {}

    @property
    def ack_number(self):
        return self.rcv_nxt

    @property
    def window(self):
        return max(0, self.capacity - len(self._ready))

    def on_segment(self, seq, payload):
        if not payload:
            return
        if seq < self.rcv_nxt:
            gap = self.rcv_nxt - seq
            if gap >= len(payload):
                return
            payload = payload[gap:]
            seq = self.rcv_nxt
        limit = self.rcv_nxt + self.window
        if seq >= limit:
            return
        if seq + len(payload) > limit:
            payload = payload[:limit - seq]
        if seq == self.rcv_nxt:
            self._ready += payload
            self.rcv_nxt += len(payload)
            self._drain_ooo()
        else:
            old = self._ooo.get(seq, b"")
            if len(payload) > len(old):
                self._ooo[seq] = payload

    def _drain_ooo(self):
        while True:
            keys = sorted(k for k in self._ooo if k <= self.rcv_nxt)
            if not keys:
                break
            for key in keys:
                data = self._ooo.pop(key)
                end = key + len(data)
                if end <= self.rcv_nxt:
                    continue
                new_part = data[self.rcv_nxt - key:]
                self._ready += new_part
                self.rcv_nxt += len(new_part)

    def read(self, max_bytes=-1):
        if max_bytes < 0:
            n = len(self._ready)
        else:
            n = min(max_bytes, len(self._ready))
        data = bytes(self._ready[:n])
        del self._ready[:n]
        return data
