from .tcp_config import INIT_RTO, MIN_RTO, MAX_RTO, MSS, DUPACK_THRESHOLD

ALPHA = 1 / 8
BETA = 1 / 4


class RttEstimator:

    def __init__(self):
        self.estimated_rtt = None
        self.dev_rtt = None
        self.timeout_interval = INIT_RTO

    def update(self, sample_rtt):
        if self.estimated_rtt is None:
            self.estimated_rtt = sample_rtt
            self.dev_rtt = sample_rtt / 2
        else:
            self.dev_rtt = ((1 - BETA) * self.dev_rtt
                            + BETA * abs(sample_rtt - self.estimated_rtt)) # recaculaate the gap 
            self.estimated_rtt = ((1 - ALPHA) * self.estimated_rtt
                                  + ALPHA * sample_rtt)
        self._recompute()

    def reset_backoff(self):
        if self.estimated_rtt is None:
            self.timeout_interval = INIT_RTO
        else:
            self._recompute()

    def double_timeout(self):
        self.timeout_interval = min(self.timeout_interval * 2, MAX_RTO)

    def _recompute(self):
        timeout = self.estimated_rtt + 4 * self.dev_rtt
        self.timeout_interval = max(MIN_RTO, min(timeout, MAX_RTO))


class TcpSender:

    def __init__(self, initial_seq_num, mss=MSS):
        self.send_base = initial_seq_num
        self.next_seq_num = initial_seq_num
        self.mss = mss
        self.rtt = RttEstimator()
        self.send_buffer = bytearray()
        self.rtt_probe = None
        self.timer_deadline = None
        self.dup_ack_count = 0
        self.last_peer_rwnd = None

    @property
    def bytes_in_flight(self):
        return self.next_seq_num - self.send_base

    @property
    def all_acked(self):
        return len(self.send_buffer) == 0

    def write(self, data):
        self.send_buffer += data

    def next_segments(self, allowed_bytes, now):
        segments = []
        while allowed_bytes > 0:
            start = self.next_seq_num - self.send_base
            unsent = len(self.send_buffer) - start
            size = min(self.mss, allowed_bytes, unsent)
            if size <= 0:
                break
            payload = bytes(self.send_buffer[start:start + size])
            segments.append((self.next_seq_num, payload))
            if self.rtt_probe is None:
                self.rtt_probe = (self.next_seq_num + size, now)
            self.next_seq_num += size
            allowed_bytes -= size
        if segments:
            self._start_timer_if_stopped(now)
        return segments

    def get_segment(self, seq):
        start = seq - self.send_base
        return bytes(self.send_buffer[start:start + self.mss])

    def time_until_timeout(self, now):
        if self.timer_deadline is None:
            return None
        return max(0.0, self.timer_deadline - now)

    def on_ack(self, ack_num, peer_rwnd, carries_data, now):
        if ack_num < self.send_base or ack_num > self.next_seq_num:
            return ("ignore", 0)
        if ack_num > self.send_base:
            acked = self._on_new_ack(ack_num, now)
            self.last_peer_rwnd = peer_rwnd
            return ("new_ack", acked)
        return self._on_dup_ack(peer_rwnd, carries_data)

    def on_timeout(self, now):
        if self.bytes_in_flight == 0:
            self.timer_deadline = None
            return None
        self.rtt.double_timeout()
        self.rtt_probe = None
        self.dup_ack_count = 0
        self.timer_deadline = now + self.rtt.timeout_interval
        return (self.send_base, self.get_segment(self.send_base))

    def _on_new_ack(self, ack_num, now):
        acked = ack_num - self.send_base
        del self.send_buffer[:acked]
        self.send_base = ack_num
        self._take_rtt_sample(ack_num, now)
        self.rtt.reset_backoff()
        self.dup_ack_count = 0
        self._restart_timer(now)
        return acked

    def _on_dup_ack(self, peer_rwnd, carries_data):
        is_valid_dup = (
            not carries_data
            and self.bytes_in_flight > 0
            and peer_rwnd == self.last_peer_rwnd
        )
        self.last_peer_rwnd = peer_rwnd
        if not is_valid_dup:
            return ("ignore", 0)
        self.dup_ack_count += 1
        if self.dup_ack_count == DUPACK_THRESHOLD:
            self.rtt_probe = None
            return ("fast_retransmit", 0)
        return ("dup_ack", 0)

    def _take_rtt_sample(self, ack_num, now):
        if self.rtt_probe is None:
            return
        probe_end, sent_at = self.rtt_probe
        if ack_num >= probe_end:
            self.rtt.update(now - sent_at)
            self.rtt_probe = None

    def _start_timer_if_stopped(self, now):
        if self.timer_deadline is None:
            self.timer_deadline = now + self.rtt.timeout_interval

    def _restart_timer(self, now):
        if self.bytes_in_flight > 0:
            self.timer_deadline = now + self.rtt.timeout_interval
        else:
            self.timer_deadline = None
