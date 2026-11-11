import queue
import time

from .tcp_config import MSS
from .tcp_receiver import ReceiveBuffer
from .tcp_segment import ACK, FIN, PSH, RST, build_segment, parse_segment
from .tcp_sender import TcpSender

ZERO_WINDOW_PROBE_INTERVAL = 0.5
MAX_IDLE_WAIT = 1.0
TIME_WAIT_DURATION = 4.0
MAX_FIN_RETRIES = 8


class UnlimitedWindow:

    cwnd = 1 << 30

    def on_new_ack(self):
        pass

    def on_dup_ack(self):
        return False

    def on_timeout(self):
        pass


class Connection:

    def __init__(self, local_ip, local_port, remote_ip, remote_port,
                 send_seq, recv_seq, send_raw, packet_queue=None,
                 congestion=None, capacity=65535, peer_rwnd=65535,
                 clock=time.monotonic):
        self.local_ip = local_ip
        self.local_port = local_port
        self.remote_ip = remote_ip
        self.remote_port = remote_port
        self.sender = TcpSender(send_seq)
        self.receiver = ReceiveBuffer(recv_seq, capacity)
        self.cc = congestion if congestion is not None else UnlimitedWindow()
        self.peer_rwnd = peer_rwnd
        self.send_raw = send_raw
        self.packet_queue = packet_queue
        self.clock = clock
        self.state = "ESTABLISHED"
        self.close_requested = False
        self.fin_seq = None
        self.fin_acked = False
        self.fin_deadline = None
        self.fin_retries = 0
        self.fin_interval = None
        self.peer_fin_seq = None
        self.peer_fin_received = False
        self.probe_deadline = None
        self.active_close = False
        self.time_wait_deadline = None
        self.stats = {"segments_sent": 0, "retransmits": 0, "timeouts": 0,
                      "fast_retransmits": 0, "probes": 0, "bad_checksum": 0}

    @property
    def ack_to_send(self):
        return self.receiver.ack_number + (1 if self.peer_fin_received else 0)

    @property
    def closed(self):
        return self.state == "CLOSED"

    def write(self, data):
        self.sender.write(data)

    def read(self, max_bytes=-1):
        window_before = self.receiver.window
        data = self.receiver.read(max_bytes)
        if data and window_before < MSS <= self.receiver.window:
            self._send_ack()
        return data

    def close(self):
        self.close_requested = True

    def handle_packet(self, packet, now):
        seg = parse_segment(packet)
        if seg is None:
            return
        if not seg.checksum_ok:
            self.stats["bad_checksum"] += 1
            return
        if seg.flags & RST:
            self.state = "CLOSED"
            return
        if seg.flags & ACK:
            self._handle_ack(seg, now)
        if seg.payload or seg.flags & FIN:
            self._handle_data(seg)

    def handle_timers(self, now):
        if self.state == "TIME_WAIT" and now >= self.time_wait_deadline:
            self.state = "CLOSED"
            return
        deadline = self.sender.timer_deadline
        if deadline is not None and now >= deadline:
            retransmit = self.sender.on_timeout(now)
            if retransmit is not None:
                self.stats["timeouts"] += 1
                self.cc.on_timeout()
                self._send_data(*retransmit, retransmission=True)
        if (self.fin_seq is not None and not self.fin_acked
                and self.fin_deadline is not None and now >= self.fin_deadline):
            if self.fin_retries >= MAX_FIN_RETRIES:
                self.state = "CLOSED"
                return
            self.fin_retries += 1
            self.fin_interval = min(self.fin_interval * 2, 60.0)
            self._send_fin(now)

    def pump(self, now):
        allowed = min(self.peer_rwnd, self.cc.cwnd) - self.sender.bytes_in_flight
        for seq, payload in self.sender.next_segments(max(0, allowed), now):
            self._send_data(seq, payload)
        self._maybe_probe(now)
        self._maybe_send_fin(now)
        self._maybe_finish(now)

    def next_wakeup(self, now):
        candidates = [self.sender.timer_deadline, self.fin_deadline,
                      self.probe_deadline, self.time_wait_deadline]
        times = [t for t in candidates if t is not None]
        if not times:
            return MAX_IDLE_WAIT
        return max(0.0, min(min(times) - now, MAX_IDLE_WAIT))

    def run(self, stop_when=None):
        while not self.closed:
            if stop_when is not None and stop_when():
                return
            now = self.clock()
            try:
                item = self.packet_queue.get(timeout=self.next_wakeup(now))
            except queue.Empty:
                item = None
            now = self.clock()
            if item is not None:
                packet = item[0] if isinstance(item, tuple) else item
                self.handle_packet(packet, now)
            self.handle_timers(now)
            self.pump(now)

    def _handle_ack(self, seg, now):
        ack = seg.ack
        if self.fin_seq is not None and ack == self.fin_seq + 1:
            self.fin_acked = True
            self.fin_deadline = None
            ack = self.fin_seq
        if ack >= self.sender.send_base:
            self.peer_rwnd = seg.window
        event, _ = self.sender.on_ack(ack, seg.window, bool(seg.payload), now)
        if event == "new_ack":
            self.cc.on_new_ack()
        elif event == "dup_ack":
            self.cc.on_dup_ack()
        elif event == "fast_retransmit":
            self.cc.on_dup_ack()
            self.stats["fast_retransmits"] += 1
            base = self.sender.send_base
            self._send_data(base, self.sender.get_segment(base),
                            retransmission=True)
        if self.peer_rwnd > 0:
            self.probe_deadline = None

    def _handle_data(self, seg):
        self.receiver.on_segment(seg.seq, seg.payload)
        if seg.flags & FIN:
            self.peer_fin_seq = seg.seq + len(seg.payload)
        if (self.peer_fin_seq is not None and not self.peer_fin_received
                and self.receiver.ack_number == self.peer_fin_seq):
            self.peer_fin_received = True
        self._send_ack()

    def _maybe_probe(self, now):
        unsent = len(self.sender.send_buffer) - self.sender.bytes_in_flight
        if self.peer_rwnd > 0 or self.sender.bytes_in_flight > 0 or unsent <= 0:
            self.probe_deadline = None
            return
        if self.probe_deadline is None:
            self.probe_deadline = now + ZERO_WINDOW_PROBE_INTERVAL
            return
        if now >= self.probe_deadline:
            for seq, payload in self.sender.next_segments(1, now):
                self.stats["probes"] += 1
                self._send_data(seq, payload)
            self.probe_deadline = None

    def _maybe_send_fin(self, now):
        if (self.close_requested and self.fin_seq is None
                and self.sender.all_acked):
            self.fin_seq = self.sender.next_seq_num
            self.active_close = not self.peer_fin_received
            self.fin_interval = self.sender.rtt.timeout_interval
            self._send_fin(now)

    def _maybe_finish(self, now):
        if self.state != "ESTABLISHED":
            return
        if self.fin_acked and self.peer_fin_received:
            if self.active_close:
                self.state = "TIME_WAIT"
                self.time_wait_deadline = now + TIME_WAIT_DURATION
            else:
                self.state = "CLOSED"

    def _send_fin(self, now):
        self._emit(self.fin_seq, FIN | ACK, b"")
        self.fin_deadline = now + self.fin_interval

    def _send_data(self, seq, payload, retransmission=False):
        if retransmission:
            self.stats["retransmits"] += 1
        self.stats["segments_sent"] += 1
        self._emit(seq, PSH | ACK, payload)

    def _send_ack(self):
        seq = self.fin_seq + 1 if self.fin_seq is not None else self.sender.next_seq_num
        self._emit(seq, ACK, b"")

    def _emit(self, seq, flags, payload):
        packet = build_segment(self.local_ip, self.remote_ip,
                               self.local_port, self.remote_port,
                               seq, self.ack_to_send, flags,
                               self.receiver.window, payload)
        self.send_raw(packet)
