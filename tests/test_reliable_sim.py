"""
Lossy-link simulation: TcpSender <-> ReceiveBuffer without real sockets.

Checks the "đạt khi" criterion of Người 1: even when data segments and
ACKs are dropped, the receiver gets every byte exactly once, in order.
"""
import heapq
import os
import random
import unittest

from streaprous_socket.tcp_receiver import ReceiveBuffer
from streaprous_socket.tcp_sender import TcpSender

ONE_WAY_DELAY = 0.05        # seconds, like `tc netem delay 50ms`
FIXED_CWND = 10 * 1460      # stand-in for congestion control (Người 3)


def run_transfer(data, loss, seed, capacity=65535, max_time=600.0):
    """Send `data` over a lossy link; return (received_bytes, stats)."""
    rng = random.Random(seed)
    isn = 2001
    sender = TcpSender(initial_seq_num=isn)
    receiver = ReceiveBuffer(initial_seq=isn, capacity=capacity)
    sender.write(data)

    events = []                 # heap of (time, order, kind, a, b)
    order = 0
    peer_rwnd = capacity
    received = bytearray()
    stats = {"sent": 0, "dropped": 0, "timeouts": 0, "fast_retx": 0}

    def transmit(now, kind, a, b):
        nonlocal order
        if kind == "data":
            stats["sent"] += 1
        if rng.random() < loss:
            stats["dropped"] += 1
            return
        order += 1
        heapq.heappush(events, (now + ONE_WAY_DELAY, order, kind, a, b))

    now = 0.0
    while not sender.all_acked:
        # 1. send whatever the window allows
        allowed = min(peer_rwnd, FIXED_CWND) - sender.bytes_in_flight
        for seq, payload in sender.next_segments(max(0, allowed), now):
            transmit(now, "data", seq, payload)

        # 2. next thing to happen: a packet arrival or the RTO timer
        next_event = events[0][0] if events else None
        deadline = sender.timer_deadline
        if deadline is not None and (next_event is None or deadline < next_event):
            now = deadline
            seg = sender.on_timeout(now)
            if seg:
                stats["timeouts"] += 1
                transmit(now, "data", *seg)
            continue
        if next_event is None:
            raise AssertionError("stalled: nothing in flight, no timer")

        now, _, kind, a, b = heapq.heappop(events)
        if now > max_time:
            raise AssertionError("transfer did not finish in time")

        if kind == "data":                       # arrives at receiver
            receiver.on_segment(a, b)
            received += receiver.read()          # app reads immediately
            transmit(now, "ack", receiver.ack_number, receiver.window)
        else:                                    # ACK arrives at sender
            peer_rwnd = b
            event, _ = sender.on_ack(a, b, False, now)
            if event == "fast_retransmit":
                stats["fast_retx"] += 1
                transmit(now, "data", sender.send_base,
                         sender.get_segment(sender.send_base))

    stats["time"] = round(now, 2)
    return bytes(received), stats


class TestReliableOverLossyLink(unittest.TestCase):

    def check(self, size, loss, seed):
        data = os.urandom(size)
        received, stats = run_transfer(data, loss, seed)
        print(f"\n  size={size} loss={loss:.0%} seed={seed} -> {stats}")
        self.assertEqual(received, data)     # đủ, đúng thứ tự, không trùng

    def test_no_loss(self):
        self.check(200_000, 0.0, seed=1)

    def test_loss_10_percent(self):
        for seed in range(5):
            self.check(200_000, 0.10, seed)

    def test_loss_20_percent(self):
        for seed in range(5):
            self.check(100_000, 0.20, seed)

    def test_loss_30_percent(self):
        for seed in range(5):
            self.check(100_000, 0.30, seed)


if __name__ == "__main__":
    unittest.main()
