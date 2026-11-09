"""
streaprous_socket.congestion_control
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

TCP Reno congestion control (Kurose & Ross, slide 3-127).

This module only computes the congestion window. It never touches a socket:
the sender (run_conn_send) asks ``cwnd`` before sending and reports ACK /
timeout events back here.

Usage::

    >>> cc = CongestionControl(mss=1460)
    >>> available = max(0, min(peer_rwnd, cc.cwnd) - (snd_nxt - snd_una))
    >>> cc.on_new_ack()            # an ACK moved snd_una forward
    >>> if cc.on_dup_ack():        # True exactly on the 3rd duplicate ACK
    ...     retransmit_oldest()    # fast retransmit (done by the sender)
    >>> cc.on_timeout()            # sender retransmits the oldest segment
"""

SLOW_START = "slow_start"
CONGESTION_AVOIDANCE = "congestion_avoidance"
FAST_RECOVERY = "fast_recovery"

#python streaprous_socket/congestion_control.py


class CongestionControl:
    """TCP Reno congestion window. All sizes are in bytes."""

    def __init__(self, mss=1460, initial_ssthresh=65535):
        """
        :param mss (int): maximum segment size in bytes.
        :param initial_ssthresh (int): starting slow-start threshold (64 KB).
        """
        self.mss = mss
        self.cwnd = mss
        self.ssthresh = initial_ssthresh
        self.dup_ack_count = 0
        self.state = SLOW_START

    def on_new_ack(self):
        """
        Handle an ACK that acknowledges new data (snd_una moved forward).

        slow start           : cwnd += MSS; switch to congestion avoidance
                               when cwnd >= ssthresh
        congestion avoidance : cwnd += MSS * MSS // cwnd   (at least 1 byte)
        fast recovery        : cwnd = ssthresh; switch to congestion avoidance
        In every state       : dup_ack_count = 0
        """
        if self.state == SLOW_START:
            self.cwnd += self.mss
            self.dup_ack_count = 0
            if self.cwnd >= self.ssthresh:
                self.state = CONGESTION_AVOIDANCE
        elif self.state == CONGESTION_AVOIDANCE:
            self.cwnd += self.mss * self.mss // self.cwnd
            self.dup_ack_count = 0
        else :
            self.cwnd = self.ssthresh
            self.dup_ack_count = 0
            self.state = CONGESTION_AVOIDANCE

    def on_dup_ack(self):
        """
        Handle a duplicate ACK (same ACK number as before, no new data acked).

        slow start / congestion avoidance:
            dup_ack_count += 1
            on the 3rd one: ssthresh = cwnd // 2, cwnd = ssthresh + 3 * MSS,
                            switch to fast recovery, return True
        fast recovery:
            cwnd += MSS

        :rtype bool: True exactly when the sender must fast-retransmit now.
        """
        if self.state == SLOW_START or self.state == CONGESTION_AVOIDANCE:
            self.dup_ack_count += 1
            if self.dup_ack_count == 3:
                self.ssthresh = self.cwnd // 2
                self.cwnd = self.ssthresh + 3 * self.mss
                self.state = FAST_RECOVERY
                return True
        else:
            self.cwnd += self.mss

        return False

    def on_timeout(self):
        """
        Handle a retransmission timeout (any state).

        ssthresh = cwnd // 2, cwnd = 1 MSS, dup_ack_count = 0,
        switch to slow start. The sender retransmits the oldest segment.
        """
        self.ssthresh = self.cwnd // 2
        self.cwnd = self.mss
        self.dup_ack_count = 0
        self.state = SLOW_START

    def __repr__(self):
        return "<CongestionControl state={} cwnd={} ssthresh={} dup={}>".format(
            self.state, self.cwnd, self.ssthresh, self.dup_ack_count)


if __name__ == "__main__":
    # Self-check with MSS = 1000 so the numbers are easy to verify by hand.
    cc = CongestionControl(mss=1000)
    assert (cc.cwnd, cc.state) == (1000, SLOW_START), cc                  # 1

    for _ in range(3):
        cc.on_new_ack()
    assert cc.cwnd == 4000, cc                                            # 2

    cc.ssthresh = 4000
    cc.on_new_ack()
    assert (cc.cwnd, cc.state) == (5000, CONGESTION_AVOIDANCE), cc        # 3

    cc.on_new_ack()
    assert cc.cwnd == 5200, cc                     # 5000 + 1000*1000//5000  # 4

    assert cc.on_dup_ack() is False
    assert cc.on_dup_ack() is False
    assert cc.on_dup_ack() is True                 # 3rd dup -> fast retransmit
    assert (cc.ssthresh, cc.cwnd, cc.state) == (2600, 5600, FAST_RECOVERY), cc  # 5

    cc.on_dup_ack()
    assert cc.cwnd == 6600, cc                                            # 6

    cc.on_new_ack()
    assert (cc.cwnd, cc.state) == (2600, CONGESTION_AVOIDANCE), cc        # 7

    cc.on_timeout()
    assert (cc.ssthresh, cc.cwnd, cc.state) == (1300, 1000, SLOW_START), cc  # 8

    assert isinstance(cc.cwnd, int) and isinstance(cc.ssthresh, int), cc # 9

    print("all 8 tests passed:", cc)
