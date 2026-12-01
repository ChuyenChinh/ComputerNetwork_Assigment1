"""End-to-end check of the chat app over the raw-socket TCP stack (no root).

Each HTTP request uses a NEW simulated TCP connection: handshake -> request
-> response (cumulative ACKs) -> FIN, exactly like a browser fetch().
Run from the repo root:  python3 tests/chat_flow_sim.py
"""
import json, os, queue, socket, struct, sys, threading, time

sys.path.insert(0, os.getcwd())
import streaprous_socket.streaprous_raw_connection as rc
from streaprous_socket.streaprous_packet_dispatcher import get_packet_queue, _SYN_KEY
from daemon.backend import handle_client_raw
from apps.chatapp import app

SERVER_IP, CLIENT_IP, PORT = "10.0.0.1", "10.0.0.2", 9000
to_client = queue.Queue()


class FakeSock:
    def settimeout(self, t): pass
    def recvfrom(self, n):
        time.sleep(0.2); raise socket.timeout()
    def sendto(self, pkt, addr):
        to_client.put(bytes(pkt)); return len(pkt)


def client_pkt(cport, seq, ack, flags, payload=b""):
    hdr = struct.pack("!HHLLBBHHH", cport, PORT, seq, ack, 5 << 4, flags, 65535, 0, 0)
    pseudo = struct.pack("!4s4sBBH", socket.inet_aton(CLIENT_IP), socket.inet_aton(SERVER_IP),
                         0, socket.IPPROTO_TCP, len(hdr) + len(payload))
    cs = rc.checksum(pseudo + hdr + payload)
    hdr = struct.pack("!HHLLBBHHH", cport, PORT, seq, ack, 5 << 4, flags, 65535, cs, 0)
    return rc.build_ip_header(CLIENT_IP, SERVER_IP, socket.IPPROTO_TCP, len(hdr) + len(payload)) + hdr + payload


def parse(pkt):
    t = pkt[(pkt[0] & 0x0F) * 4:]
    sp, dp, seq, ack, off, fl, win, _, _ = struct.unpack("!HHLLBBHHH", t[:20])
    return seq, fl, t[(off >> 4) * 4:]


S = FakeSock()


def server_loop():
    while True:
        info = rc.accept(S, SERVER_IP, PORT)
        threading.Thread(target=rc.recv_worker, args=(S, info), daemon=True).start()
        threading.Thread(target=handle_client_raw, args=(S, info, app.routes), daemon=True).start()


def http(cport, raw_request, split=False):
    """One TCP connection carrying one HTTP request. Returns the response bytes."""
    conn_q = get_packet_queue((CLIENT_IP, cport))
    get_packet_queue(_SYN_KEY).put((client_pkt(cport, 1000, 0, 0x02), None))
    seq, fl, _ = parse(to_client.get(timeout=5))
    assert fl & 0x12 == 0x12, "no SYN-ACK"
    rcv_nxt = seq + 1
    conn_q.put((client_pkt(cport, 1001, rcv_nxt, 0x10), None))
    time.sleep(0.1)
    # send the request, optionally split into two segments (header / body)
    parts = [raw_request] if not split else [raw_request[:40], raw_request[40:]]
    c_seq = 1001
    for p in parts:
        conn_q.put((client_pkt(cport, c_seq, rcv_nxt, 0x18, p), None))
        c_seq += len(p)
        time.sleep(0.05)
    body, ooo = bytearray(), {}
    deadline = time.time() + 20
    while time.time() < deadline:
        try:
            pkt = to_client.get(timeout=1)
        except queue.Empty:
            continue
        seq, fl, data = parse(pkt)
        if data and seq == rcv_nxt:
            body += data; rcv_nxt += len(data)
            conn_q.put((client_pkt(cport, c_seq, rcv_nxt, 0x10), None))
        if fl & 0x01:
            conn_q.put((client_pkt(cport, c_seq, rcv_nxt + 1, 0x11), None))
            break
    return bytes(body)


def post(cport, path, obj, split=False):
    body = json.dumps(obj, ensure_ascii=False).encode()
    req = ("POST {} HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n"
           "Content-Length: {}\r\n\r\n").format(path, len(body)).encode() + body
    return http(cport, req, split)


def get(cport, path):
    return http(cport, "GET {} HTTP/1.1\r\nHost: x\r\n\r\n".format(path).encode())


def split_resp(resp):
    head, _, body = resp.partition(b"\r\n\r\n")
    return head.split(b"\r\n")[0].decode(), body


if __name__ == "__main__":
    import io, contextlib
    threading.Thread(target=server_loop, daemon=True).start()
    log = io.StringIO()
    results = []
    with contextlib.redirect_stdout(log):
        results.append(("GET /chat.html", split_resp(get(51001, "/chat.html"))))
        results.append(("GET /css/chat.css", split_resp(get(51002, "/css/chat.css"))))
        results.append(("POST send (An)", split_resp(post(51003, "/chat/send", {"user": "An", "text": "Xin chào cả nhóm"}))))
        results.append(("POST send (Bình, split segments)", split_resp(post(51004, "/chat/send", {"user": "Bình", "text": "Chào An!"}, split=True))))
        results.append(("POST messages since=0", split_resp(post(51005, "/chat/messages", {"since": 0}))))
        results.append(("POST messages since=1", split_resp(post(51006, "/chat/messages", {"since": 1}))))
        results.append(("POST send invalid", split_resp(post(51007, "/chat/send", {"user": "", "text": "x"}))))
    for name, (status, body) in results:
        shown = body[:120] if not name.startswith("GET") else ("%d bytes" % len(body)).encode()
        print("%-34s %-20s %s" % (name, status, shown.decode("utf-8", "replace")))
