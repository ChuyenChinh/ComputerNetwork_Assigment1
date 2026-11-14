"""Check HttpAdapter.handle_client_raw without raw sockets by faking the network calls."""
from collections import namedtuple

import daemon.httpadapter as ha

ConnInfo = namedtuple("ConnInfo", "client_ip client_port")
CONN = ConnInfo("192.168.56.20", 50000)


def run(chunks):
    """Feed the request as a list of byte chunks; return what the server sent."""
    chunks = list(chunks)
    sent = []
    ha.run_conn_recv = lambda s, ci: chunks.pop(0) if chunks else b""
    ha.run_conn_send = lambda s, ci, data: sent.append(data) or len(data)
    ha.close_connection = lambda s, ci: sent.append(b"<FIN>")
    ha.HttpAdapter(None, None, None, None, {}).handle_client_raw(None, CONN, {})
    return sent


# Request split across 2 segments -> one 200 response, then FIN.
sent = run([b"GET /index.html HTTP/1.1\r\nHo", b"st: a\r\n\r\n"])
assert sent[0].startswith(b"HTTP/1.1 200 OK"), sent[0][:60]
assert b"Content-Length:" in sent[0] and sent[-1] == b"<FIN>" and len(sent) == 2

# Client closes before the request is complete -> no response, still FIN.
assert run([b"GET /index.html HTTP/1.1\r\n"]) == [b"<FIN>"]

# Garbage request line -> 400, then FIN.
sent = run([b"garbage\r\n\r\n"])
assert sent == [ha.BAD_REQUEST, b"<FIN>"], sent

# Oversized request -> 413, then FIN.
big = b"POST /x HTTP/1.1\r\nContent-Length: 2000000\r\n\r\n" + b"a" * (ha.MAX_REQUEST_BYTES + 1)
assert run([big]) == [ha.TOO_LARGE, b"<FIN>"]

print("all httpadapter tests passed")
