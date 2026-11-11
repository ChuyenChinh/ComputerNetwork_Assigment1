import socket
import struct
from collections import namedtuple

FIN = 0x01
SYN = 0x02
RST = 0x04
PSH = 0x08
ACK = 0x10

TCP_HEADER = struct.Struct("!HHLLBBHHH")
IP_HEADER = struct.Struct("!BBHHHBBH4s4s")
PSEUDO_HEADER = struct.Struct("!4s4sBBH")

Segment = namedtuple("Segment", [
    "src_ip", "dst_ip", "src_port", "dst_port",
    "seq", "ack", "flags", "window", "payload", "checksum_ok",
])

def checksum(data):
    if len(data)%2 == 1:
        data+= b"\x00"
    total = 0
    for i in range(0, len(data), 2):
        total += (data[i] << 8) + data[i + 1]
    while total >> 16:
        total = (total & 0xFFFF) + (total >> 16)
    return ~total & 0xFFFF
def _pseudo_header(src_ip, dst_ip, tcp_length):
    return PSEUDO_HEADER.pack(
        socket.inet_aton(src_ip), socket.inet_aton(dst_ip),
        0, socket.IPPROTO_TCP, tcp_length,
    )

def build_segment(src_ip, dst_ip, src_port, dst_port,
                  seq, ack, flags, window, payload=b""):
    window = max(0, min(window, 0xFFFF))
    
    offset = 5 << 4
    header = TCP_HEADER.pack(src_port, dst_port, seq & 0xFFFFFFFF,
                             ack & 0xFFFFFFFF, offset, flags, window, 0, 0)
    tcp_sum = checksum(_pseudo_header(src_ip, dst_ip, len(header) + len(payload))
                       + header + payload)
    header = TCP_HEADER.pack(src_port, dst_port, seq & 0xFFFFFFFF,
                             ack & 0xFFFFFFFF, offset, flags, window, tcp_sum, 0)
    total_length = IP_HEADER.size + len(header) + len(payload)
    ip_fields = [(4 << 4) | 5, 0, total_length, 0x1234, 0x4000, 64,
                 socket.IPPROTO_TCP, 0,
                 socket.inet_aton(src_ip), socket.inet_aton(dst_ip)]
    ip_fields[7] = checksum(IP_HEADER.pack(*ip_fields))
    return IP_HEADER.pack(*ip_fields) + header + payload


def parse_segment(packet):
    ihl = (packet[0] & 0x0F) * 4
    tcp = packet[ihl:]
    if len(tcp) < TCP_HEADER.size:
        return None
    src_port, dst_port, seq, ack, offset, flags, window, _, _ = \
        TCP_HEADER.unpack(tcp[:TCP_HEADER.size])
    header_length = (offset >> 4) * 4
    src_ip = socket.inet_ntoa(packet[12:16])
    dst_ip = socket.inet_ntoa(packet[16:20])
    ok = checksum(_pseudo_header(src_ip, dst_ip, len(tcp)) + tcp) == 0
    return Segment(src_ip, dst_ip, src_port, dst_port, seq, ack,
                   flags, window, bytes(tcp[header_length:]), ok)
