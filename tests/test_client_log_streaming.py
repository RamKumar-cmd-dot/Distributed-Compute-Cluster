import socket
import struct
import subprocess
import time
import os
import sys
import threading

PROTO_MAGIC = 0x4F534E31
MSG_DISCOVERY_REQ = 100
MSG_DISCOVERY_RESP = 101
MSG_CLIENT_LOGIN_REQ = 200
MSG_CLIENT_LOGIN_RESP = 201
MSG_LOGS_REQ = 208
MSG_LOGS_DATA = 209
MSG_LOGS_EOF = 210
MSG_EVENT_PUSH = 219

STATUS_OK = 0
STATUS_ERR_NOT_FOUND = 2

def recv_full(sock, n):
    data = b""
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        if not chunk:
            break
        data += chunk
    return data

def discovery_responder_thread(udp_sock, tcp_port, stop_evt):
    resp_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_DISCOVERY_RESP, STATUS_OK, 64 + 4)
    ip_field = b"127.0.0.1" + b"\x00" * (64 - len("127.0.0.1"))
    port_field = struct.pack("!i", tcp_port)
    resp_pkt = resp_hdr + ip_field + port_field
    while not stop_evt.is_set():
        try:
            data, addr = udp_sock.recvfrom(1024)
            if len(data) >= 12:
                magic, msg_type, status, plen = struct.unpack("!IHHI", data[:12])
                if magic == PROTO_MAGIC and msg_type == MSG_DISCOVERY_REQ:
                    udp_sock.sendto(resp_pkt, addr)
        except socket.timeout:
            continue
        except Exception:
            break

def test_logs_streaming_and_buffering():
    tcp_port = 18595
    udp_port = 19990

    # 1. UDP discovery
    udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    udp_sock.bind(('0.0.0.0', udp_port))
    udp_sock.settimeout(0.5)

    stop_disc = threading.Event()
    disc_th = threading.Thread(target=discovery_responder_thread, args=(udp_sock, tcp_port, stop_disc))
    disc_th.daemon = True
    disc_th.start()

    # 2. TCP Server
    tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    tcp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    tcp_sock.bind(('127.0.0.1', tcp_port))
    tcp_sock.listen(5)
    tcp_sock.settimeout(5.0)

    print("[TEST STREAMING] 1. Testing live streaming follow mode (logs <id> -f)...")

    # Start Client 1
    c1_proc = subprocess.Popen(
        ['./client', '-discovery-port', str(udp_port), '-user', 'stream_user1'],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )

    c1_conn, _ = tcp_sock.accept()
    l_data = recv_full(c1_conn, 12 + 32)
    magic, msg_type, status, plen = struct.unpack("!IHHI", l_data[:12])
    assert magic == PROTO_MAGIC and msg_type == MSG_CLIENT_LOGIN_REQ

    resp_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_CLIENT_LOGIN_RESP, STATUS_OK, 128)
    resp_pay = b"Welcome stream_user1" + b"\x00" * (128 - len("Welcome stream_user1"))
    c1_conn.sendall(resp_hdr + resp_pay)

    # Start Client 2 (concurrent follower)
    c2_proc = subprocess.Popen(
        ['./client', '-discovery-port', str(udp_port), '-user', 'stream_user2'],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )

    c2_conn, _ = tcp_sock.accept()
    l_data2 = recv_full(c2_conn, 12 + 32)
    resp_pay2 = b"Welcome stream_user2" + b"\x00" * (128 - len("Welcome stream_user2"))
    c2_conn.sendall(resp_hdr + resp_pay2)

    time.sleep(0.3)

    # Client 1 issues "logs 7 -f"
    c1_proc.stdin.write("logs 7 -f\n")
    c1_proc.stdin.flush()

    req_hdr1 = recv_full(c1_conn, 12)
    magic, msg_type, status, plen = struct.unpack("!IHHI", req_hdr1)
    assert msg_type == MSG_LOGS_REQ
    req_pay1 = recv_full(c1_conn, plen)
    job_id1, follow1 = struct.unpack("!I?", req_pay1[:5])
    assert job_id1 == 7
    assert follow1 is True, "Follow flag should be True"

    # Client 2 issues "logs -f 7" (order test)
    c2_proc.stdin.write("logs -f 7\n")
    c2_proc.stdin.flush()

    req_hdr2 = recv_full(c2_conn, 12)
    magic, msg_type, status, plen = struct.unpack("!IHHI", req_hdr2)
    assert msg_type == MSG_LOGS_REQ
    req_pay2 = recv_full(c2_conn, plen)
    job_id2, follow2 = struct.unpack("!I?", req_pay2[:5])
    assert job_id2 == 7
    assert follow2 is True

    # 1. Send initial buffered logs to both
    initial_log = b"[Job 7] Initializing environment...\n"
    data_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_LOGS_DATA, STATUS_OK, len(initial_log))
    c1_conn.sendall(data_hdr + initial_log)
    c2_conn.sendall(data_hdr + initial_log)
    time.sleep(0.3)

    # 2. Simulate streaming chunk 1 arriving live from worker
    chunk1 = b"[Job 7] Step 1: Processing dataset partition A (50%)...\n"
    data_hdr1 = struct.pack("!IHHI", PROTO_MAGIC, MSG_LOGS_DATA, STATUS_OK, len(chunk1))
    c1_conn.sendall(data_hdr1 + chunk1)
    c2_conn.sendall(data_hdr1 + chunk1)
    time.sleep(0.3)

    # 3. Simulate streaming chunk 2 arriving live from worker
    chunk2 = b"[Job 7] Step 2: Processing dataset partition B (100%)...\n"
    data_hdr2 = struct.pack("!IHHI", PROTO_MAGIC, MSG_LOGS_DATA, STATUS_OK, len(chunk2))
    c1_conn.sendall(data_hdr2 + chunk2)
    c2_conn.sendall(data_hdr2 + chunk2)
    time.sleep(0.3)

    # 4. Job finishes: Send MSG_LOGS_EOF
    eof_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_LOGS_EOF, STATUS_OK, 0)
    c1_conn.sendall(eof_hdr)
    c2_conn.sendall(eof_hdr)
    time.sleep(0.3)

    print("[TEST STREAMING] 2. Verifying client prompt returns after streaming EOF...")
    c1_proc.stdin.write("exit\n")
    c1_proc.stdin.flush()
    c2_proc.stdin.write("exit\n")
    c2_proc.stdin.flush()

    c1_out, c1_err = c1_proc.communicate(timeout=3)
    c2_out, c2_err = c2_proc.communicate(timeout=3)

    print("----- CLIENT 1 STREAM OUTPUT -----")
    print(c1_out)
    print("----- CLIENT 2 STREAM OUTPUT -----")
    print(c2_out)

    # Both clients received initial log and live chunks
    for out in [c1_out, c2_out]:
        assert "[Job 7] Initializing environment..." in out
        assert "[Job 7] Step 1: Processing dataset partition A (50%)..." in out
        assert "[Job 7] Step 2: Processing dataset partition B (100%)..." in out
        assert "[Client] Goodbye." in out

    c1_conn.close()
    c2_conn.close()
    stop_disc.set()
    tcp_sock.close()
    udp_sock.close()

    print("[TEST STREAMING] Live logs -f streaming test PASSED successfully!")

if __name__ == '__main__':
    test_logs_streaming_and_buffering()
