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
STATUS_ERR_QUEUE_FULL = 1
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

def test_logs_and_same_name_and_reconnect():
    tcp_port = 18395
    udp_port = 19991

    # 1. UDP discovery socket
    udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    udp_sock.bind(('0.0.0.0', udp_port))
    udp_sock.settimeout(0.5)

    stop_disc = threading.Event()
    disc_th = threading.Thread(target=discovery_responder_thread, args=(udp_sock, tcp_port, stop_disc))
    disc_th.daemon = True
    disc_th.start()

    # 2. TCP Server socket
    tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    tcp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    tcp_sock.bind(('127.0.0.1', tcp_port))
    tcp_sock.listen(5)
    tcp_sock.settimeout(5.0)

    print("[TEST LOGS/RECONNECT] Testing Same-Name Clients (kg & kg)...")

    # Start Client 1 with user 'kg'
    c1_proc = subprocess.Popen(
        ['./client', '-discovery-port', str(udp_port), '-user', 'kg'],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )

    # Client 1 TCP Accept & Login
    c1_conn, _ = tcp_sock.accept()
    l_data = recv_full(c1_conn, 12 + 32)
    magic, msg_type, status, plen = struct.unpack("!IHHI", l_data[:12])
    assert magic == PROTO_MAGIC and msg_type == MSG_CLIENT_LOGIN_REQ
    c1_user = l_data[12:12+plen].decode('ascii').strip('\x00')
    assert c1_user == 'kg', f"Expected kg, got {c1_user}"

    # Accept Client 1
    resp_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_CLIENT_LOGIN_RESP, STATUS_OK, 128)
    resp_pay1 = b"Welcome kg (1)" + b"\x00" * (128 - len("Welcome kg (1)"))
    c1_conn.sendall(resp_hdr + resp_pay1)

    # Start Client 2 with the same username 'kg'
    c2_proc = subprocess.Popen(
        ['./client', '-discovery-port', str(udp_port), '-user', 'kg'],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )

    # Client 2 TCP Accept & Login
    c2_conn, _ = tcp_sock.accept()
    l_data = recv_full(c2_conn, 12 + 32)
    magic, msg_type, status, plen = struct.unpack("!IHHI", l_data[:12])
    assert magic == PROTO_MAGIC and msg_type == MSG_CLIENT_LOGIN_REQ
    c2_user = l_data[12:12+plen].decode('ascii').strip('\x00')
    assert c2_user == 'kg', f"Expected second kg, got {c2_user}"

    # Accept Client 2 (Same-name client accepted concurrently)
    resp_pay2 = b"Welcome kg (2)" + b"\x00" * (128 - len("Welcome kg (2)"))
    c2_conn.sendall(resp_hdr + resp_pay2)

    time.sleep(0.3)

    print("[TEST LOGS/RECONNECT] Testing broadcast events to both same-name clients...")
    evt_text = b"[Event] Job 42 COMPLETED successfully.\x00"
    evt_pay = struct.pack("!I256s", 42, evt_text + b"\x00" * (256 - len(evt_text)))
    evt_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_EVENT_PUSH, STATUS_OK, len(evt_pay))

    # Broadcast to both connections of user 'kg'
    c1_conn.sendall(evt_hdr + evt_pay)
    c2_conn.sendall(evt_hdr + evt_pay)

    time.sleep(0.3)

    print("[TEST LOGS/RECONNECT] Testing logs command on Client 1 (job exists)...")
    c1_proc.stdin.write("logs 42\n")
    c1_proc.stdin.flush()

    # Read MSG_LOGS_REQ on c1_conn
    req_hdr = recv_full(c1_conn, 12)
    magic, msg_type, status, plen = struct.unpack("!IHHI", req_hdr)
    assert msg_type == MSG_LOGS_REQ, f"Expected MSG_LOGS_REQ, got {msg_type}"
    req_pay = recv_full(c1_conn, plen)
    job_id, follow = struct.unpack("!I?", req_pay[:5])
    assert job_id == 42
    assert follow is False

    # Send log data chunk
    log_text = b"[Job 42] Iteration 1 done.\n[Job 42] Iteration 2 done.\n"
    chunk_pay = struct.pack("!II", 42, len(log_text)) + log_text
    chunk_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_LOGS_DATA, STATUS_OK, len(chunk_pay))
    c1_conn.sendall(chunk_hdr + chunk_pay)

    # Send MSG_LOGS_EOF
    eof_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_LOGS_EOF, STATUS_OK, 0)
    c1_conn.sendall(eof_hdr)

    time.sleep(0.3)

    print("[TEST LOGS/RECONNECT] Testing logs command on Client 1 (job not found)...")
    c1_proc.stdin.write("logs 999\n")
    c1_proc.stdin.flush()

    req_hdr = recv_full(c1_conn, 12)
    magic, msg_type, status, plen = struct.unpack("!IHHI", req_hdr)
    assert msg_type == MSG_LOGS_REQ
    req_pay = recv_full(c1_conn, plen)
    job_id, follow = struct.unpack("!I?", req_pay[:5])
    assert job_id == 999

    # Send MSG_LOGS_EOF with STATUS_ERR_NOT_FOUND
    eof_not_found = struct.pack("!IHHI", PROTO_MAGIC, MSG_LOGS_EOF, STATUS_ERR_NOT_FOUND, 0)
    c1_conn.sendall(eof_not_found)

    time.sleep(0.3)

    print("[TEST LOGS/RECONNECT] Testing Auto-Reconnection of Client 1...")
    # Drop TCP connection of Client 1
    c1_conn.close()

    # Accept reconnected TCP connection
    c1_reconn, _ = tcp_sock.accept()
    l_data = recv_full(c1_reconn, 12 + 32)
    magic, msg_type, status, plen = struct.unpack("!IHHI", l_data[:12])
    assert magic == PROTO_MAGIC and msg_type == MSG_CLIENT_LOGIN_REQ
    reconn_user = l_data[12:12+plen].decode('ascii').strip('\x00')
    assert reconn_user == 'kg', f"Reconnected with wrong user: {reconn_user}"

    # Accept login
    c1_reconn.sendall(resp_hdr + resp_pay1)
    time.sleep(0.3)

    print("[TEST LOGS/RECONNECT] Closing clients...")
    c1_proc.stdin.write("quit\n")
    c1_proc.stdin.flush()
    c2_proc.stdin.write("quit\n")
    c2_proc.stdin.flush()

    c1_out, c1_err = c1_proc.communicate(timeout=3)
    c2_out, c2_err = c2_proc.communicate(timeout=3)

    print("----- CLIENT 1 OUTPUT -----")
    print(c1_out)
    print("----- CLIENT 2 OUTPUT -----")
    print(c2_out)

    # Assertions
    # Both clients saw the event
    assert "[Event] Job 42 COMPLETED successfully." in c1_out, "Client 1 missed event"
    assert "[Event] Job 42 COMPLETED successfully." in c2_out, "Client 2 missed event"

    # Client 1 saw log output
    assert "[Job 42] Iteration 1 done." in c1_out
    assert "[Job 42] Iteration 2 done." in c1_out

    # Client 1 saw logs not found
    assert "[Job 999] Logs not found." in c1_out

    # Client 1 auto-reconnected without re-prompting
    assert "Connection lost. Reconnecting..." in c1_out
    assert "Reconnected and logged in as kg." in c1_out

    stop_disc.set()
    c1_reconn.close()
    c2_conn.close()
    tcp_sock.close()
    udp_sock.close()

    print("[TEST LOGS/RECONNECT] All tests (logs, same-name clients, auto-reconnect) PASSED successfully!")

if __name__ == '__main__':
    test_logs_and_same_name_and_reconnect()

