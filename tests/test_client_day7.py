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
MSG_JOB_SUBMIT_REQ = 202
MSG_JOB_SUBMIT_RESP = 203
MSG_JOB_STATUS_REQ = 204
MSG_JOB_STATUS_RESP = 205
MSG_NODES_REQ = 206
MSG_NODES_RESP = 207
MSG_LOGS_REQ = 208
MSG_LOGS_DATA = 209
MSG_LOGS_EOF = 210
MSG_CANCEL_REQ = 211
MSG_CANCEL_RESP = 212
MSG_EVENT_PUSH = 219

STATUS_OK = 0
STATUS_ERR_QUEUE_FULL = 1
STATUS_ERR_NOT_FOUND = 2
STATUS_ERR_INVALID_REQ = 3
STATUS_ERR_AUTH = 5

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

def test_spec_client_formats():
    tcp_port = 18790
    udp_port = 19997

    # 1. Setup UDP Discovery
    udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    udp_sock.bind(('0.0.0.0', udp_port))
    udp_sock.settimeout(0.5)

    stop_disc = threading.Event()
    disc_th = threading.Thread(target=discovery_responder_thread, args=(udp_sock, tcp_port, stop_disc))
    disc_th.daemon = True
    disc_th.start()

    # 2. Setup TCP Server
    tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    tcp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    tcp_sock.bind(('127.0.0.1', tcp_port))
    tcp_sock.listen(5)
    tcp_sock.settimeout(5.0)

    print("[TEST SPEC] 1. Launching client without -user to test interactive username prompt...")
    proc = subprocess.Popen(
        ['./client', '-discovery-port', str(udp_port)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )

    # First send invalid username with invalid chars, then valid username 'lordz'
    time.sleep(0.2)
    proc.stdin.write("bad*name!\n")
    proc.stdin.flush()
    time.sleep(0.1)
    proc.stdin.write("lordz\n")
    proc.stdin.flush()

    conn, _ = tcp_sock.accept()

    # Verify login
    l_data = recv_full(conn, 12 + 32)
    magic, msg_type, status, plen = struct.unpack("!IHHI", l_data[:12])
    assert magic == PROTO_MAGIC and msg_type == MSG_CLIENT_LOGIN_REQ
    user_req = l_data[12:12+plen].decode('utf-8').rstrip('\x00')
    assert user_req == "lordz"

    resp_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_CLIENT_LOGIN_RESP, STATUS_OK, 128)
    resp_pay = b"Welcome lordz" + b"\x00" * (128 - len("Welcome lordz"))
    conn.sendall(resp_hdr + resp_pay)

    time.sleep(0.2)

    # 3. Test: nodes command with populated workers
    print("[TEST SPEC] 2. Testing nodes command output layout...")
    proc.stdin.write("nodes\n")
    proc.stdin.flush()

    req_hdr = recv_full(conn, 12)
    magic, msg_type, status, plen = struct.unpack("!IHHI", req_hdr)
    assert msg_type == MSG_NODES_REQ

    # 2 workers: 1001 ALIVE (4/4 cores, 2048/2048 RAM, 1/1 GPU, 0 jobs), 1002 ALIVE (8/8 cores, 8192/8192 RAM, 0/0 GPU, 1 jobs)
    item1 = struct.pack("!iiiiiiiii", 1001, 0, 4, 4, 2048, 2048, 1, 1, 0)
    item2 = struct.pack("!iiiiiiiii", 1002, 0, 8, 8, 8192, 8192, 0, 0, 1)
    nodes_pay = struct.pack("!I", 2) + item1 + item2
    nodes_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_NODES_RESP, STATUS_OK, len(nodes_pay))
    conn.sendall(nodes_hdr + nodes_pay)

    time.sleep(0.2)

    # 4. Test: submit command with binary arguments and non-standard flag ordering
    print("[TEST SPEC] 3. Testing submit command argument preservation...")
    proc.stdin.write("submit ./tests/sleeper 5 -ram 1024 -time 10 -prio 1 -cores 2 -gpu 1\n")
    proc.stdin.flush()

    s_hdr = recv_full(conn, 12)
    magic, msg_type, status, plen = struct.unpack("!IHHI", s_hdr)
    assert msg_type == MSG_JOB_SUBMIT_REQ
    s_pay = recv_full(conn, plen)
    user_s = s_pay[:32].decode('utf-8').rstrip('\x00')
    bin_s = s_pay[32:32+512].decode('utf-8').rstrip('\x00')
    assert user_s == "lordz"
    assert "./tests/sleeper 5" in bin_s, f"Binary path did not preserve arguments: {bin_s}"

    sub_resp_pay = struct.pack("!I??128s", 100, False, False, b"Job queued successfully")
    sub_resp_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_JOB_SUBMIT_RESP, STATUS_OK, len(sub_resp_pay))
    conn.sendall(sub_resp_hdr + sub_resp_pay)

    time.sleep(0.2)

    # 5. Test: status command on RUNNING job with live telemetry
    print("[TEST SPEC] 4. Testing status command on RUNNING job with live telemetry...")
    proc.stdin.write("status 100\n")
    proc.stdin.flush()

    st_hdr = recv_full(conn, 12)
    magic, msg_type, status, plen = struct.unpack("!IHHI", st_hdr)
    assert msg_type == MSG_JOB_STATUS_REQ
    recv_full(conn, plen)

    user_buf = b"lordz" + b"\x00" * (32 - len("lordz"))
    diag_buf = b"\x00" * 256
    part1 = struct.pack("!iii32siiiiiiiIIQ",
                        100, 2, 1001, user_buf, 2, 1024, 10, 1, 1, 1, 1,
                        64, 64, 215)
    part2 = struct.pack("=d", 3.2)
    part3 = struct.pack("!i256siI", 0, diag_buf, 0, 0)
    st_pay = part1 + part2 + part3
    st_resp_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_JOB_STATUS_RESP, STATUS_OK, len(st_pay))
    conn.sendall(st_resp_hdr + st_pay)

    time.sleep(0.2)

    # 6. Test: status command on FAILED job with diagnosis
    print("[TEST SPEC] 5. Testing status command on FAILED job with crash diagnosis...")
    proc.stdin.write("status 101\n")
    proc.stdin.flush()

    st_hdr2 = recv_full(conn, 12)
    assert struct.unpack("!IHHI", st_hdr2)[1] == MSG_JOB_STATUS_REQ
    recv_full(conn, struct.unpack("!IHHI", st_hdr2)[3])

    diag_text = b"Terminated by signal 11 (SIGSEGV - Segmentation Fault)"
    diag_field = diag_text + b"\x00" * (256 - len(diag_text))
    f_part1 = struct.pack("!iii32siiiiiiiIIQ",
                          101, 4, 1001, user_buf, 1, 512, 10, 2, 2, 0, 1,
                          0, 128, 50)
    f_part2 = struct.pack("=d", 0.5)
    f_part3 = struct.pack("!i256siI", 139, diag_field, 0, 0)
    f_pay = f_part1 + f_part2 + f_part3
    f_resp_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_JOB_STATUS_RESP, STATUS_OK, len(f_pay))
    conn.sendall(f_resp_hdr + f_pay)

    time.sleep(0.2)

    # 7. Test: cancel command and [Event] push
    print("[TEST SPEC] 6. Testing cancel command and asynchronous event notification...")
    proc.stdin.write("cancel 100\n")
    proc.stdin.flush()

    c_hdr = recv_full(conn, 12)
    assert struct.unpack("!IHHI", c_hdr)[1] == MSG_CANCEL_REQ
    recv_full(conn, struct.unpack("!IHHI", c_hdr)[3])

    c_msg = b"Job 100 cancelled successfully." + b"\x00" * (128 - len("Job 100 cancelled successfully."))
    c_resp_pay = struct.pack("!I", 100) + c_msg
    c_resp_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_CANCEL_RESP, STATUS_OK, len(c_resp_pay))
    conn.sendall(c_resp_hdr + c_resp_pay)

    # Async Event Push
    evt_text = "[Event] Job 100 CANCELLED (requested by lordz)."
    evt_pay = struct.pack("!I", 100) + evt_text.encode('utf-8') + b"\x00" * (256 - len(evt_text))
    evt_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_EVENT_PUSH, STATUS_OK, len(evt_pay))
    conn.sendall(evt_hdr + evt_pay)

    time.sleep(0.2)

    # 8. Test: logs command snapshot
    print("[TEST SPEC] 7. Testing logs command snapshot...")
    proc.stdin.write("logs 100\n")
    proc.stdin.flush()

    l_hdr = recv_full(conn, 12)
    assert struct.unpack("!IHHI", l_hdr)[1] == MSG_LOGS_REQ
    recv_full(conn, struct.unpack("!IHHI", l_hdr)[3])

    # Send log data then EOF
    log_text = b"Sleeper initialized.\nSleeping for 5 seconds...\n"
    ld_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_LOGS_DATA, STATUS_OK, len(log_text))
    conn.sendall(ld_hdr + log_text)
    eof_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_LOGS_EOF, STATUS_OK, 0)
    conn.sendall(eof_hdr)

    time.sleep(0.2)

    # Exit
    proc.stdin.write("exit\n")
    proc.stdin.flush()

    out, err = proc.communicate(timeout=5)
    print("----- CLIENT AUDIT OUTPUT -----")
    print(out)

    # Assertions
    assert "Invalid username" in out, "Invalid username validation missing"
    assert "Logged in as lordz." in out, "Logged in prompt missing"
    assert "--- Cluster Status ---" in out, "Cluster status header missing"
    assert "1001   ALIVE      4 / 4              2048 / 2048        1 / 1            0" in out, "Worker 1001 row missing"
    assert "1002   ALIVE      8 / 8              8192 / 8192        0 / 0            1" in out, "Worker 1002 row missing"
    assert "Job submitted." in out and "Job ID assigned: 100" in out, "Job submission output missing"

    assert "Job 100 [RUNNING]" in out, "Job 100 [RUNNING] header missing"
    assert "[Job 100] Status: RUNNING" in out, "[Job 100] Status missing"
    assert "- Current RAM: 64MB / 1024MB Limit" in out, "Current RAM telemetry missing"
    assert "- Page Faults: 215" in out, "Page Faults telemetry missing"
    assert "- CPU Time: 3.2s" in out, "CPU Time telemetry missing"
    assert "[Job 100] Assigned to: Worker 1001" in out, "Worker assignment missing"

    assert "[Job 101] Status: FAILED" in out, "Job 101 FAILED missing"
    assert "[ERROR] Job 101 Failed. Diagnosis: Terminated by signal 11 (SIGSEGV - Segmentation Fault)" in out, "Spec Section 5E diagnosis missing"
    assert "[Job 101] Diagnosis: Terminated by signal 11 (SIGSEGV - Segmentation Fault)" in out, "Diagnosis line missing"

    assert "[Job 100] Job 100 cancelled successfully." in out, "Cancel output missing"
    assert "[Event] Job 100 CANCELLED (requested by lordz)." in out, "Cancel event push missing"
    assert "Sleeper initialized." in out and "Sleeping for 5 seconds..." in out, "Logs snapshot missing"
    assert "[Client] Goodbye." in out, "Goodbye missing"

    conn.close()
    tcp_sock.close()
    stop_disc.set()
    udp_sock.close()
    disc_th.join(timeout=1)
    print("[TEST SPEC] All output formats verified against specification successfully!")

if __name__ == '__main__':
    test_spec_client_formats()
