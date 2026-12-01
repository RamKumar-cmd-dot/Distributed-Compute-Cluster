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
STATUS_ERR_NOT_FOUND = 2
STATUS_ERR_INVALID_REQ = 3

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

def test_mock_protocol():
    tcp_port = 18690
    udp_port = 19995

    udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    udp_sock.bind(('0.0.0.0', udp_port))
    udp_sock.settimeout(0.5)

    stop_disc = threading.Event()
    disc_th = threading.Thread(target=discovery_responder_thread, args=(udp_sock, tcp_port, stop_disc))
    disc_th.daemon = True
    disc_th.start()

    tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    tcp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    tcp_sock.bind(('127.0.0.1', tcp_port))
    tcp_sock.listen(5)
    tcp_sock.settimeout(5.0)

    print("[TEST TELEMETRY/CANCEL] 1. Launching client for protocol tests...")
    client_proc = subprocess.Popen(
        ['./client', '-discovery-port', str(udp_port), '-user', 'test_user14'],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )

    client_conn, _ = tcp_sock.accept()

    # Login
    l_data = recv_full(client_conn, 12 + 32)
    magic, msg_type, status, plen = struct.unpack("!IHHI", l_data[:12])
    assert magic == PROTO_MAGIC and msg_type == MSG_CLIENT_LOGIN_REQ
    resp_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_CLIENT_LOGIN_RESP, STATUS_OK, 128)
    resp_pay = b"Welcome test_user14" + b"\x00" * (128 - len("Welcome test_user14"))
    client_conn.sendall(resp_hdr + resp_pay)

    time.sleep(0.2)

    # 1. Test: status command with RUNNING job and live telemetry
    print("[TEST TELEMETRY/CANCEL] 2. Testing status command with live resource telemetry...")
    client_proc.stdin.write("status 10\n")
    client_proc.stdin.flush()

    req_hdr = recv_full(client_conn, 12)
    magic, msg_type, status, plen = struct.unpack("!IHHI", req_hdr)
    assert msg_type == MSG_JOB_STATUS_REQ
    req_pay = recv_full(client_conn, plen)
    assert struct.unpack("!I", req_pay[:4])[0] == 10

    # JobStatusRespPayload:
    # int job_id, int state (2=RUNNING), int assigned_worker_id (1001), char user[32],
    # int cores_req (2), int ram_req_mb (1024), int time_limit_sec (30), int prio (1),
    # int effective_prio (1), int gpu_req (0), int attempts (1),
    # uint32_t current_ram_mb (128), uint32_t peak_ram_mb (128), uint64_t page_faults (350),
    # double cpu_time_sec (2.5), int exit_code (0), char diagnosis[256],
    # int latest_checkpoint_num (0), uint32_t latest_checkpoint_size (0)
    user_buf = b"test_user14" + b"\x00" * (32 - len("test_user14"))
    diag_buf = b"\x00" * 256
    part1 = struct.pack("!iii32siiiiiiiIIQ",
                        10, 2, 1001, user_buf, 2, 1024, 30, 1, 1, 0, 1,
                        128, 128, 350)
    part2 = struct.pack("=d", 2.5)
    part3 = struct.pack("!i256siII", 0, diag_buf, 0, 0, 0)
    st_pay = part1 + part2 + part3
    st_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_JOB_STATUS_RESP, STATUS_OK, len(st_pay))
    client_conn.sendall(st_hdr + st_pay)

    time.sleep(0.2)

    # 2. Test: status command with COMPLETED job and peak RAM
    print("[TEST TELEMETRY/CANCEL] 3. Testing status command with peak RAM...")
    client_proc.stdin.write("status 11\n")
    client_proc.stdin.flush()

    req_hdr = recv_full(client_conn, 12)
    magic, msg_type, status, plen = struct.unpack("!IHHI", req_hdr)
    assert msg_type == MSG_JOB_STATUS_REQ
    req_pay = recv_full(client_conn, plen)
    assert struct.unpack("!I", req_pay[:4])[0] == 11

    part1_2 = struct.pack("!iii32siiiiiiiIIQ",
                          11, 3, 1001, user_buf, 1, 512, 10, 1, 1, 0, 1,
                          0, 256, 120)
    part2_2 = struct.pack("=d", 1.2)
    part3_2 = struct.pack("!i256siII", 0, diag_buf, 0, 0, 0)
    st_pay2 = part1_2 + part2_2 + part3_2
    st_hdr2 = struct.pack("!IHHI", PROTO_MAGIC, MSG_JOB_STATUS_RESP, STATUS_OK, len(st_pay2))
    client_conn.sendall(st_hdr2 + st_pay2)

    time.sleep(0.2)

    # 3. Test: logs -f stream completion footer
    print("[TEST TELEMETRY/CANCEL] 4. Testing logs -f stream completion footer...")
    client_proc.stdin.write("logs 10 -f\n")
    client_proc.stdin.flush()

    req_hdr = recv_full(client_conn, 12)
    magic, msg_type, status, plen = struct.unpack("!IHHI", req_hdr)
    assert msg_type == MSG_LOGS_REQ
    req_pay = recv_full(client_conn, plen)
    jid, follow = struct.unpack("!I?", req_pay[:5])
    assert jid == 10 and follow is True

    # Send log chunk
    chunk_text = b"[Job 10] Output stream chunk 1\n"
    c_pay = struct.pack("!II", 10, len(chunk_text)) + chunk_text
    c_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_LOGS_DATA, STATUS_OK, len(c_pay))
    client_conn.sendall(c_hdr + c_pay)
    time.sleep(0.1)

    # Send EOF
    eof_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_LOGS_EOF, STATUS_OK, 0)
    client_conn.sendall(eof_hdr)

    time.sleep(0.2)

    # 4. Test: cancel command usage & error validation
    print("[TEST TELEMETRY/CANCEL] 5. Testing cancel command validation...")
    client_proc.stdin.write("cancel\n")
    client_proc.stdin.flush()
    time.sleep(0.1)

    client_proc.stdin.write("cancel not_a_number\n")
    client_proc.stdin.flush()
    time.sleep(0.1)

    # 5. Test: cancel command success
    print("[TEST TELEMETRY/CANCEL] 6. Testing cancel command success and event push...")
    client_proc.stdin.write("cancel 10\n")
    client_proc.stdin.flush()

    req_hdr = recv_full(client_conn, 12)
    magic, msg_type, status, plen = struct.unpack("!IHHI", req_hdr)
    assert msg_type == MSG_CANCEL_REQ
    req_pay = recv_full(client_conn, plen)
    cid = struct.unpack("!I", req_pay[:4])[0]
    assert cid == 10

    # Reply MSG_CANCEL_RESP
    msg_txt = b"Job 10 cancelled successfully." + b"\x00" * (128 - len("Job 10 cancelled successfully."))
    c_resp_pay = struct.pack("!I", 10) + msg_txt
    c_resp_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_CANCEL_RESP, STATUS_OK, len(c_resp_pay))
    client_conn.sendall(c_resp_hdr + c_resp_pay)

    # Inject async [Event]
    evt_text = "[Event] Job 10 CANCELLED (requested by test_user14)."
    evt_pay = struct.pack("!I", 10) + evt_text.encode('utf-8') + b"\x00" * (256 - len(evt_text))
    evt_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_EVENT_PUSH, STATUS_OK, len(evt_pay))
    client_conn.sendall(evt_hdr + evt_pay)

    time.sleep(0.2)

    # 6. Test: cancel command job not found
    print("[TEST TELEMETRY/CANCEL] 7. Testing cancel command job not found...")
    client_proc.stdin.write("cancel 999\n")
    client_proc.stdin.flush()

    req_hdr = recv_full(client_conn, 12)
    magic, msg_type, status, plen = struct.unpack("!IHHI", req_hdr)
    assert msg_type == MSG_CANCEL_REQ
    req_pay = recv_full(client_conn, plen)
    cid = struct.unpack("!I", req_pay[:4])[0]
    assert cid == 999

    c_resp_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_CANCEL_RESP, STATUS_ERR_NOT_FOUND, 0)
    client_conn.sendall(c_resp_hdr)

    time.sleep(0.2)

    # Exit client
    client_proc.stdin.write("exit\n")
    client_proc.stdin.flush()

    out, err = client_proc.communicate(timeout=5)
    print("----- CLIENT PROTOCOL TEST OUTPUT -----")
    print(out)

    # Verifications
    assert "Job 10 [RUNNING]" in out, "Job 10 [RUNNING] header missing"
    assert "[Job 10] Status: RUNNING" in out, "[Job 10] Status: RUNNING missing"
    assert "- Current RAM: 128MB / 1024MB Limit" in out, "Current RAM telemetry missing"
    assert "- Page Faults: 350" in out, "Page Faults telemetry missing"
    assert "- CPU Time: 2.5s" in out, "CPU Time telemetry missing"

    assert "[Job 11] Status: COMPLETED" in out, "Job 11 Status missing"
    assert "- Peak RAM: 256MB / 512MB Limit" in out, "Peak RAM missing"

    assert "-- Job 10 finished --" in out, "Completion footer missing"
    assert "Usage: cancel <job_id>" in out, "Cancel usage missing"
    assert "Error: Invalid job ID 'not_a_number'" in out, "Cancel validation error missing"
    assert "[Job 10] Job 10 cancelled successfully." in out, "Cancel success message missing"
    assert "[Event] Job 10 CANCELLED (requested by test_user14)." in out, "Cancel event missing"
    assert "[Job 999] Not found." in out, "Cancel not found missing"

    client_conn.close()
    tcp_sock.close()
    stop_disc.set()
    udp_sock.close()
    disc_th.join(timeout=1)

def test_end_to_end_cluster():
    sched_port = 18696
    disc_port = 19996

    print("\n[TEST TELEMETRY/CANCEL] 8. Running Live End-to-End Cluster Test (Cancel & Telemetry)...")
    sched_proc = subprocess.Popen(
        ['./scheduler', str(sched_port), 'FIFO', '-discovery-port', str(disc_port)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    time.sleep(0.5)

    worker_proc = subprocess.Popen(
        ['./worker', '-cores', '2', '-ram', '2048', '-discovery-port', str(disc_port)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    time.sleep(0.5)

    client_proc = subprocess.Popen(
        ['./client', '-discovery-port', str(disc_port), '-user', 'e2e_user'],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    time.sleep(0.5)

    # 1. Submit long-running sleeper job
    print("Submitting sleeper job (10 seconds)...")
    client_proc.stdin.write("submit ./tests/sleeper -cores 1 -ram 512 -time 10 -prio 1\n")
    client_proc.stdin.flush()
    time.sleep(0.5)

    # 2. Check status while running
    client_proc.stdin.write("status 1\n")
    client_proc.stdin.flush()
    time.sleep(0.5)

    # 3. Cancel running job
    print("Cancelling running Job 1...")
    client_proc.stdin.write("cancel 1\n")
    client_proc.stdin.flush()
    time.sleep(0.5)

    # 4. Check status after cancel
    client_proc.stdin.write("status 1\n")
    client_proc.stdin.flush()
    time.sleep(0.5)

    # 5. Submit quick job to verify worker resources were freed and ready
    print("Submitting hello job to verify worker was freed...")
    client_proc.stdin.write("submit ./tests/hello -cores 1 -ram 256 -time 5 -prio 2\n")
    client_proc.stdin.flush()
    time.sleep(1.0)

    client_proc.stdin.write("status 2\n")
    client_proc.stdin.flush()
    time.sleep(0.5)

    client_proc.stdin.write("exit\n")
    client_proc.stdin.flush()

    out, err = client_proc.communicate(timeout=5)
    print("----- E2E CLIENT OUTPUT -----")
    print(out)

    worker_proc.terminate()
    sched_proc.terminate()
    try:
        worker_proc.wait(timeout=1)
    except:
        worker_proc.kill()
    try:
        sched_proc.wait(timeout=1)
    except:
        sched_proc.kill()

    assert "Job submitted." in out and "Job ID assigned: 1" in out
    assert "[Job 1] Status: RUNNING" in out or "Job 1 [RUNNING]" in out
    assert "[Job 1] Cancelled successfully." in out or "[Job 1] Job 1 cancelled successfully." in out
    assert "[Event] Job 1 CANCELLED" in out
    assert "[Job 1] Status: CANCELLED" in out
    assert "Job ID assigned: 2" in out
    assert "[Job 2] Status: COMPLETED" in out

    print("[TEST TELEMETRY/CANCEL] All tests (logs -f completion, status telemetry, cancel command) PASSED successfully!")

if __name__ == '__main__':
    test_mock_protocol()
    test_end_to_end_cluster()
