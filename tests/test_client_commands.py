import socket
import struct
import subprocess
import time
import os
import sys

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
MSG_EVENT_PUSH = 219
STATUS_OK = 0
STATUS_ERR_QUEUE_FULL = 1
STATUS_ERR_NOT_FOUND = 2

def run_test():
    tcp_port = 18195
    udp_port = 19995

    # 1. UDP discovery socket
    udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    udp_sock.bind(('0.0.0.0', udp_port))
    udp_sock.settimeout(5.0)

    # 2. TCP Server
    tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    tcp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    tcp_sock.bind(('127.0.0.1', tcp_port))
    tcp_sock.listen(1)
    tcp_sock.settimeout(5.0)

    # 3. Launch client process
    proc = subprocess.Popen(
        ['./client', '-discovery-port', str(udp_port), '-user', 'lordz'],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )

    # 4. Discovery exchange
    data, addr = udp_sock.recvfrom(1024)
    resp_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_DISCOVERY_RESP, STATUS_OK, 64 + 4)
    ip_field = b"127.0.0.1" + b"\x00" * (64 - len("127.0.0.1"))
    port_field = struct.pack("!i", tcp_port)
    udp_sock.sendto(resp_hdr + ip_field + port_field, addr)

    # 5. Accept TCP connection
    client_conn, c_addr = tcp_sock.accept()

    # Login exchange
    l_data = client_conn.recv(1024)
    magic, msg_type, status, plen = struct.unpack("!IHHI", l_data[:12])
    assert magic == PROTO_MAGIC and msg_type == MSG_CLIENT_LOGIN_REQ
    resp_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_CLIENT_LOGIN_RESP, STATUS_OK, 128)
    resp_pay = b"Welcome lordz" + b"\x00" * (128 - len("Welcome lordz"))
    client_conn.sendall(resp_hdr + resp_pay)

    time.sleep(0.2)

    # 6. Test: nodes command
    proc.stdin.write("nodes\n")
    proc.stdin.flush()

    # Scheduler receives MSG_NODES_REQ
    req_data = client_conn.recv(1024)
    magic, msg_type, status, plen = struct.unpack("!IHHI", req_data[:12])
    assert msg_type == MSG_NODES_REQ, f"Expected MSG_NODES_REQ, got {msg_type}"

    # Respond with 2 workers
    # NodeStatusItem: int id, WorkerState state (0=ALIVE), int cores_free, int cores_total,
    #                 int ram_free_mb, int ram_total_mb, int gpu_free, int gpu_total, int running_jobs (all 4-byte ints)
    worker1 = struct.pack("!iiiiiiiii", 1001, 0, 4, 4, 2048, 2048, 1, 1, 0)
    worker2 = struct.pack("!iiiiiiiii", 1002, 0, 8, 8, 8192, 8192, 0, 0, 1)
    nodes_payload = struct.pack("!I", 2) + worker1 + worker2
    nodes_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_NODES_RESP, STATUS_OK, len(nodes_payload))
    client_conn.sendall(nodes_hdr + nodes_payload)

    time.sleep(0.2)

    # 7. Test: submit command (valid)
    proc.stdin.write("submit ./matrix_multiply -cores 2 -ram 1024 -time 10 -prio 1 -gpu 1\n")
    proc.stdin.flush()

    # Scheduler receives MSG_JOB_SUBMIT_REQ
    s_data = client_conn.recv(2048)
    magic, msg_type, status, plen = struct.unpack("!IHHI", s_data[:12])
    assert msg_type == MSG_JOB_SUBMIT_REQ, f"Expected MSG_JOB_SUBMIT_REQ, got {msg_type}"
    # Reply with assigned Job ID: 42
    # JobSubmitRespPayload: int job_id, bool is_cron, bool is_waiting, char message[128]
    sub_resp_pay = struct.pack("!I??128s", 42, False, False, b"Job queued successfully")
    sub_resp_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_JOB_SUBMIT_RESP, STATUS_OK, len(sub_resp_pay))
    client_conn.sendall(sub_resp_hdr + sub_resp_pay)

    time.sleep(0.2)

    # 8. Test: submit command (queue full simulation)
    proc.stdin.write("submit ./matrix_multiply -cores 1 -ram 512 -time 5 -prio 2\n")
    proc.stdin.flush()

    s_data = client_conn.recv(2048)
    magic, msg_type, status, plen = struct.unpack("!IHHI", s_data[:12])
    assert msg_type == MSG_JOB_SUBMIT_REQ
    # Reply with STATUS_ERR_QUEUE_FULL
    sub_resp_pay = struct.pack("!I??128s", 0, False, False, b"Queue is full")
    sub_resp_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_JOB_SUBMIT_RESP, STATUS_ERR_QUEUE_FULL, len(sub_resp_pay))
    client_conn.sendall(sub_resp_hdr + sub_resp_pay)

    time.sleep(0.2)

    # 9. Test: status command (existing job)
    proc.stdin.write("status 42\n")
    proc.stdin.flush()

    st_data = client_conn.recv(1024)
    magic, msg_type, status, plen = struct.unpack("!IHHI", st_data[:12])
    assert msg_type == MSG_JOB_STATUS_REQ
    # Respond with JobStatusRespPayload (job_id=42, state=1 (QUEUED), assigned_worker_id=0, user="lordz", ...)
    # int job_id, int state, int assigned_worker_id, char user[32] ...
    user_field = b"lordz" + b"\x00" * (32 - len("lordz"))
    diag_field = b"\x00" * 256
    st_pay = struct.pack("!iii32siiiiiiiIIQdi256siII",
                         42, 1, 0, user_field, 2, 1024, 10, 1, 1, 1, 1, 0, 0, 0, 0.0, 0, diag_field, 0, 0, 0)
    st_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_JOB_STATUS_RESP, STATUS_OK, len(st_pay))
    client_conn.sendall(st_hdr + st_pay)

    time.sleep(0.2)

    # 10. Test: status command (not found)
    proc.stdin.write("status 999\n")
    proc.stdin.flush()

    st_data = client_conn.recv(1024)
    magic, msg_type, status, plen = struct.unpack("!IHHI", st_data[:12])
    assert msg_type == MSG_JOB_STATUS_REQ
    st_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_JOB_STATUS_RESP, STATUS_ERR_NOT_FOUND, 0)
    client_conn.sendall(st_hdr)

    time.sleep(0.2)

    # 11. Test: Asynchronous [Event] injection while idle
    event_text = "[Event] Job 42 RUNNING on Worker 1001."
    evt_pay = struct.pack("!i", 42) + event_text.encode('utf-8') + b"\x00" * (256 - len(event_text))
    evt_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_EVENT_PUSH, STATUS_OK, len(evt_pay))
    client_conn.sendall(evt_hdr + evt_pay)

    time.sleep(0.2)

    # 12. Test: submit validation error (missing -cores)
    proc.stdin.write("submit ./test_bin -ram 1024 -time 10 -prio 1\n")
    proc.stdin.write("exit\n")
    proc.stdin.flush()

    out, err = proc.communicate(timeout=5)
    print("----- CLIENT OUTPUT -----")
    print(out)

    # Verifications
    assert "1001" in out and "2048 / 2048" in out, "Worker 1001 not displayed correctly in nodes"
    assert "1002" in out and "8192 / 8192" in out, "Worker 1002 not displayed correctly in nodes"
    assert "Job submitted." in out and "Job ID assigned: 42" in out, "Submit output incorrect"
    assert "Job queue is full" in out, "Queue full message not displayed"
    assert "[Job 42] Status: QUEUED" in out, "Status output incorrect"
    assert "[Job 42] Assigned to: None" in out, "Assigned to None incorrect"
    assert "[Job 999] Not found." in out, "Not found message incorrect"
    assert "[Event] Job 42 RUNNING on Worker 1001." in out, "Async event not displayed"
    assert "Error: -cores <num> is required" in out, "Validation error missing"

    client_conn.close()
    tcp_sock.close()
    udp_sock.close()
    print("[PY TEST] All client commands (nodes, submit, status, [Event]) PASSED successfully!")

if __name__ == '__main__':
    run_test()
