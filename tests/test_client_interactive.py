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
MSG_EVENT_PUSH = 219
STATUS_OK = 0

def run_integration_test():
    tcp_port = 18090
    udp_port = 19998

    # 1. Start UDP Discovery Responder
    udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    udp_sock.bind(('0.0.0.0', udp_port))
    udp_sock.settimeout(3.0)

    # 2. Start TCP Server
    tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    tcp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    tcp_sock.bind(('127.0.0.1', tcp_port))
    tcp_sock.listen(1)
    tcp_sock.settimeout(5.0)

    print("[PY TEST] Started mock discovery on UDP %d, TCP on %d" % (udp_port, tcp_port))

    # 3. Launch client process
    proc = subprocess.Popen(
        ['./client', '-discovery-port', str(udp_port), '-user', 'testlordz'],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )

    # 4. Handle UDP Discovery Request
    data, addr = udp_sock.recvfrom(1024)
    magic, msg_type, status, plen = struct.unpack("!IHHI", data[:12])
    assert magic == PROTO_MAGIC
    assert msg_type == MSG_DISCOVERY_REQ
    print("[PY TEST] Received UDP discovery request from", addr)

    # Respond with TCP port
    resp_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_DISCOVERY_RESP, STATUS_OK, 64 + 4)
    # DiscoveryRespPayload: char scheduler_ip[64], int tcp_port
    ip_field = b"127.0.0.1" + b"\x00" * (64 - len("127.0.0.1"))
    port_field = struct.pack("!i", tcp_port)
    udp_sock.sendto(resp_hdr + ip_field + port_field, addr)
    print("[PY TEST] Sent UDP discovery response pointing to 127.0.0.1:%d" % tcp_port)

    # 5. Accept TCP connection from client
    client_conn, c_addr = tcp_sock.accept()
    print("[PY TEST] Accepted TCP connection from client", c_addr)

    # Receive Login Request
    l_data = client_conn.recv(1024)
    magic, msg_type, status, plen = struct.unpack("!IHHI", l_data[:12])
    assert magic == PROTO_MAGIC
    assert msg_type == MSG_CLIENT_LOGIN_REQ
    uname = l_data[12:12+plen].decode('utf-8', errors='ignore').rstrip('\x00')
    assert uname == "testlordz"
    print("[PY TEST] Received client login for user:", uname)

    # Send Login Response
    resp_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_CLIENT_LOGIN_RESP, STATUS_OK, 128)
    resp_pay = b"Welcome testlordz" + b"\x00" * (128 - len("Welcome testlordz"))
    client_conn.sendall(resp_hdr + resp_pay)

    # Sleep a moment to ensure client is at the prompt
    time.sleep(0.3)

    # 6. Push an asynchronous Event while client is idle!
    event_text = "[Event] Job 5 RUNNING on Worker 1001."
    evt_pay = struct.pack("!i", 5) + event_text.encode('utf-8') + b"\x00" * (256 - len(event_text))
    evt_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_EVENT_PUSH, STATUS_OK, len(evt_pay))
    client_conn.sendall(evt_hdr + evt_pay)
    print("[PY TEST] Injected asynchronous [Event] to idle client")

    time.sleep(0.3)

    # 7. Send "help" then "exit" to client stdin
    proc.stdin.write("help\nexit\n")
    proc.stdin.flush()

    out, err = proc.communicate(timeout=5)
    print("----- CLIENT STDOUT -----")
    print(out)
    print("----- CLIENT STDERR -----")
    print(err)

    assert "Scheduler found at 127.0.0.1:18090" in out
    assert "Logged in as testlordz" in out
    assert "[Event] Job 5 RUNNING on Worker 1001." in out
    assert "Available commands:" in out
    assert "Goodbye" in out

    client_conn.close()
    tcp_sock.close()
    udp_sock.close()
    print("[PY TEST] Integration test SUCCESSFUL!")

if __name__ == '__main__':
    run_integration_test()
