import socket
import struct
import subprocess
import time

PROTO_MAGIC = 0x4F534E31
MSG_DISCOVERY_REQ = 100
MSG_DISCOVERY_RESP = 101
MSG_CLIENT_LOGIN_REQ = 200
MSG_CLIENT_LOGIN_RESP = 201
STATUS_OK = 0

def run_prompt_login_test():
    tcp_port = 18091
    udp_port = 19997

    # UDP responder
    udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    udp_sock.bind(('0.0.0.0', udp_port))

    # TCP server
    tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    tcp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    tcp_sock.bind(('127.0.0.1', tcp_port))
    tcp_sock.listen(1)

    # Launch client with NO -user flag
    proc = subprocess.Popen(
        ['./client', '-discovery-port', str(udp_port)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )

    # Discovery
    data, addr = udp_sock.recvfrom(1024)
    resp_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_DISCOVERY_RESP, STATUS_OK, 64 + 4)
    ip_field = b"127.0.0.1" + b"\x00" * (64 - len("127.0.0.1"))
    port_field = struct.pack("!i", tcp_port)
    udp_sock.sendto(resp_hdr + ip_field + port_field, addr)

    # Wait for client to connect TCP
    client_conn, _ = tcp_sock.accept()

    # Client is now at "Username: " prompt before sending login
    # Send invalid username first, then valid, then exit
    proc.stdin.write("bad user!\ngood_user.1\nexit\n")
    proc.stdin.flush()

    # Scheduler receives login request
    l_data = client_conn.recv(1024)
    magic, msg_type, status, plen = struct.unpack("!IHHI", l_data[:12])
    assert magic == PROTO_MAGIC
    assert msg_type == MSG_CLIENT_LOGIN_REQ
    uname = l_data[12:12+plen].decode('utf-8', errors='ignore').rstrip('\x00')
    assert uname == "good_user.1", f"Expected 'good_user.1', got '{uname}'"
    print("[PY TEST] Server received validated username:", uname)

    # Send login response
    resp_hdr = struct.pack("!IHHI", PROTO_MAGIC, MSG_CLIENT_LOGIN_RESP, STATUS_OK, 128)
    resp_pay = b"Welcome good_user.1" + b"\x00" * (128 - len("Welcome good_user.1"))
    client_conn.sendall(resp_hdr + resp_pay)

    out, err = proc.communicate(timeout=5)
    print("----- CLIENT STDOUT -----")
    print(out)

    assert "Invalid username" in out
    assert "Logged in as good_user.1" in out
    assert "Goodbye" in out

    client_conn.close()
    tcp_sock.close()
    udp_sock.close()
    print("[PY TEST] Prompt login validation test SUCCESSFUL!")

if __name__ == '__main__':
    run_prompt_login_test()
