import subprocess
import time
import os
import signal

def run_e2e_test():
    sched_port = 18290
    disc_port = 19993

    print("[E2E] Starting scheduler...")
    sched_proc = subprocess.Popen(
        ['./scheduler', str(sched_port), 'FIFO', '-discovery-port', str(disc_port)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )

    time.sleep(0.5)

    print("[E2E] Starting worker...")
    worker_proc = subprocess.Popen(
        ['./worker', '-cores', '4', '-ram', '2048', '-gpu', '1', '-discovery-port', str(disc_port)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )

    time.sleep(0.5)

    print("[E2E] Starting client...")
    client_proc = subprocess.Popen(
        ['./client', '-discovery-port', str(disc_port), '-user', 'tester'],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )

    time.sleep(0.5)

    print("[E2E] Sending commands to client...")
    client_proc.stdin.write("nodes\n")
    client_proc.stdin.flush()
    time.sleep(0.3)

    client_proc.stdin.write("submit ./tests/hello -cores 2 -ram 512 -time 10 -prio 1\n")
    client_proc.stdin.flush()
    time.sleep(0.5)

    client_proc.stdin.write("status 1\n")
    client_proc.stdin.flush()
    time.sleep(0.3)

    client_proc.stdin.write("exit\n")
    client_proc.stdin.flush()

    out, err = client_proc.communicate(timeout=5)
    print("----- CLIENT OUTPUT -----")
    print(out)

    # Clean up processes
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

    # Assertions
    assert "--- Cluster Status ---" in out
    assert "1001" in out, "Worker 1001 not found in cluster status"
    assert "Job submitted." in out
    assert "Job ID assigned: 1" in out
    assert "[Job 1] Status:" in out
    assert "[Client] Goodbye." in out

    print("[E2E] Full cluster end-to-end integration test PASSED successfully!")

if __name__ == '__main__':
    run_e2e_test()
