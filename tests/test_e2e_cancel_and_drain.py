import subprocess
import time
import os
import signal
import sys

def run_e2e_cancel_and_drain_test():
    sched_port = 18890
    disc_port = 19998

    print("[E2E Cancel/Drain] 1. Starting scheduler with PRIORITY algorithm...")
    sched_proc = subprocess.Popen(
        ['./scheduler', str(sched_port), 'PRIORITY', '-discovery-port', str(disc_port)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )

    time.sleep(0.5)

    print("[E2E Cancel/Drain] 2. Starting Worker 1 (2 cores, 2048 MB RAM, 1 GPU)...")
    worker1_proc = subprocess.Popen(
        ['./worker', '-cores', '2', '-ram', '2048', '-gpu', '1', '-discovery-port', str(disc_port)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )

    time.sleep(0.5)

    print("[E2E Cancel/Drain] 3. Starting Worker 2 (4 cores, 4096 MB RAM, 0 GPU)...")
    worker2_proc = subprocess.Popen(
        ['./worker', '-cores', '4', '-ram', '4096', '-discovery-port', str(disc_port)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )

    time.sleep(0.5)

    print("[E2E Cancel/Drain] 4. Starting Client as user 'lordz' via UDP discovery...")
    client_proc = subprocess.Popen(
        ['./client', '-discovery-port', str(disc_port), '-user', 'lordz'],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )

    time.sleep(0.5)

    print("[E2E Cancel/Drain] 5. Querying cluster nodes...")
    client_proc.stdin.write("nodes\n")
    client_proc.stdin.flush()
    time.sleep(0.5)

    print("[E2E Cancel/Drain] 6. Testing live job cancellation (cancel command)...")
    # Submit 10s sleeper
    client_proc.stdin.write("submit ./tests/sleeper 10 -cores 2 -ram 512 -time 20 -prio 2\n")
    client_proc.stdin.flush()
    time.sleep(0.8)

    # Query status
    client_proc.stdin.write("status 1\n")
    client_proc.stdin.flush()
    time.sleep(0.3)

    # Cancel job 1
    client_proc.stdin.write("cancel 1\n")
    client_proc.stdin.flush()
    time.sleep(0.5)

    # Query status again
    client_proc.stdin.write("status 1\n")
    client_proc.stdin.flush()
    time.sleep(0.3)

    print("[E2E Cancel/Drain] 7. Testing graceful worker draining...")
    # Submit a 3-second job that requires 3 cores (only Worker 2 has 4 cores, Worker 1 has 2)
    client_proc.stdin.write("submit ./tests/sleeper 3 -cores 3 -ram 1024 -time 10 -prio 1\n")
    client_proc.stdin.flush()
    time.sleep(0.8)

    # Drain Worker 2 via stdin while it is running Job 2
    print("[E2E Cancel/Drain] Sending 'drain\\n' to Worker 2 stdin...")
    worker2_proc.stdin.write("drain\n")
    worker2_proc.stdin.flush()
    time.sleep(0.4)

    # Query nodes - Worker 2 should show DRAINING
    client_proc.stdin.write("nodes\n")
    client_proc.stdin.flush()
    time.sleep(0.5)

    # Submit job while Worker 2 is draining - must be routed to Worker 1
    client_proc.stdin.write("submit ./tests/hello -cores 1 -ram 128 -time 5 -prio 2\n")
    client_proc.stdin.flush()
    time.sleep(3.0)

    print("[E2E Cancel/Drain] 8. Exiting client...")
    client_proc.stdin.write("exit\n")
    client_proc.stdin.flush()

    client_out, client_err = client_proc.communicate(timeout=5)
    print("----- CLIENT OUTPUT -----")
    print(client_out)

    # Wait for Worker 2 to gracefully exit after completing its job
    try:
        worker2_proc.wait(timeout=5)
        print("[E2E Cancel/Drain] Worker 2 exited gracefully after drain.")
    except subprocess.TimeoutExpired:
        print("[E2E Cancel/Drain] WARNING: Worker 2 did not exit in time, killing...")
        worker2_proc.kill()

    # Clean up Worker 1 and Scheduler
    worker1_proc.terminate()
    sched_proc.terminate()
    try:
        worker1_proc.wait(timeout=2)
    except:
        worker1_proc.kill()
    try:
        sched_proc.wait(timeout=2)
    except:
        sched_proc.kill()

    sched_out, sched_err = sched_proc.communicate()
    print("----- SCHEDULER LOG OUTPUT -----")
    print(sched_out)

    # Assertions
    assert "--- Cluster Status ---" in client_out
    assert "1001" in client_out and "1002" in client_out
    assert "Job ID assigned: 1" in client_out
    assert "Job 1 cancelled successfully" in client_out
    assert "[Event] Job 1 CANCELLED (requested by lordz)" in client_out
    assert "[Job 1] Status: CANCELLED" in client_out
    assert "DRAINING" in client_out
    assert "Job ID assigned: 3" in client_out
    assert "[Event] Job 3 COMPLETED successfully." in client_out

    print("[E2E Cancel/Drain] All 3 cluster binaries integration test PASSED successfully!")

if __name__ == '__main__':
    run_e2e_cancel_and_drain_test()
