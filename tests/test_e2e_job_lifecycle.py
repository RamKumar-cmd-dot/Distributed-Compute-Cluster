import subprocess
import time
import os
import signal

def run_e2e_job_lifecycle_test():
    sched_port = 18490
    disc_port = 19992

    print("[E2E Lifecycle] Starting scheduler...")
    sched_proc = subprocess.Popen(
        ['./scheduler', str(sched_port), 'FIFO', '-discovery-port', str(disc_port)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )

    time.sleep(0.5)

    print("[E2E Lifecycle] Starting worker...")
    worker_proc = subprocess.Popen(
        ['./worker', '-cores', '4', '-ram', '2048', '-gpu', '1', '-discovery-port', str(disc_port)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )

    time.sleep(0.5)

    print("[E2E Lifecycle] Starting client...")
    client_proc = subprocess.Popen(
        ['./client', '-discovery-port', str(disc_port), '-user', 'lordz'],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )

    time.sleep(0.5)

    print("[E2E Lifecycle] 1. Submitting successful job (tests/hello)...")
    client_proc.stdin.write("submit ./tests/hello -cores 1 -ram 128 -time 10 -prio 2\n")
    client_proc.stdin.flush()
    time.sleep(1.0)

    print("[E2E Lifecycle] 2. Submitting failing job (tests/divide_by_zero)...")
    client_proc.stdin.write("submit ./tests/divide_by_zero -cores 1 -ram 128 -time 10 -prio 2\n")
    client_proc.stdin.flush()
    time.sleep(1.0)

    print("[E2E Lifecycle] 3. Submitting timeout job (tests/sleeper with -time 1)...")
    client_proc.stdin.write("submit ./tests/sleeper 5 -cores 1 -ram 128 -time 1 -prio 2\n")
    client_proc.stdin.flush()
    time.sleep(2.0)

    print("[E2E Lifecycle] Checking statuses of jobs 1, 2, and 3...")
    client_proc.stdin.write("status 1\n")
    client_proc.stdin.flush()
    time.sleep(0.3)

    client_proc.stdin.write("status 2\n")
    client_proc.stdin.flush()
    time.sleep(0.3)

    client_proc.stdin.write("status 3\n")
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

    sched_out, sched_err = sched_proc.communicate()
    print("----- SCHEDULER LOG OUTPUT -----")
    print(sched_out)

    # Assertions on client output
    assert "Job ID assigned: 1" in out
    assert "Job ID assigned: 2" in out
    assert "Job ID assigned: 3" in out

    assert "[Job 1] Status: COMPLETED" in out
    assert "[Job 2] Status: FAILED" in out
    assert "[Job 3] Status: FAILED" in out

    # Assertions on scheduler decision and state transition logging
    assert "[SCHEDULER] Job 1 -> Worker 1001" in sched_out
    assert "[SCHEDULER] Job 1 RUNNING -> COMPLETED" in sched_out
    assert "[SCHEDULER] Job 2 RUNNING -> FAILED" in sched_out
    assert "[SCHEDULER] Job 3 RUNNING -> FAILED" in sched_out

    print("[E2E Lifecycle] All 3 cluster binaries integration test PASSED successfully!")

if __name__ == '__main__':
    run_e2e_job_lifecycle_test()
