import socket
import struct
import subprocess
import time
import os
import sys

def test_dependencies_and_groups():
    sched_port = 18890
    disc_port = 19998

    print("=== RUNNING DAY 8 DEPENDENCY, GROUP & CASCADE CANCEL TEST SUITE ===")
    sched_proc = subprocess.Popen(
        ['./scheduler', str(sched_port), 'FIFO', '-discovery-port', str(disc_port)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    time.sleep(0.5)

    worker_proc = subprocess.Popen(
        ['./worker', '-cores', '4', '-ram', '4096', '-discovery-port', str(disc_port)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    time.sleep(0.5)

    client_proc = subprocess.Popen(
        ['./client', '-discovery-port', str(disc_port), '-user', 'dep_user'],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    time.sleep(0.5)

    try:
        # --- TEST 1: Rejection of invalid dependencies at submit time ---
        print("[TEST 1] Testing rejection of non-existent job and group dependencies...")
        client_proc.stdin.write("submit ./tests/hello -cores 1 -ram 128 -time 5 -prio 2 -depends-on 999\n")
        client_proc.stdin.flush()
        time.sleep(0.3)

        client_proc.stdin.write("submit ./tests/hello -cores 1 -ram 128 -time 5 -prio 2 -depends-on g99\n")
        client_proc.stdin.flush()
        time.sleep(0.3)

        # --- TEST 2: Basic dependency satisfaction (Job 2 WAITING on Job 1) ---
        print("[TEST 2] Testing basic dependency satisfaction (Job 2 WAITING -> QUEUED -> RUNNING)...")
        client_proc.stdin.write("submit ./tests/sleeper 1 -cores 1 -ram 128 -time 5 -prio 2\n")
        client_proc.stdin.write("submit ./tests/hello -cores 1 -ram 128 -time 5 -prio 2 -depends-on 1\n")
        client_proc.stdin.flush()
        time.sleep(0.3)

        client_proc.stdin.write("status 2\n")
        client_proc.stdin.flush()
        time.sleep(1.5)

        client_proc.stdin.write("status 2\n")
        client_proc.stdin.flush()
        time.sleep(0.3)

        # --- TEST 3: Group dependencies (-group <id> and -depends-on g<id>) ---
        print("[TEST 3] Testing group dependencies (Job 5 waiting on g1: Job 3 & Job 4)...")
        client_proc.stdin.write("submit ./tests/sleeper 1 -cores 1 -ram 128 -time 5 -prio 2 -group 1\n")
        client_proc.stdin.flush()
        time.sleep(0.3)

        client_proc.stdin.write("submit ./tests/hello -cores 1 -ram 128 -time 5 -prio 2 -group 1\n")
        client_proc.stdin.flush()
        time.sleep(0.3)

        client_proc.stdin.write("submit ./tests/hello -cores 1 -ram 128 -time 5 -prio 2 -depends-on g1\n")
        client_proc.stdin.flush()
        time.sleep(0.3)

        client_proc.stdin.write("status 5\n")
        client_proc.stdin.flush()
        time.sleep(2.5)

        client_proc.stdin.write("status 5\n")
        client_proc.stdin.flush()
        time.sleep(0.3)

        # --- TEST 4: Cascade cancel on dependency failure (segfault) ---
        print("[TEST 4] Testing cascade cancel on dependency failure (Job 6 crashes -> Job 7 cancelled)...")
        client_proc.stdin.write("submit ./tests/segfault -cores 1 -ram 128 -time 5 -prio 2\n")
        client_proc.stdin.write("submit ./tests/hello -cores 1 -ram 128 -time 5 -prio 2 -depends-on 6\n")
        client_proc.stdin.flush()
        time.sleep(1.2)

        client_proc.stdin.write("status 7\n")
        client_proc.stdin.flush()
        time.sleep(0.3)

        # --- TEST 5: Cascade cancel on user cancellation ---
        print("[TEST 5] Testing cascade cancel on user cancellation (Job 8 cancelled -> Job 9 cancelled)...")
        client_proc.stdin.write("submit ./tests/sleeper 10 -cores 1 -ram 128 -time 15 -prio 2\n")
        client_proc.stdin.flush()
        time.sleep(0.3)

        client_proc.stdin.write("submit ./tests/hello -cores 1 -ram 128 -time 5 -prio 2 -depends-on 8\n")
        client_proc.stdin.flush()
        time.sleep(0.3)

        client_proc.stdin.write("cancel 8\n")
        client_proc.stdin.flush()
        time.sleep(0.5)

        client_proc.stdin.write("status 9\n")
        client_proc.stdin.flush()
        time.sleep(0.3)

        # --- TEST 6: Transitive / Multi-hop cascade cancellation ---
        print("[TEST 6] Testing transitive cascade cancel (Job 10 cancelled -> Job 11 and Job 12 cancelled)...")
        client_proc.stdin.write("submit ./tests/sleeper 10 -cores 1 -ram 128 -time 15 -prio 2\n")
        client_proc.stdin.flush()
        time.sleep(0.3)

        client_proc.stdin.write("submit ./tests/sleeper 10 -cores 1 -ram 128 -time 15 -prio 2 -depends-on 10\n")
        client_proc.stdin.flush()
        time.sleep(0.3)

        client_proc.stdin.write("submit ./tests/hello -cores 1 -ram 128 -time 5 -prio 2 -depends-on 11\n")
        client_proc.stdin.flush()
        time.sleep(0.3)

        client_proc.stdin.write("cancel 10\n")
        client_proc.stdin.flush()
        time.sleep(0.5)

        client_proc.stdin.write("status 11\n")
        client_proc.stdin.flush()
        time.sleep(0.3)

        client_proc.stdin.write("status 12\n")
        client_proc.stdin.flush()
        time.sleep(0.3)

        client_proc.stdin.write("exit\n")
        client_proc.stdin.flush()

        out, err = client_proc.communicate(timeout=6)
        print("----- CLIENT INTEGRATION OUTPUT -----")
        print(out)

    finally:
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

    # --- VERIFY ASSERTIONS ---
    # Test 1
    assert "Dependency Job 999 does not exist" in out, "Job 999 non-existent rejection missing"
    assert "Dependency group g99 does not exist" in out, "Group g99 non-existent rejection missing"

    # Test 2
    assert "Job submitted (WAITING on Job 1)." in out, "Job 2 WAITING on Job 1 missing"
    assert "[Event] Job 2 moved from WAITING to QUEUED (dependency satisfied)." in out, "Job 2 dependency satisfied event missing"

    # Test 3
    assert "Job submitted (WAITING on Jobs" in out or "Job submitted (WAITING on Job 3" in out, "Job 5 group waiting submit missing"
    assert "[Event] Job 5 moved from WAITING to QUEUED (dependency satisfied)." in out, "Job 5 dependency satisfied event missing"

    # Test 4
    assert "[Event] Job 6 FAILED" in out, "Job 6 failure event missing"
    assert "[Event] Job 7 CANCELLED (dependency Job 6 failed)." in out, "Job 7 cascade cancel event missing"
    assert "Dependency Job 6 failed" in out, "Job 7 diagnosis missing"

    # Test 5
    assert "[Event] Job 8 CANCELLED" in out, "Job 8 cancellation event missing"
    assert "[Event] Job 9 CANCELLED (dependency Job 8 cancelled)." in out, "Job 9 cascade cancel event missing"
    assert "Dependency Job 8 cancelled" in out, "Job 9 diagnosis missing"

    # Test 6
    assert "[Event] Job 11 CANCELLED (dependency Job 10 cancelled)." in out, "Job 11 cascade cancel missing"
    assert "[Event] Job 12 CANCELLED (dependency Job 11 cancelled)." in out, "Job 12 multi-hop cascade cancel missing"

    print("=== ALL DEPENDENCY, GROUP & CASCADE CANCEL TESTS PASSED SUCCESSFULLY! ===")

if __name__ == "__main__":
    test_dependencies_and_groups()
