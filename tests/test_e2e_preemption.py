import socket
import struct
import subprocess
import time
import os
import sys

def test_client_preemption():
    sched_port = 18995
    disc_port = 19996

    print("=== RUNNING PREEMPTION END-TO-END CLIENT INTEGRATION TESTS ===")

    # 1. Start scheduler
    sched_proc = subprocess.Popen(
        ['./scheduler', str(sched_port), 'PRIORITY', '-discovery-port', str(disc_port)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    time.sleep(0.5)

    # 2. Start worker with 2 cores
    worker_proc = subprocess.Popen(
        ['./worker', '-cores', '2', '-ram', '2048', '-discovery-port', str(disc_port)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    time.sleep(0.5)

    # 3. Start client logged in as lordz
    client_proc = subprocess.Popen(
        ['./client', '-discovery-port', str(disc_port), '-user', 'lordz'],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    time.sleep(0.5)

    try:
        commands = [
            "nodes",
            "submit ./tests/sleeper 4 -cores 2 -ram 500 -time 15 -prio 2 -preemptible",
            "sleep 1",
            "status 1",
            "submit ./tests/hello -cores 2 -ram 500 -time 10 -prio 1",
            "sleep 5",
            "status 1",
            "status 2",
            "quit"
        ]

        full_input = ""
        for cmd in commands:
            if cmd.startswith("sleep "):
                sec = float(cmd.split()[1])
                full_input += f"\n"
                # send commands so far
                client_proc.stdin.write(full_input)
                client_proc.stdin.flush()
                full_input = ""
                time.sleep(sec)
            else:
                full_input += cmd + "\n"

        if full_input:
            client_proc.stdin.write(full_input)
            client_proc.stdin.flush()

        stdout, stderr = client_proc.communicate(timeout=10)

        print("----- CLIENT OUTPUT -----")
        print(stdout)

        sched_proc.terminate()
        worker_proc.terminate()
        s_out, s_err = sched_proc.communicate(timeout=2)
        w_out, w_err = worker_proc.communicate(timeout=2)

        print("----- SCHEDULER LOG OUTPUT -----")
        print(s_out)

        # Verification 1: Job 1 submitted and assigned ID 1
        assert "Job ID assigned: 1" in stdout, "Job 1 submission confirmation missing"

        # Verification 2: Job 1 started running
        assert "[Event] Job 1 RUNNING on Worker 1001." in stdout, "Job 1 RUNNING event missing"

        # Verification 3: Job 2 submitted and assigned ID 2
        assert "Job ID assigned: 2" in stdout, "Job 2 submission confirmation missing"

        # Verification 4: Preemption event for Job 1
        assert "[Event] Job 1 preempted by Job 2, moved back to QUEUED." in stdout, "Preemption event missing"

        # Verification 5: Job 2 started and completed
        assert "[Event] Job 2 RUNNING on Worker 1001." in stdout, "Job 2 RUNNING event missing"
        assert "[Event] Job 2 COMPLETED successfully." in stdout, "Job 2 COMPLETED event missing"

        # Verification 6: Job 1 resumed and completed
        assert "[Event] Job 1 COMPLETED successfully." in stdout, "Job 1 resumption/completion event missing"

        # Verification 7: Scheduler log verified preemption decision
        assert "[SCHEDULER] Job 2 preempted Job 1 on Worker 1001" in s_out, "Scheduler preemption log missing"

        print("[TEST] Client preemption and asynchronous event flow PASSED successfully!\n")

    finally:
        for p in [client_proc, worker_proc, sched_proc]:
            try:
                p.terminate()
                p.wait(timeout=1)
            except Exception:
                try:
                    p.kill()
                except Exception:
                    pass

if __name__ == '__main__':
    test_client_preemption()
