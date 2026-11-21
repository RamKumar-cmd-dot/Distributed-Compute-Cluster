import socket
import struct
import subprocess
import time
import os
import sys

def test_client_cron_jobs():
    sched_port = 18997
    disc_port = 19998

    print("=== RUNNING RECURRING CRON JOBS END-TO-END CLIENT INTEGRATION TESTS ===")

    # 1. Start scheduler
    sched_proc = subprocess.Popen(
        ['./scheduler', str(sched_port), 'FIFO', '-discovery-port', str(disc_port)],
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

    # 3. Start client logged in as cron_tester
    client_proc = subprocess.Popen(
        ['./client', '-discovery-port', str(disc_port), '-user', 'cron_tester'],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    time.sleep(0.5)

    try:
        commands = [
            "nodes",
            "submit ./tests/sleeper 1 -cores 1 -ram 64 -time 5 -prio 2 -every 2 -depends-on 1",
            "submit ./tests/sleeper 1 -cores 1 -ram 64 -time 5 -prio 2 -every 2",
            "sleep 3",
            "crons",
            "cancel-cron 1",
            "cancel-cron 1",
            "cancel-cron 999",
            "sleep 1",
            "quit"
        ]

        full_input = ""
        for cmd in commands:
            if cmd.startswith("sleep "):
                sec = float(cmd.split()[1])
                if full_input:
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

        # Verification 1: Rejection of -every combined with -depends-on
        assert "Cannot combine -every with -depends-on" in stdout, "Missing error when combining -every with -depends-on"

        # Verification 2: Cron template registration confirmation
        assert "Cron template registered." in stdout, "Cron registration confirmation missing"
        assert "Template ID assigned: 1" in stdout, "Template ID assignment confirmation missing"

        # Verification 3: Immediate injection event for run #1
        assert "[Event] Cron 1 injected Job 1 (run #1)." in stdout, "Run #1 injection event missing"

        # Verification 4: Periodic injection event for run #2
        assert "[Event] Cron 1 injected Job 2 (run #2)." in stdout, "Run #2 injection event missing"

        # Verification 5: crons command output
        assert "--- Cron Templates ---" in stdout, "crons header missing"
        assert "cron_tester" in stdout, "cron template user missing in crons output"
        assert "2s" in stdout, "cron interval missing in crons output"

        # Verification 6: cancel-cron 1 success
        assert "[Cron 1] Cron template 1 cancelled successfully." in stdout, "cancel-cron confirmation missing"

        # Verification 7: cancel-cron 1 already cancelled
        assert "already cancelled" in stdout, "cancel-cron already cancelled error missing"

        # Verification 8: cancel-cron 999 not found
        assert "not found" in stdout, "cancel-cron not found error missing"

        print("[TEST] Recurring cron jobs end-to-end integration test PASSED successfully!\n")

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
    test_client_cron_jobs()
