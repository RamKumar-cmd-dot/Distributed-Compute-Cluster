import socket
import struct
import subprocess
import time
import os
import sys
import shutil

def test_executable_caching_and_transfer():
    sched_port = 18895
    disc_port = 19999
    test_cache_dir = f"/tmp/osn_day9_cache_{os.getpid()}"

    if os.path.exists(test_cache_dir):
        shutil.rmtree(test_cache_dir, ignore_errors=True)
    os.makedirs(test_cache_dir, exist_ok=True)

    print("=== RUNNING DAY 9 EXECUTABLE CACHING & TRANSFER INTEGRATION TESTS ===")

    sched_proc = subprocess.Popen(
        ['./scheduler', str(sched_port), 'FIFO', '-discovery-port', str(disc_port)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    time.sleep(0.5)

    worker_env = dict(os.environ)
    worker_env["OSN_CACHE_DIR"] = test_cache_dir

    worker_proc = subprocess.Popen(
        ['./worker', '-cores', '4', '-ram', '4096', '-discovery-port', str(disc_port)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=worker_env
    )
    time.sleep(0.5)

    client_proc = subprocess.Popen(
        ['./client', '-discovery-port', str(disc_port), '-user', 'cache_user'],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    time.sleep(0.5)

    # Prepare a modified hello binary to test content-based hashing
    mod_bin_path = "tests/hello_day9_mod"
    with open("tests/hello", "rb") as src:
        bin_data = bytearray(src.read())
    # Append trailing dummy bytes (valid ELF ignores padding at end)
    bin_data.extend(b"\x00\x00\x00\x00_OSN_CACHE_TEST_PAD_")
    with open(mod_bin_path, "wb") as dst:
        dst.write(bin_data)
    os.chmod(mod_bin_path, 0o755)

    try:
        # --- TEST 1: Initial submission with full over-the-wire binary transfer ---
        print("[TEST 1] Testing first submission: full over-the-wire binary transfer...")
        client_proc.stdin.write("submit ./tests/hello -cores 1 -ram 128 -time 5 -prio 2\n")
        client_proc.stdin.flush()
        time.sleep(1.2)

        client_proc.stdin.write("status 1\n")
        client_proc.stdin.flush()
        time.sleep(0.3)

        # Check worker cache directory for cached hello binary
        cached_files_1 = [f for f in os.listdir(test_cache_dir) if f.startswith("hello_")]
        assert len(cached_files_1) >= 1, f"Expected hello in {test_cache_dir}, found: {os.listdir(test_cache_dir)}"
        print(f"  Worker stored binary in cache: {cached_files_1[0]}")

        # --- TEST 2: Second submission of identical program -> cache hit ---
        print("[TEST 2] Testing second submission of same program: tiny cache-hit message...")
        client_proc.stdin.write("submit ./tests/hello -cores 1 -ram 128 -time 5 -prio 2\n")
        client_proc.stdin.flush()
        time.sleep(1.2)

        client_proc.stdin.write("status 2\n")
        client_proc.stdin.flush()
        time.sleep(0.3)

        # Cache directory should still only have 1 version of hello
        cached_files_2 = [f for f in os.listdir(test_cache_dir) if f.startswith("hello_")]
        assert len(cached_files_2) == 1, f"Expected 1 hello binary in cache, found: {cached_files_2}"

        # --- TEST 3: Modified binary -> new SHA-1 hash -> new transfer ---
        print("[TEST 3] Testing modified binary: new SHA-1 hash triggers fresh binary transfer...")
        client_proc.stdin.write(f"submit ./{mod_bin_path} -cores 1 -ram 128 -time 5 -prio 2\n")
        client_proc.stdin.flush()
        time.sleep(1.2)

        client_proc.stdin.write("status 3\n")
        client_proc.stdin.flush()
        time.sleep(0.3)

        cached_mod_files = [f for f in os.listdir(test_cache_dir) if "hello_day9_mod" in f]
        assert len(cached_mod_files) >= 1, f"Expected hello_day9_mod in cache, found: {os.listdir(test_cache_dir)}"
        print(f"  Worker stored modified binary in cache: {cached_mod_files[0]}")

        # --- TEST 4: Deleted cached file -> worker reports cache miss -> auto re-transfer ---
        print("[TEST 4] Testing deleted cached file: worker cache miss reports to scheduler and re-transfers...")
        # Delete original hello from worker cache
        for f in cached_files_1:
            fpath = os.path.join(test_cache_dir, f)
            if os.path.exists(fpath):
                os.unlink(fpath)
        assert len([f for f in os.listdir(test_cache_dir) if f.startswith("hello_") and "mod" not in f]) == 0

        # Submit hello again. Scheduler sends cache-hit, worker reports miss, scheduler re-transfers and completes!
        client_proc.stdin.write("submit ./tests/hello -cores 1 -ram 128 -time 5 -prio 2\n")
        client_proc.stdin.flush()
        time.sleep(2.0)

        client_proc.stdin.write("status 4\n")
        client_proc.stdin.flush()
        time.sleep(0.3)

        # Worker should have re-acquired the file
        restored = [f for f in os.listdir(test_cache_dir) if f.startswith("hello_") and "mod" not in f]
        assert len(restored) >= 1, f"Expected hello re-acquired in cache, found: {os.listdir(test_cache_dir)}"
        print(f"  Cache miss recovery confirmed, restored file: {restored[0]}")

        # --- TEST 5: Bare PATH command (ls) -> no cache or transfer ---
        print("[TEST 5] Testing bare PATH command: runs without file transfer or caching...")
        client_proc.stdin.write("submit ls -cores 1 -ram 128 -time 5 -prio 2\n")
        client_proc.stdin.flush()
        time.sleep(1.2)

        client_proc.stdin.write("status 5\n")
        client_proc.stdin.flush()
        time.sleep(0.3)

        client_proc.stdin.write("exit\n")
        client_proc.stdin.flush()

        client_out, client_err = client_proc.communicate(timeout=6)
        print("----- CLIENT OUTPUT -----")
        print(client_out)

    finally:
        if os.path.exists(mod_bin_path):
            try:
                os.unlink(mod_bin_path)
            except:
                pass
        client_proc.kill()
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

        if os.path.exists(test_cache_dir):
            shutil.rmtree(test_cache_dir, ignore_errors=True)

    # --- VERIFY LOGS AND ASSERTIONS ---
    # Test 1: Full transfer logged
    assert "sent ./tests/hello (" in sched_out, "Full binary transfer log missing from scheduler"
    assert "Job 1: sent ./tests/hello" in sched_out, "Job 1 transfer log missing"

    # Test 2: Cache hit logged
    assert "already cached (" in sched_out, "Cache hit log missing from scheduler"
    assert "not sending" in sched_out, "'not sending' cache hit log missing"

    # Test 3: Modified binary transfer logged
    assert "sent ./tests/hello_day9_mod (" in sched_out, "Modified binary transfer log missing"

    # Test 4: Cache miss reported and re-transferred
    assert "reported cache miss for Job 4" in sched_out, "Cache miss report log missing"

    # Test 5: All jobs reached COMPLETED
    assert "[Job 1] Status: COMPLETED" in client_out, "Job 1 did not complete"
    assert "[Job 2] Status: COMPLETED" in client_out, "Job 2 did not complete"
    assert "[Job 3] Status: COMPLETED" in client_out, "Job 3 did not complete"
    assert "[Job 4] Status: COMPLETED" in client_out, "Job 4 did not complete"
    assert "[Job 5] Status: COMPLETED" in client_out, "Job 5 did not complete"

    print("=== ALL DAY 9 EXECUTABLE CACHING & TRANSFER TESTS PASSED! ===")

if __name__ == "__main__":
    test_executable_caching_and_transfer()
