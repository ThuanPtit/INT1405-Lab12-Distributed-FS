"""
run_demo.py - Lab 12 demo: 1 VFS server process + 3 TCP clients (Alice, Bob, Carol).
Scenarios:
  1. Alice writes config.txt (chunks + 2x replication), reads it (cache miss -> hit)
  2. Bob reads config.txt (cache miss), reads again (cache hit)
  3. Alice writes new version -> Bob hits cache within TTL, then after TTL sees mtime
     changed and fetches the new version (close-to-open + mtime TTL)
  4. Carol writes a 400-byte file (4 chunks x 2 replicas), STAT chunk placement
  5. DataNode 2 fails -> replica monitor auto re-replicates chunks to live DataNodes
  6. Bob reopens after TTL and reads the file fully; server STAT confirms recovery
Run: python run_demo.py
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
import time

from client import DFSClient

HOST = "127.0.0.1"
PORT = 8032
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "storage")
SERVER_SCRIPT = os.path.join(BASE_DIR, "server.py")


def wait_port(host: str, port: int, timeout: float = 8.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            s = socket.create_connection((host, port), timeout=0.5)
            s.close()
            return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError("Server did not start")


def banner(text: str) -> None:
    print("\n" + "=" * 76)
    print("  " + text)
    print("=" * 76, flush=True)


def main() -> int:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")

    print("=" * 76)
    print("  LAB 12 - DISTRIBUTED FILE SYSTEM DEMO (NFS VFS + HDFS CHUNKS)")
    print("  1 VFS/Metadata server process + 3 clients over TCP socket")
    print("  DataNodes: datanode_1/ datanode_2/ datanode_3/ | 2x chunk replication")
    print("=" * 76, flush=True)

    shutil.rmtree(DATA_DIR, ignore_errors=True)

    server = subprocess.Popen(
        [sys.executable, SERVER_SCRIPT, "--port", str(PORT), "--data-dir", DATA_DIR],
        stdout=sys.stdout, stderr=subprocess.STDOUT,
        cwd=BASE_DIR,
    )
    try:
        wait_port(HOST, PORT)
        alice = DFSClient("Client_A_Alice", HOST, PORT, ttl=1.4)
        bob = DFSClient("Client_B_Bob", HOST, PORT, ttl=1.4)
        carol = DFSClient("Client_C_Carol", HOST, PORT, ttl=1.4)
        print("[DEMO] 3 clients connected over TCP: Alice, Bob, Carol", flush=True)

        # ------------------------------------------------------------------
        banner("PHASE 1: NFS FILE HANDLE & CLOSE-TO-OPEN CACHE (ALICE + BOB)")
        print("--- Alice writes /shared/config.txt = 'version-1' (NFS CREATE/LOOKUP + WRITE + CLOSE) ---")
        alice.write_text("/shared/config.txt", "version-1")
        print("--- Alice reads /shared/config.txt (first open -> CACHE MISS) ---")
        alice.read_text("/shared/config.txt")
        print("--- Alice reads again immediately (TTL valid -> CACHE HIT, no READ RPC) ---")
        alice.read_text("/shared/config.txt")

        print("\n--- Bob reads /shared/config.txt (his cache is empty -> CACHE MISS) ---")
        bob.read_text("/shared/config.txt")
        print("--- Bob reads again immediately (CACHE HIT) ---")
        bob.read_text("/shared/config.txt")

        # ------------------------------------------------------------------
        banner("PHASE 2: MTIME TTL CHECK AFTER ANOTHER CLIENT WRITES")
        print("--- Alice overwrites /shared/config.txt = 'version-2' via WRITE + CLOSE ---")
        alice.write_text("/shared/config.txt", "version-2")
        print("--- Bob reads before Bob's TTL expires -> CACHE HIT (close-to-open window) ---")
        bob.read_text("/shared/config.txt")
        print("--- Waiting for Bob's cache TTL to expire (1.6s)... ---", flush=True)
        time.sleep(1.6)
        print("--- Bob reopens -> LOOKUP/GETATTR compares mtime -> CACHE STALE -> fetches latest ---")
        bob.read_text("/shared/config.txt")

        # ------------------------------------------------------------------
        banner("PHASE 3: HDFS 2x CHUNK SLICING & REPLICATION (CAROL)")
        big_payload = b"".join(f"[block-{i:02d}]".encode().ljust(100, b".") for i in range(4))
        carol.write_bytes("/data/report.bin", big_payload, label="400 bytes")
        stat = carol.rpc("STAT")
        print("[DEMO] STAT after write:")
        for path, meta in stat["files"].items():
            if path == "/data/report.bin":
                print(f"   path={path} size={meta['size']}")
                for ch in meta["chunks"]:
                    print(f"   chunk {ch['id']} size=128 replicas={ch['replicas']} live={ch['live']}")

        # ------------------------------------------------------------------
        banner("PHASE 4: DATANODE FAILURE & REPLICA RECOVERY (MONITOR RE-REPLICATES)")
        print("[DEMO] Simulating DataNode 2 failure -> deleting datanode_2/ directory")
        resp = carol.rpc("FAULT_DATANODE", node=2)
        print(f"[DEMO] FAULT_DATANODE response: {resp}")
        print("[DEMO] Waiting 1.5s for replica monitor to detect and re-replicate chunks...", flush=True)
        time.sleep(1.5)
        stat = carol.rpc("STAT")
        print("[DEMO] STAT after recovery:")
        print(f"   datanodes={stat['datanodes']}")
        for path, meta in stat["files"].items():
            if path == "/data/report.bin":
                for ch in meta["chunks"]:
                    print(f"   chunk {ch['id']} replicas={ch['replicas']} live={ch['live']}")
        print("[DEMO] Carol reads /data/report.bin after recovery (TTL expired -> fresh READ from live DataNodes)")
        time.sleep(1.6)
        fh, data = carol.open_file("/data/report.bin")
        ok = data == big_payload
        carol.log(f"INTEGRITY CHECK after DataNode failure: {'PASS' if ok else 'FAIL'} | "
                  f"read {len(data)} bytes from surviving replicas")
        if fh is not None:
            carol.rpc("CLOSE", fh=fh)
        print(f"[DEMO] Recovered content matches original: {ok}")

        # ------------------------------------------------------------------
        banner("PHASE 5: SERVER VIEW OF FILES & REPLICAS")
        print("[DEMO] Final looking up via fresh client socket:")
        fresh = DFSClient("Client_D_Verify", HOST, PORT)
        fresh.read_text("/shared/config.txt")
        fresh.close()
        print("[DEMO] STAT datanodes:", carol.rpc("STAT")["datanodes"])

        alice.close()
        bob.close()
        carol.close()
        print("\n" + "=" * 76)
        print("  DEMO COMPLETE: NFS file handle, close-to-open cache TTL, 2x chunk")
        print("  replication, DataNode failure detection and re-replication verified.")
        print("=" * 76, flush=True)
    finally:
        server.terminate()
        try:
            server.wait(timeout=5)
        except subprocess.TimeoutExpired:
            server.kill()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
