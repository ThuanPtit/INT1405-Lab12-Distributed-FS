"""test_lab12.py - Automated tests for Lab 12 DFS (real server subprocess + socket clients)."""

import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest

from client import DFSClient

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SERVER_SCRIPT = os.path.join(BASE_DIR, "server.py")


def wait_port(host, port, timeout=8.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            s = socket.create_connection((host, port), timeout=0.5)
            s.close()
            return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError("server did not start")


def start_server(port, data_dir):
    proc = subprocess.Popen(
        [sys.executable, SERVER_SCRIPT, "--port", str(port), "--data-dir", data_dir],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=BASE_DIR,
    )
    wait_port("127.0.0.1", port)
    return proc


def stop_server(proc):
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()


class TestLab12(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data_dir = tempfile.mkdtemp(prefix="lab12_dfs_")
        cls.port = 8042
        cls.server = start_server(cls.port, cls.data_dir)

    @classmethod
    def tearDownClass(cls):
        stop_server(cls.server)
        shutil.rmtree(cls.data_dir, ignore_errors=True)

    def test_01_lookup_and_file_handle(self):
        c = DFSClient("T1", "127.0.0.1", self.port)
        self.assertEqual(c.rpc("LOOKUP", path="/no/such/file")["status"], "NOT_FOUND")
        c.write_text("/a.txt", "hello")
        r = c.rpc("LOOKUP", path="/a.txt")
        self.assertEqual(r["status"], "OK")
        self.assertTrue(r["fh"].startswith("FH-"))
        # GETATTR on the handle returns metadata.
        attr = c.rpc("GETATTR", fh=r["fh"])
        self.assertEqual(attr["status"], "OK")
        self.assertEqual(attr["size"], 5)
        c.rpc("CLOSE", fh=r["fh"])
        c.close()

    def test_02_chunk_slicing_and_2x_replication(self):
        c = DFSClient("T2", "127.0.0.1", self.port)
        payload = b"x" * 400
        c.write_bytes("/big.bin", payload)
        st = c.rpc("STAT")["files"]["/big.bin"]
        self.assertEqual(len(st["chunks"]), 4)  # 128 * 4 >= 400
        for ch in st["chunks"]:
            self.assertEqual(len(ch["replicas"]), 2)
        fh = c.rpc("LOOKUP", path="/big.bin")["fh"]
        rr = c.rpc("READ", fh=fh)
        self.assertEqual(rr["size"], 400)
        c.rpc("CLOSE", fh=fh)
        c.close()

    def test_03_close_to_open_cache_and_mtime_ttl(self):
        a = DFSClient("A", "127.0.0.1", self.port, ttl=0.5)
        b = DFSClient("B", "127.0.0.1", self.port, ttl=0.5)
        a.write_text("/cache.txt", "v1")
        self.assertEqual(b.read_text("/cache.txt"), "v1")
        # within TTL -> cache hit returns old value even after write
        a.write_text("/cache.txt", "v2")
        self.assertEqual(b.read_text("/cache.txt"), "v1")
        time.sleep(0.7)
        self.assertEqual(b.read_text("/cache.txt"), "v2")
        a.close()
        b.close()

    def test_04_datanode_failure_and_rereplication(self):
        c = DFSClient("T4", "127.0.0.1", self.port, ttl=0.1)
        c.write_bytes("/recover.bin", b"z" * 300)
        before = c.rpc("STAT")["files"]["/recover.bin"]["chunks"]
        c.rpc("FAULT_DATANODE", node=2)
        time.sleep(1.2)
        after = c.rpc("STAT")["files"]["/recover.bin"]["chunks"]
        dn_status = c.rpc("STAT")["datanodes"]
        self.assertEqual(dn_status["DN2"], "DOWN")
        for ch in after:
            self.assertNotIn("DN2", ch["live"])
            self.assertGreaterEqual(len(ch["live"]), 2)
        self.assertNotEqual(len(before), 0)
        c.close()

    def test_05_close_releases_handle(self):
        """CLOSE phải thực sự giải phóng handle: dùng lại handle đã đóng -> EBADF."""
        c = DFSClient("T5", "127.0.0.1", self.port)
        c.write_text("/close.txt", "data")
        fh = c.rpc("LOOKUP", path="/close.txt")["fh"]
        self.assertEqual(c.rpc("READ", fh=fh)["status"], "OK")
        closed = c.rpc("CLOSE", fh=fh)
        self.assertEqual(closed["status"], "OK")
        self.assertEqual(c.rpc("READ", fh=fh)["status"], "ERROR")
        self.assertEqual(c.rpc("GETATTR", fh=fh)["status"], "ERROR")
        self.assertEqual(c.rpc("CLOSE", fh=fh)["status"], "ERROR")
        c.close()

    def test_06_metadata_survives_server_restart(self):
        """Restart server: metadata nạp lại từ đĩa, LOOKUP + READ vẫn đọc được tệp cũ."""
        data_dir = tempfile.mkdtemp(prefix="lab12_dfs_restart_")
        port1, port2 = 8043, 8044
        proc = start_server(port1, data_dir)
        try:
            c = DFSClient("R1", "127.0.0.1", port1)
            c.write_text("/persist.txt", "con-sau-restart")
            c.close()
        finally:
            stop_server(proc)

        proc2 = start_server(port2, data_dir)
        try:
            c2 = DFSClient("R2", "127.0.0.1", port2)
            r = c2.rpc("LOOKUP", path="/persist.txt")
            self.assertEqual(r["status"], "OK")
            self.assertEqual(c2.read_text("/persist.txt"), "con-sau-restart")
            c2.close()
        finally:
            stop_server(proc2)
            shutil.rmtree(data_dir, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
