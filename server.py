"""
server.py - Lab 12: Distributed File System (NFS + HDFS protocol simulator)
Process 1: VFS / Metadata Manager + DataNode storage on local disk.

Features:
  * NFS-style File Handle: RPC LOOKUP allocates/returns a file handle (FH-xxxx)
  * HDFS-style chunk slicing: every file is split into CHUNK_SIZE chunks
  * 2x chunk replication across datanode_1/, datanode_2/, datanode_3/
  * Background replica monitor: detects under-replicated chunks when a DataNode
    fails and re-replicates them to a live DataNode automatically

Run: python server.py --port 8032 --data-dir storage
Protocol: newline-delimited JSON over TCP.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import sys
import threading
import time
import uuid

CHUNK_SIZE = 128
REPLICATION_FACTOR = 2
DATANODES = [1, 2, 3]


def now() -> float:
    return round(time.time(), 4)


def log(line: str, **kwargs) -> None:
    print(line, flush=True)


class VFS:
    def __init__(self, base_dir: str):
        self.base_dir = os.path.abspath(base_dir)
        self.metadata_path = os.path.join(self.base_dir, "metadata.json")
        self.lock = threading.RLock()
        self.files: dict[str, dict] = {}       # path -> {size, mtime, chunks}
        self.handles: dict[str, str] = {}      # fh -> path (chỉ mở trong phiên hiện tại)
        self.alive = {1: True, 2: True, 3: True}
        for dn in DATANODES:
            os.makedirs(self.dn_dir(dn), exist_ok=True)
        self._load_metadata()
        self.stop_event = threading.Event()
        self.monitor = threading.Thread(target=self._monitor_loop, daemon=True)
        self.monitor.start()

    # ------------------------------------------------------------------ #
    #  Persistent metadata (path -> size, mtime, chunks) on disk
    # ------------------------------------------------------------------ #
    def _load_metadata(self) -> None:
        if not os.path.isfile(self.metadata_path):
            return
        try:
            with open(self.metadata_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            self.files = data.get("files", {})
            log(f"[VFS] loaded metadata from {self.metadata_path}: "
                f"{len(self.files)} file(s)")
        except (OSError, ValueError) as exc:
            log(f"[VFS] cannot load metadata ({exc}) -> start with empty metadata")
            self.files = {}

    def _save_metadata(self) -> None:
        """Ghi metadata xuống đĩa (atomic) để restart server không mất dữ liệu."""
        os.makedirs(self.base_dir, exist_ok=True)
        tmp = self.metadata_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"files": self.files}, f, ensure_ascii=False, indent=2)
        os.replace(tmp, self.metadata_path)

    def _new_handle(self, path: str) -> str:
        """Cấp file handle mới cho một lần mở file và ghi vào bảng handle."""
        fh = "FH-" + uuid.uuid4().hex[:6].upper()
        while fh in self.handles:
            fh = "FH-" + uuid.uuid4().hex[:6].upper()
        self.handles[fh] = path
        return fh

    # ------------------------------------------------------------------ #
    #  DataNode helpers (simulated DataNodes = directories on disk)
    # ------------------------------------------------------------------ #
    def dn_dir(self, dn: int) -> str:
        return os.path.join(self.base_dir, f"datanode_{dn}")

    def chunk_path(self, dn: int, chunk_id: str) -> str:
        return os.path.join(self.dn_dir(dn), f"{chunk_id}.chunk")

    def write_chunk_to(self, dn: int, chunk_id: str, payload: bytes) -> None:
        os.makedirs(self.dn_dir(dn), exist_ok=True)
        with open(self.chunk_path(dn, chunk_id), "wb") as f:
            f.write(payload)

    def read_chunk_from(self, dn: int, chunk_id: str) -> bytes | None:
        path = self.chunk_path(dn, chunk_id)
        if not os.path.isfile(path):
            return None
        with open(path, "rb") as f:
            return f.read()

    # ------------------------------------------------------------------ #
    #  Replication / recovery
    # ------------------------------------------------------------------ #
    def _choose_replicas(self, chunk_index: int) -> list[int]:
        live = [d for d in DATANODES if self.alive[d]]
        if len(live) < REPLICATION_FACTOR:
            return live
        # deterministic spread across nodes, rotated by chunk index
        rotated = live[chunk_index % len(live):] + live[:chunk_index % len(live)]
        return sorted(rotated[:REPLICATION_FACTOR])

    def _monitor_loop(self) -> None:
        """Periodic replica monitor: re-replicate under-replicated chunks."""
        while not self.stop_event.wait(0.4):
            self.check_and_repair("MONITOR")

    def check_and_repair(self, source: str, verbose: bool = False) -> list[str]:
        repaired: list[str] = []
        with self.lock:
            for path, meta in sorted(self.files.items()):
                for idx, ch in enumerate(meta["chunks"]):
                    cid = ch["id"]
                    live_replicas = [d for d in ch["replicas"]
                                     if self.alive[d] and os.path.isfile(self.chunk_path(d, cid))]
                    dead_replicas = [d for d in ch["replicas"]
                                     if not self.alive[d] or not os.path.isfile(self.chunk_path(d, cid))]
                    if len(live_replicas) >= REPLICATION_FACTOR:
                        continue
                    if not live_replicas:
                        log(f"[REPLICA] !! chunk {cid} has ZERO live replicas -> DATA LOSS")
                        continue
                    payload = self.read_chunk_from(live_replicas[0], cid)
                    if payload is None:
                        continue
                    for dn in dead_replicas:
                        if len(live_replicas) >= REPLICATION_FACTOR:
                            break
                        if not self.alive[dn]:
                            continue
                        self.write_chunk_to(dn, cid, payload)
                        live_replicas.append(dn)
                        repaired.append(cid)
                        log(f"[REPLICA] [{source}] Under-replicated chunk {cid} ({path}) "
                            f"-> re-replicated DN{live_replicas[0]} -> DN{dn} | "
                            f"replicas now {['DN' + str(d) for d in sorted(set(live_replicas))]}")
                    # If the failed replica was on a dead node, pick any other live node
                    for dn in DATANODES:
                        if len(live_replicas) >= REPLICATION_FACTOR:
                            break
                        if self.alive[dn] and dn not in live_replicas:
                            self.write_chunk_to(dn, cid, payload)
                            live_replicas.append(dn)
                            repaired.append(cid)
                            log(f"[REPLICA] [{source}] Under-replicated chunk {cid} ({path}) "
                                f"-> re-replicated to spare DN{dn} | "
                                f"replicas now {['DN' + str(d) for d in sorted(set(live_replicas))]}")
                    ch["replicas"] = sorted(set(live_replicas))
            if repaired:
                self._save_metadata()
        return repaired

    def fail_datanode(self, dn: int) -> dict:
        with self.lock:
            self.alive[dn] = False
        shutil.rmtree(self.dn_dir(dn), ignore_errors=True)
        log(f"[FAULT] DataNode {dn} simulated FAILURE -> directory datanode_{dn}/ removed")
        return {"status": "OK", "failed_datanode": dn}

    # ------------------------------------------------------------------ #
    #  RPC handlers
    # ------------------------------------------------------------------ #
    def lookup(self, path: str) -> dict:
        with self.lock:
            meta = self.files.get(path)
            if not meta:
                log(f"[VFS] RPC LOOKUP path={path} -> NOT_FOUND")
                return {"status": "NOT_FOUND", "path": path}
            fh = self._new_handle(path)
            log(f"[VFS] RPC LOOKUP path={path} -> allocated fh={fh} size={meta['size']} mtime={meta['mtime']}")
            return {
                "status": "OK",
                "path": path,
                "fh": fh,
                "size": meta["size"],
                "mtime": meta["mtime"],
                "chunks": [{"id": c["id"], "size": c["size"],
                            "replicas": [f"DN{d}" for d in c["replicas"]]} for c in meta["chunks"]],
            }

    def create(self, path: str) -> dict:
        with self.lock:
            meta = {"size": 0, "mtime": now(), "chunks": []}
            self.files[path] = meta
            fh = self._new_handle(path)
            self._save_metadata()
            log(f"[VFS] RPC CREATE path={path} -> allocated fh={fh}")
            return {"status": "OK", "path": path, "fh": fh, "mtime": meta["mtime"]}

    def write(self, fh: str, data_b64: str) -> dict:
        import base64
        payload = base64.b64decode(data_b64)
        with self.lock:
            path = self.handles.get(fh)
            if not path:
                return {"status": "ERROR", "message": "EBADF unknown file handle"}
            meta = self.files[path]
            # delete old chunk files
            for old in meta["chunks"]:
                for dn in DATANODES:
                    try:
                        os.remove(self.chunk_path(dn, old["id"]))
                    except FileNotFoundError:
                        pass
            chunks = []
            slice_info = []
            for idx in range(0, max(len(payload), 1), CHUNK_SIZE):
                piece = payload[idx:idx + CHUNK_SIZE]
                cid = f"blk_{uuid.uuid4().hex[:8]}"
                replicas = self._choose_replicas(idx // CHUNK_SIZE)
                for dn in replicas:
                    self.write_chunk_to(dn, cid, piece)
                chunks.append({"id": cid, "size": len(piece), "replicas": replicas})
                slice_info.append(f"{cid}->{['DN' + str(d) for d in replicas]}")
            meta["chunks"] = chunks
            meta["size"] = len(payload)
            meta["mtime"] = now()
            self._save_metadata()
            log(f"[VFS] RPC WRITE fh={fh} path={path} size={len(payload)} "
                f"chunks={len(chunks)} (CHUNK_SIZE={CHUNK_SIZE}) replicas={REPLICATION_FACTOR}x | "
                + ", ".join(slice_info))
            return {"status": "OK", "fh": fh, "size": meta["size"], "mtime": meta["mtime"],
                    "chunks": len(chunks)}

    def read(self, fh: str) -> dict:
        import base64
        with self.lock:
            path = self.handles.get(fh)
            if not path:
                return {"status": "ERROR", "message": "EBADF unknown file handle"}
            meta = self.files[path]
            parts = []
            for c in meta["chunks"]:
                payload = None
                used = None
                for dn in c["replicas"]:
                    if self.alive[dn]:
                        payload = self.read_chunk_from(dn, c["id"])
                        if payload is not None:
                            used = dn
                            break
                if payload is None:
                    return {"status": "ERROR", "message": f"chunk {c['id']} unavailable"}
                parts.append(payload)
            data = b"".join(parts)
            log(f"[VFS] RPC READ fh={fh} path={path} -> {len(data)} bytes from {len(meta['chunks'])} chunks")
            return {"status": "OK", "fh": fh, "size": len(data),
                    "mtime": meta["mtime"], "data_b64": base64.b64encode(data).decode()}

    def getattr(self, fh: str) -> dict:
        with self.lock:
            path = self.handles.get(fh)
            if not path:
                return {"status": "ERROR", "message": "EBADF unknown file handle"}
            meta = self.files[path]
            log(f"[VFS] RPC GETATTR fh={fh} path={path} -> mtime={meta['mtime']} size={meta['size']}")
            return {"status": "OK", "fh": fh, "mtime": meta["mtime"], "size": meta["size"]}

    def close(self, fh: str) -> dict:
        with self.lock:
            path = self.handles.pop(fh, None)
            if path is None:
                log(f"[VFS] RPC CLOSE fh={fh} -> EBADF (handle không tồn tại hoặc đã đóng)")
                return {"status": "ERROR", "message": "EBADF unknown file handle"}
            log(f"[VFS] RPC CLOSE fh={fh} path={path} -> handle released (close-to-open boundary)")
            return {"status": "OK", "fh": fh, "released": True}

    def stat(self) -> dict:
        with self.lock:
            files_out = {}
            for path, meta in sorted(self.files.items()):
                files_out[path] = {
                    "size": meta["size"],
                    "mtime": meta["mtime"],
                    "chunks": [{"id": c["id"], "replicas": [f"DN{d}" for d in c["replicas"]],
                                "live": [f"DN{d}" for d in c["replicas"] if self.alive[d]]}
                               for c in meta["chunks"]],
                }
            dns = {f"DN{d}": "UP" if self.alive[d] else "DOWN" for d in DATANODES}
            return {"status": "OK", "datanodes": dns, "files": files_out, "open_handles": len(self.handles)}


def handle_rpc(vfs: VFS, req: dict) -> dict:
    op = req.get("op")
    if op == "LOOKUP":
        return vfs.lookup(req["path"])
    if op == "CREATE":
        return vfs.create(req["path"])
    if op == "WRITE":
        return vfs.write(req["fh"], req["data_b64"])
    if op == "READ":
        return vfs.read(req["fh"])
    if op == "GETATTR":
        return vfs.getattr(req["fh"])
    if op == "CLOSE":
        return vfs.close(req["fh"])
    if op == "STAT":
        return vfs.stat()
    if op == "FAULT_DATANODE":
        return vfs.fail_datanode(int(req["node"]))
    if op == "PING":
        return {"status": "OK"}
    return {"status": "ERROR", "message": f"unknown op {op}"}


def serve_client(conn: socket.socket, vfs: VFS) -> None:
    try:
        reader = conn.makefile("r", encoding="utf-8")
        for line in reader:
            line = line.strip()
            if not line:
                continue
            try:
                req = json.loads(line)
                resp = handle_rpc(vfs, req)
            except Exception as exc:
                resp = {"status": "ERROR", "message": str(exc)}
            conn.sendall((json.dumps(resp) + "\n").encode("utf-8"))
    except (ConnectionError, OSError):
        pass
    finally:
        conn.close()


def main(argv=None) -> int:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    parser = argparse.ArgumentParser(description="Lab 12 DFS VFS Server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8032)
    parser.add_argument("--data-dir", default="storage")
    args = parser.parse_args(argv)

    vfs = VFS(args.data_dir)
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind((args.host, args.port))
    listener.listen(16)
    log("=" * 76)
    log("  LAB 12 - DISTRIBUTED FILE SYSTEM (NFS VFS + HDFS CHUNK/REPLICATION)")
    log(f"  VFS/Metadata server listening on {args.host}:{args.port}")
    log(f"  Data dir={vfs.base_dir} | CHUNK_SIZE={CHUNK_SIZE} | REPLICATION_FACTOR={REPLICATION_FACTOR}")
    log("  DataNodes: datanode_1/, datanode_2/, datanode_3/ | replica monitor active")
    log("=" * 76, flush=True)
    try:
        while True:
            conn, _ = listener.accept()
            threading.Thread(target=serve_client, args=(conn, vfs), daemon=True).start()
    except KeyboardInterrupt:
        pass
    finally:
        vfs.stop_event.set()
        listener.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
