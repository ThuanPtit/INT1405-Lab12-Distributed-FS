"""
client.py - Lab 12 DFS Client with Close-to-Open caching + mtime TTL check.
Each client process talks to the VFS server over a real TCP socket.

Cache rules:
  * Local cache per file path: {data, mtime, expires_at}
  * Opening a file while cache is still fresh (now < expires_at) -> CACHE HIT
    (no RPC at all, no handle opened)
  * Otherwise -> RPC LOOKUP (get fresh file handle) + RPC GETATTR (size, mtime)
    - same mtime as cached -> CLOSE handle, refresh TTL, CACHE HIT (no data transfer)
    - different mtime -> RPC READ latest blocks, CLOSE handle (CACHE MISS/STALE)
  * WRITE invalidates the local cache entry (close-to-open coherence).
  * CLOSE on the server really removes the handle; a closed handle is rejected
    with EBADF on later READ/WRITE/GETATTR.
"""

from __future__ import annotations

import base64
import json
import socket
import time

CACHE_TTL_SECONDS = 1.0


class DFSClient:
    def __init__(self, name: str, host: str = "127.0.0.1", port: int = 8032, ttl: float = CACHE_TTL_SECONDS):
        self.name = name
        self.ttl = ttl
        self.sock = socket.create_connection((host, port), timeout=5.0)
        self.reader = self.sock.makefile("r", encoding="utf-8")
        self.cache: dict[str, dict] = {}

    def log(self, msg: str) -> None:
        print(f"[{self.name}] {msg}", flush=True)

    def rpc(self, op: str, **kwargs) -> dict:
        self.sock.sendall((json.dumps({"op": op, **kwargs}) + "\n").encode("utf-8"))
        line = self.reader.readline()
        if not line:
            raise ConnectionError("VFS server closed connection")
        return json.loads(line)

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass

    # ------------------------------------------------------------------ #
    #  Close-to-open caching
    # ------------------------------------------------------------------ #
    def open_file(self, path: str) -> tuple[str | None, bytes]:
        """Open file: returns (fh, data). fh is None when no server handle was needed."""
        cached = self.cache.get(path)
        now = time.time()
        if cached is not None and now < cached["expires_at"]:
            self.log(f"CACHE HIT (TTL valid, {cached['expires_at'] - now:.2f}s left) "
                     f"path={path} | mtime={cached['mtime']} | no RPC sent")
            return None, cached["data"]

        # Cache expired or absent -> LOOKUP for a new file handle, then GETATTR for mtime.
        r = self.rpc("LOOKUP", path=path)
        if r.get("status") != "OK":
            raise FileNotFoundError(path)
        fh = r["fh"]
        attr = self.rpc("GETATTR", fh=fh)
        if attr.get("status") != "OK":
            raise FileNotFoundError(path)
        server_mtime = attr["mtime"]

        if cached is not None and cached["mtime"] == server_mtime:
            self.rpc("CLOSE", fh=fh)
            cached["expires_at"] = time.time() + self.ttl
            self.log(f"CACHE HIT after mtime check path={path} | server mtime={server_mtime} unchanged "
                     f"| TTL refreshed | fh={fh} closed")
            return None, cached["data"]
        if cached is not None:
            self.log(f"CACHE STALE on reopen path={path} | cached mtime={cached['mtime']} "
                     f"!= server mtime={server_mtime} -> fetching latest chunks")

        rr = self.rpc("READ", fh=fh)
        data = base64.b64decode(rr["data_b64"])
        self.cache[path] = {"data": data, "mtime": rr["mtime"], "expires_at": time.time() + self.ttl}
        if cached is None:
            self.log(f"CACHE MISS path={path} | fetched {len(data)} bytes via fh={fh} | "
                     f"cached with TTL={self.ttl}s")
        else:
            self.log(f"CACHE REFRESHED path={path} | new mtime={rr['mtime']} | content='{data.decode(errors='replace')}'")
        return fh, data

    def read_text(self, path: str) -> str:
        fh, data = self.open_file(path)
        self.log(f"READ path={path} -> '{data.decode(errors='replace')}'")
        if fh is not None:
            self.rpc("CLOSE", fh=fh)
        return data.decode(errors="replace")

    def write_text(self, path: str, content: str) -> None:
        payload = content.encode()
        r = self.rpc("LOOKUP", path=path)
        if r["status"] == "OK":
            fh = r["fh"]
        else:
            fh = self.rpc("CREATE", path=path)["fh"]
            self.log(f"LOOKUP miss -> CREATE path={path} fh={fh}")
        w = self.rpc("WRITE", fh=fh, data_b64=base64.b64encode(payload).decode())
        self.rpc("CLOSE", fh=fh)
        # Close-to-open: local cache invalidated after own write
        self.cache.pop(path, None)
        self.log(f"WRITE path={path} size={w.get('size')} mtime={w.get('mtime')} | local cache invalidated")

    def write_bytes(self, path: str, payload: bytes, label: str = "") -> dict:
        r = self.rpc("LOOKUP", path=path)
        if r["status"] == "OK":
            fh = r["fh"]
        else:
            fh = self.rpc("CREATE", path=path)["fh"]
        w = self.rpc("WRITE", fh=fh, data_b64=base64.b64encode(payload).decode())
        self.rpc("CLOSE", fh=fh)
        self.cache.pop(path, None)
        self.log(f"WRITE {label} path={path} size={len(payload)} chunks={w.get('chunks')} "
                 f"mtime={w.get('mtime')} | replicated 2x")
        return w
