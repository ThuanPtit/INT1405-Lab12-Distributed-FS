# LAB 12 — Distributed File System (NFS / HDFS Simulator)

## 1. Thông tin trường, khoa và sinh viên

- **Khoa:** Công nghệ Thông tin 2
- **Trường:** Học viện Công nghệ Bưu chính Viễn thông – Phân viện Thành phố Hồ Chí Minh
- **Mã sinh viên:** N23DCCN059
- **Họ và tên:** Lê Bá Thuần
- **Email:** n23dccn059@student.ptithcm.edu.vn

## 2. Thông tin học phần

- **Mã học phần:** INT1405
- **Tên học phần:** Hệ thống Phân tán (Distributed Systems)

## 3. Bài giảng

Lecture 12 – Distributed File Systems.

## 4. Chương sách

Tanenbaum & van Steen – Chapter 11 và Course Review.

## 5. Chủ đề kiến thức

Hệ thống tệp phân tán (DFS), NFS File Handles, Close-to-Open Caching với TTL và HDFS Chunk Replication.

## 6. Mô tả bài tập được giao

Xây dựng hệ thống mô phỏng tệp phân tán bao gồm Socket-based VFS/Metadata Server và ba Client.

Triển khai:

**NFS/VFS:**

- NFS File Handle.
- RPC VFS Lookup.
- Close-to-Open Caching.
- TTL Attribute Validation.

**HDFS:**

- Chia dữ liệu thành hai chunks.
- Mô phỏng sao chép dữ liệu.
- Mô phỏng phục hồi Replica.

**Sản phẩm cần nộp:** mã nguồn Server và Client; nhật ký tương tác RPC; kết quả Console; báo cáo thiết kế.

**Rubric:**

- NFS File Handle & RPC VFS Lookup Implementation: 30%.
- Close-to-Open Caching & TTL Attribute Validation: 30%.
- HDFS Chunk Slicing & Replication Recovery: 25%.
- Code Quality, Documentation & Design Report: 15%.

## 7. Mục tiêu bài tập

- Dựng **1 tiến trình VFS/Metadata server** qua TCP socket (cổng 8032) và **3 client** (Alice, Bob, Carol) giao tiếp bằng RPC JSON theo dòng.
- NFS: cấp **File Handle** (`FH-xxxxxx`) qua `LOOKUP`/`CREATE`; client thao tác bằng handle (`READ`, `WRITE`, `GETATTR`, `CLOSE`).
- Close-to-open: cache phía client theo `path`, hết **TTL** thì `LOOKUP` lấy handle mới + `GETATTR` so `mtime`/`size`; khác `mtime` → tải lại; ghi xong tự xoá cache; `CLOSE` giải phóng handle (`EBADF` nếu dùng lại).
- HDFS: chia file thành chunk **128 byte**, nhân bản **2x** trên 3 DataNode giả lập (thư mục `datanode_1/2/3`), thread giám sát phát hiện chunk thiếu bản sao và tự tái nhân bản sang DataNode còn sống; metadata được lưu `storage/metadata.json` để sống sót qua restart server.

## 8. Công nghệ sử dụng

| Thành phần | Công nghệ |
|---|---|
| Ngôn ngữ | Python 3 (đã kiểm thử Python 3.11.16) |
| Thư viện | Chỉ thư viện chuẩn: `socket`, `threading`, `json`, `base64`, `uuid`, `subprocess`, `unittest` |
| Giao thức | TCP `127.0.0.1:8032`, JSON theo dòng (newline-delimited) |

**Kiến trúc tiến trình:**

```
        TCP socket (JSON theo dòng)
Client_A_Alice ─┐
Client_B_Bob   ─┼──────▶  VFS / Metadata Server (server.py, cổng 8032)
Client_C_Carol ─┘             │
                              ├── metadata: path -> {fh, size, mtime, chunks[]} (storage/metadata.json)
                              ├── bảng handle: fh -> path
                              ├── replica monitor thread (chu kỳ 0.4 s)
                              └── DataNode dirs: datanode_1/2/3 (*.chunk)
```

**RPC:**

| RPC | Tham số | Kết quả |
|---|---|---|
| `LOOKUP` | `path` | `fh`, `size`, `mtime`, danh sách chunk + replicas (hoặc `NOT_FOUND`) |
| `CREATE` | `path` | cấp `fh` mới `FH-xxxxxx` |
| `WRITE` | `fh`, `data_b64` | chia chunk 128B, ghi 2 bản sao, cập nhật `mtime` |
| `READ` | `fh` | ghép chunk từ replica còn sống, trả `data_b64` |
| `GETATTR` | `fh` | `size`, `mtime` hiện tại |
| `CLOSE` | `fh` | giải phóng handle (dùng lại sẽ `EBADF`) |
| `STAT` | — | trạng thái DataNode + bản đồ chunk/replica |
| `FAULT_DATANODE` | `node` | đánh dấu DataNode hỏng, xoá thư mục của nó |

## 9. Hướng dẫn cài đặt môi trường

1. Cài Python 3; kiểm tra `python --version`.
2. Không cần `pip install` gì.
3. Nếu dùng venv môn:

   ```powershell
   cd D:\HocPhan_2026-2027\CacHeThongPhanTan
   .\.venv\Scripts\Activate.ps1
   ```

4. Cổng 8032 (demo/server) và 8042 (test) phải đang trống.

## 10. Hướng dẫn thực thi chương trình

```powershell
cd D:\HocPhan_2026-2027\CacHeThongPhanTan\baiTap\lab12_dfs

# Cách 1 (khuyến nghị): 1 lệnh chạy đủ demo 5 pha (tự bật server + 3 client), ghi trace_output.log
python run_demo.py

# Chạy bộ kiểm thử tích hợp (6 test, server thật trên cổng 8042, dữ liệu tạm)
python test_lab12.py

# Cách 2: chạy server thủ công rồi client bằng script khác (cần tự viết client gọi RPC)
python server.py --port 8032 --data-dir storage
```

- Chạy nhanh: nhấp đúp `run_demo.bat` (chạy `run_demo.py` rồi `test_lab12.py`).
- **Thứ tự khởi chạy:** `run_demo.py` tự spawn `server.py` con, chờ cổng sẵn sàng, rồi mở 3 client socket (Alice, Bob, Carol); xong thì tắt server. Nếu chạy tay: bật `server.py` trước, chờ log `VFS/Metadata server listening on 127.0.0.1:8032`, rồi mới kết nối client.

**Kết quả mong đợi khi thành công:**

- `run_demo.py` chạy 5 pha:
  1. `PHASE 1: NFS FILE HANDLE & CLOSE-TO-OPEN CACHE (ALICE + BOB)` — Alice ghi `/shared/config.txt` = `version-1` (CREATE/LOOKUP/WRITE/CLOSE), đọc lần đầu CACHE MISS, lần sau CACHE HIT; Bob CACHE MISS rồi CACHE HIT.
  2. `PHASE 2: MTIME TTL CHECK AFTER ANOTHER CLIENT WRITES` — Alice ghi `version-2`; Bob trong TTL vẫn thấy `version-1` (CACHE HIT), sau TTL `CACHE STALE on reopen ... -> fetching latest chunks` → `version-2`.
  3. `PHASE 3: HDFS 2x CHUNK SLICING & REPLICATION (CAROL)` — 400 byte → 4 chunk × 2 replica, in STAT.
  4. `PHASE 4: DATANODE FAILURE & REPLICA RECOVERY` — `FAULT_DATANODE node=2` → log `[FAULT] DataNode 2 simulated FAILURE`; sau ~0.4–1.2 s monitor in `[REPLICA] [MONITOR] Under-replicated chunk blk_xxxx -> re-replicated ...`; Carol đọc lại: `INTEGRITY CHECK after DataNode failure: PASS`.
  5. `PHASE 5: SERVER VIEW OF FILES & REPLICAS` — client mới đọc `/shared/config.txt` = `version-2`; `STAT datanodes: {'DN1': 'UP', 'DN2': 'DOWN', 'DN3': 'UP'}`.
  Kết thúc `DEMO COMPLETE: NFS file handle, close-to-open cache TTL, 2x chunk replication, DataNode failure detection and re-replication verified.`
- `test_lab12.py`: `Ran 6 tests in ... OK` (lookup + file handle, chunk slicing + 2x replication, close-to-open + mtime TTL, DataNode failure + re-replication, close releases handle, metadata survives restart).

**Lỗi thường gặp:**

| Triệu chứng | Cách xử lý |
|---|---|
| `OSError: [WinError 10048] ... 8032` | Cổng bận — tắt python cũ hoặc chạy `python server.py --port 8033 --data-dir storage`, chạy lại test thì cổng 8042 cũng phải trống |
| Demo xoá mất `storage/` cũ | `run_demo.py` cố ý xoá `storage/` để chạy lại từ đầu — muốn giữ dữ liệu thì copy ra chỗ khác trước |
| `ModuleNotFoundError: client` | Chưa `cd` vào `lab12_dfs` |
| Lỗi tiếng Việt trên PowerShell | `chcp 65001` |
| Test 04 fail trên máy chậm | Monitor chạy chu kỳ 0.4 s, test chờ ~1.2 s — chạy lại |

## 11. Kết quả thực thi và ảnh chụp màn hình

Kết quả thật ngày 30/12/2026 (trích):

```text
[Client_C_Carol] INTEGRITY CHECK after DataNode failure: PASS | read 400 bytes from surviving replicas
[DEMO] Recovered content matches original: True
[VFS] RPC LOOKUP path=/shared/config.txt -> fh=FH-0175C6 size=9 mtime=...
[Client_D_Verify] READ path=/shared/config.txt -> 'version-2'
[DEMO] STAT datanodes: {'DN1': 'UP', 'DN2': 'DOWN', 'DN3': 'UP'}
```

```text
Ran 6 tests in 4.034s

OK
```

Ngoài ra đã kiểm chứng thêm: gọi `GETATTR` sau `CLOSE` → `ERROR` (EBADF, handle đã giải phóng); tắt/bật lại server rồi `LOOKUP /x.txt` → `OK` (metadata nạp từ `storage/metadata.json`).

### Ảnh chụp màn hình

> **Chưa có ảnh thực tế trong repo.** Cần tự chụp rồi lưu vào `screenshots/`; sau đó thay ghi chú bằng `![mô tả](screenshots/tên-ảnh.png)`.

| Tệp cần chụp | Nội dung bắt buộc phải thấy |
|---|---|
| `screenshots/distributed-file-system.png` | Terminal chạy `python run_demo.py`: thấy `PHASE 1`–`PHASE 5`, log `RPC LOOKUP/WRITE/READ/CLOSE`, `CACHE MISS/HIT`, `DEMO COMPLETE` |
| `screenshots/replica-recovery.png` | `PHASE 4`: `[FAULT] DataNode 2 simulated FAILURE`, dòng `[REPLICA] ... Under-replicated chunk ... re-replicated`, và `INTEGRITY CHECK ... PASS` |
| `screenshots/cache-ttl.png` | `PHASE 2`: Bob `CACHE HIT` trong TTL rồi `CACHE STALE on reopen ... -> CACHE REFRESHED ... 'version-2'` |
| `screenshots/unit-test.png` | Kết quả `python test_lab12.py` → `Ran 6 tests ... OK` |

## 12. Sản phẩm cần nộp

| Tệp | Vai trò |
|---|---|
| `server.py` | VFS/Metadata server đa luồng: TCP, `LOOKUP/CREATE/WRITE/READ/GETATTR/CLOSE/STAT/FAULT_DATANODE`, lưu `storage/metadata.json`, monitor tái nhân bản |
| `client.py` | `DFSClient`: cache close-to-open (TTL + `LOOKUP`/`GETATTR` so `mtime`), `read_text`, `write_text`, `write_bytes`, `rpc` |
| `run_demo.py` | Demo 5 pha: 3 client socket + DataNode failure/recovery, ghi `trace_output.log` |
| `test_lab12.py` | 6 integration tests (tự chạy server con, dữ liệu tạm) |
| `trace_output.log`, `test_output.log` | Nhật ký RPC + kết quả test lần chạy thật |
| `storage/` | Dữ liệu sinh ra khi chạy demo: `datanode_1..3/*.chunk`, `metadata.json` |
| `DESIGN_REPORT.md` | Báo cáo thiết kế |
| `run_demo.bat` | Chạy nhanh trên Windows |
| `screenshots/` | Ảnh minh chứng (cần bổ sung) |

## 13. Tiêu chí đánh giá

| Tiêu chí | Trọng số | Bằng chứng |
|---|---:|---|
| NFS File Handle & RPC VFS Lookup Implementation | 30% | `server.py` (CREATE/LOOKUP/GETATTR/CLOSE, bảng handle, `EBADF` sau CLOSE), `client.py`, test 01/05 |
| Close-to-Open Caching & TTL Attribute Validation | 30% | `client.py` (`open_file`: TTL, `LOOKUP` + `GETATTR` so `mtime`), `PHASE 1–2`, test 03 |
| HDFS Chunk Slicing & Replication Recovery | 25% | `CHUNK_SIZE=128`, `REPLICATION_FACTOR=2`, `_monitor_loop` + `check_and_repair`, `PHASE 3–4`, test 02/04 |
| Code Quality, Documentation & Design Report | 15% | `DESIGN_REPORT.md`, README, docstring, `run_demo.py`, `test_lab12.py` |

## 14. Ghi chú về tính khớp giữa đề và bài làm

- Đề ghi "HDFS chia dữ liệu thành hai chunks" — bài làm chia **theo kích thước cố định `CHUNK_SIZE = 128` byte** (file demo 400 byte → 4 chunk; file ngắn ≤ 128 byte chỉ 1 chunk) và **nhân bản 2 bản (2x replication)** trên 3 DataNode. Điểm "2" của đề được thể hiện ở **2 bản sao/chunk**; nếu giảng viên hiểu "đúng 2 chunk cho mọi file" thì cần hỏi lại — bài làm không cắt cứng 2 chunk.
- Đề gợi ý Python, Java hoặc Go — bài làm **Python 3** thuần, socket thật.
- Đã kiểm thử: `python run_demo.py` exit 0, `python test_lab12.py` 6/6 OK ngày 30/12/2026.
