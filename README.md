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

| Thành phần | Công nghệ                                                                                     |
| ---------- | --------------------------------------------------------------------------------------------- |
| Ngôn ngữ   | Python 3 (đã kiểm thử Python 3.11.16)                                                         |
| Thư viện   | Chỉ thư viện chuẩn: `socket`, `threading`, `json`, `base64`, `uuid`, `subprocess`, `unittest` |
| Giao thức  | TCP `127.0.0.1:8032`, JSON theo dòng (newline-delimited)                                      |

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

| RPC              | Tham số          | Kết quả                                                              |
| ---------------- | ---------------- | -------------------------------------------------------------------- |
| `LOOKUP`         | `path`           | `fh`, `size`, `mtime`, danh sách chunk + replicas (hoặc `NOT_FOUND`) |
| `CREATE`         | `path`           | cấp `fh` mới `FH-xxxxxx`                                             |
| `WRITE`          | `fh`, `data_b64` | chia chunk 128B, ghi 2 bản sao, cập nhật `mtime`                     |
| `READ`           | `fh`             | ghép chunk từ replica còn sống, trả `data_b64`                       |
| `GETATTR`        | `fh`             | `size`, `mtime` hiện tại                                             |
| `CLOSE`          | `fh`             | giải phóng handle (dùng lại sẽ `EBADF`)                              |
| `STAT`           | —                | trạng thái DataNode + bản đồ chunk/replica                           |
| `FAULT_DATANODE` | `node`           | đánh dấu DataNode hỏng, xoá thư mục của nó                           |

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

| Triệu chứng                          | Cách xử lý                                                                                                                        |
| ------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------- |
| `OSError: [WinError 10048] ... 8032` | Cổng bận — tắt python cũ hoặc chạy `python server.py --port 8033 --data-dir storage`, chạy lại test thì cổng 8042 cũng phải trống |
| Demo xoá mất `storage/` cũ           | `run_demo.py` cố ý xoá `storage/` để chạy lại từ đầu — muốn giữ dữ liệu thì copy ra chỗ khác trước                                |
| `ModuleNotFoundError: client`        | Chưa `cd` vào `lab12_dfs`                                                                                                         |
| Lỗi tiếng Việt trên PowerShell       | `chcp 65001`                                                                                                                      |
| Test 04 fail trên máy chậm           | Monitor chạy chu kỳ 0.4 s, test chờ ~1.2 s — chạy lại                                                                             |

## 11. Kết quả thực thi và ảnh chụp màn hình

Chương trình đã chạy thật trên máy (Python 3.11, Windows 11), ảnh chụp nằm trong `screenshots/`:

| Ảnh | Chạy lệnh gì | Kết quả thấy trong ảnh | File sinh ra |
| --- | --- | --- | --- |
| `screenshots/runDemo.png` | `python run_demo.py \| Tee-Object demo_out.txt` | **PHASE 4: DATANODE FAILURE & REPLICA RECOVERY (MONITOR RE-REPLICATES)** — `[DATA1] DataNode 2 simulated failure`, các dòng `[REPLICA] [MONITOR] Under-replicated chunk ... -> re-replicated to spare DN3` và `Now replicas: ['DN1','DN3']`, `INTEGRITY CHECK after DataNode failure: PASS`; **PHASE 5: SERVER VIEW OF FILES & REPLICAS** — LOOKUP/GETATTR/READ qua `fh-FH-7AA7F1`, `cache MISS`, `cache HIT`, `CLOSE ... handle released`; cuối cùng **`DEMO COMPLETE: NFS file handle, close-to-open cache TTL, 2x chunk replication, datanode failure detection and re-replication verified.`** | `demo_out.txt`, `storage/` (chunk dữ liệu mô phỏng), `trace_output.log` |
| `screenshots/runTestLab12.png` | `python test_lab12.py` | Các ca kiểm thử chạy thật qua socket: WRITE/WRITE-read/READ/WRITE? `CACHE MISS`/`CACHE HIT (TTL valid)`/`CACHE STALE on reopen path-cache`/server restart metadata, cuối cùng **`Ran 6 tests in 3.939s` — `OK`** | `test_output.log` |

- `demo_out.txt`: toàn bộ log demo (do `Tee-Object` vừa in ra console vừa ghi file).
- `storage/`: thư mục dữ liệu mô phỏng của DataNode (bị `run_demo.py` xoá và tạo lại mỗi lần chạy).

## 12. Dữ liệu mẫu, file sinh ra và kết quả kiểm tra

Đã chạy lại khi hoàn thiện: `python test_lab12.py` → **Ran 6 tests — OK** (4.184s). `python run_demo.py` đã chạy trước đó → **DEMO COMPLETE** (log `demo_out.txt`, ảnh `screenshots/runDemo.png`).

| File / thư mục | Dữ liệu mẫu | Sinh ra khi chạy | Có trên GitHub |
| --- | --- | --- | --- |
| `run_demo.py` | Tạo 2 file mẫu trên hệ thống file phân tán: `/shared/config.txt` (9 byte) và `/data/report.bin` (400 byte = 4 chunk × 100 byte, chunk tối đa 128 byte) | Ghi `storage/metadata.json` + các chunk `storage/datanode_1/`, `storage/datanode_3/`; in console (`Tee-Object` ghi `demo_out.txt`) | `storage/` và `demo_out.txt` **bị `.gitignore` nên không đẩy lên GitHub** (chỉ có trên máy sau khi chạy) |
| `test_lab12.py` | Tự tạo file tạm riêng cho từng ca (WRITE/READ/WRITE-X/WRITE/NOT FOUND/GETATTR sau CLOSE/lookup sau restart), không dùng chung dữ liệu của demo | Ghi `test_output.log` | Có |
| `server.py`, `client.py` | — | Chạy qua TCP socket, lưu metadata vào `storage/metadata.json` | Có |
| `trace_output.log`, `test_output.log` | — | Log lần chạy demo & test thật | Có |

Muốn xem dữ liệu mẫu sinh ra: chạy `python run_demo.py` trong thư mục lab, sau đó mở `storage/metadata.json` và `storage/datanode_1/`, `storage/datanode_3/`.
