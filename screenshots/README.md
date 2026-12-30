# Ảnh minh chứng — LAB 12

Thư mục này đang **trống** (chưa có ảnh thực tế). Chụp trên máy của bạn rồi lưu đúng tên dưới đây.

| Tệp | Cách chụp | Phải thấy gì |
|---|---|---|
| `distributed-file-system.png` | Chạy `python run_demo.py`; chụp banner `PHASE 1`–`PHASE 5` và dòng cuối | Log `[VFS] RPC LOOKUP/CREATE/WRITE/READ/CLOSE`, `[Client_A_Alice] CACHE MISS/HIT`, `[DEMO] ... DEMO COMPLETE: NFS file handle...` |
| `replica-recovery.png` | Cùng lần chạy, chụp `PHASE 4` | `[FAULT] DataNode 2 simulated FAILURE`, `[REPLICA] [MONITOR] Under-replicated chunk blk_... -> re-replicated ...`, `INTEGRITY CHECK after DataNode failure: PASS` |
| `cache-ttl.png` | Chụp `PHASE 2` | `[Client_B_Bob] CACHE STALE on reopen path=/shared/config.txt ...` và `CACHE REFRESHED ... content='version-2'` |
| `unit-test.png` | Chạy `python test_lab12.py`; chụp cuối output | `Ran 6 tests in ...` và `OK` |

## Cách chụp nhanh trên Windows

1. `Win + Shift + S` → chọn vùng → lưu vào thư mục này với tên đúng bảng trên.
2. Output demo dài → chụp nhiều ảnh ở các đoạn khác nhau của cùng một lần chạy (có thể chạy `python run_demo.py | Tee-Object demo_out.txt` rồi mở `demo_out.txt` để chụp dễ hơn).
3. Sau khi có ảnh: mở `../README.md`, mục 11, thay ghi chú bằng `![mô tả](screenshots/distributed-file-system.png)` v.v.

Không dùng ảnh từ Internet hoặc ảnh dựng lại từ kết quả không chạy.
