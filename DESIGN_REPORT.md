# Báo cáo thiết kế — Lab 12: Distributed File System (NFS / HDFS Protocol Simulator)

## 1. Mục tiêu
Mô phỏng hệ thống tệp phân tán kết hợp hai mô hình kinh điển:
- **NFS**: VFS/Metadata Manager cấp **File Handle** qua RPC `LOOKUP`, client thao tác
  file qua handle (`READ`, `WRITE`, `GETATTR`, `CLOSE`), cache phía client theo
  cơ chế **close-to-open** kèm kiểm tra `mtime` và TTL.
- **HDFS**: tệp được chia thành các **chunk 128 byte**, mỗi chunk **nhân bản 2x**
  trên các DataNode giả lập (`datanode_1/`, `datanode_2/`, `datanode_3/`).
  Khi một DataNode hỏng, bộ giám sát phát hiện chunk thiếu bản sao và tự động
  **re-replicate** sang DataNode còn sống.

## 2. Kiến trúc tiến trình
```
        TCP socket (JSON theo dòng)
Client_A_Alice ─┐
Client_B_Bob   ─┼──────▶  VFS / Metadata Server (server.py, cổng 8032)
Client_C_Carol ─┘             │
                              ├── metadata: path -> {size, mtime, chunks[]} (lưu metadata.json)
                              ├── bảng handle: fh -> path (chỉ mở trong phiên, CLOSE thì xóa)
                              ├── replica monitor thread (chu kỳ 0.4s)
                              └── DataNode dirs: datanode_1/2/3 (file chunk .chunk)
```
- `server.py`: tiến trình server đa luồng, mỗi kết nối client được phục vụ bởi một
  thread riêng; một thread nền `_monitor_loop` chạy kiểm tra bản sao định kỳ.
- `client.py`: `DFSClient` mở kết nối TCP riêng, cài cache close-to-open theo từng
  client và từng đường dẫn.
- `run_demo.py`: khởi chạy server dạng tiến trình con, mở 3 client socket thật
  (Alice, Bob, Carol) và chạy 5 pha kịch bản.
- `test_lab12.py`: 4 nhóm kiểm thử tích hợp với server thật.

## 3. Giao thức RPC (JSON theo dòng)
| RPC | Tham số | Kết quả |
|---|---|---|
| `LOOKUP` | `path` | cấp `fh` mới (`FH-xxxxxx`), `size`, `mtime`, danh sách chunk + replicas |
| `CREATE` | `path` | tạo file và cấp `fh` mới (`FH-xxxxxx`) |
| `WRITE` | `fh`, `data_b64` | chia chunk, ghi 2 bản sao, cập nhật `mtime` |
| `READ` | `fh` | ghép chunk từ replica còn sống, trả dữ liệu base64 |
| `GETATTR` | `fh` | `size`, `mtime` hiện tại |
| `CLOSE` | `fh` | xóa handle khỏi bảng (handle đã đóng bị từ chối `EBADF`), mốc close-to-open |
| `STAT` | — | trạng thái DataNode + bản đồ chunk/replica |
| `FAULT_DATANODE` | `node` | đánh dấu DataNode hỏng, xóa thư mục của nó |

## 4. NFS File Handle & VFS Lookup
`LOOKUP` tra bảng `files[path]`; nếu tồn tại thì cấp handle mới (`FH-<6 hex>`) cho lần
mở đó; nếu chưa có trả `NOT_FOUND`, client gọi `CREATE` để tạo file và nhận handle.
Mọi thao tác đọc/ghi sau đó chỉ dùng `fh`, tách biệt tên đường dẫn khỏi định danh
đối tượng — đúng tinh thần NFS file handle.

`CLOSE` **thực sự** `pop` handle khỏi `self.handles` (log "handle released" ứng với
việc bảng handle ngắn đi); gọi lại `READ`/`GETATTR`/`CLOSE` trên handle đã đóng trả
`ERROR: EBADF unknown file handle` (test `test_05`).

Metadata `path -> {size, mtime, chunks[]}` được ghi xuống `storage/metadata.json`
(ghi atomic qua file tạm rồi `os.replace`) mỗi khi `CREATE`, `WRITE` hoặc sau khi
tái nhân bản chunk. Khi server khởi động lại, `VFS.__init__` nạp lại file này nên
`LOOKUP` và `READ` vẫn đọc được dữ liệu cũ còn trên đĩa (test `test_06`).

## 5. Close-to-Open Caching & `mtime` TTL
Mỗi client lưu `cache[path] = {fh, data, mtime, expires_at}`.
1. Mở file khi `now < expires_at` → **CACHE HIT**, không gửi RPC đọc.
2. Hết TTL → gọi `LOOKUP` để lấy handle, rồi gọi `GETATTR` trên handle đó để đọc
   `size`/`mtime` server và so với `mtime` trong cache:
   - trùng nhau → `CLOSE` handle, **CACHE HIT** (gia hạn TTL), không tải lại dữ liệu.
   - khác nhau → **CACHE STALE**, gọi `READ` lấy bản mới (client khác đã `WRITE`+`CLOSE`).
3. Sau khi chính client ghi (`WRITE` + `CLOSE`), cache cục bộ bị xóa để lần mở sau
   luôn thấy dữ liệu mình vừa ghi (close-to-open consistency).

Demo Pha 2 cho thấy Bob đọc bản cũ `version-1` khi cache còn hạn, rồi sau TTL nhận
`version-2` nhờ phát hiện `mtime` thay đổi.

## 6. HDFS 2x Chunk Slicing & Replication Recovery
- `WRITE` cắt dữ liệu thành từng đoạn `CHUNK_SIZE = 128` byte, mỗi đoạn nhận ID
  `blk_<8 hex>` và được ghi ra 2 DataNode sống (luân phiên theo chỉ số chunk).
- **Phát hiện lỗi**: khi `FAULT_DATANODE` được gọi (hoặc thư mục DataNode bị xóa),
  `alive[dn] = False`. Thread `_monitor_loop` quét mọi chunk; nếu số replica sống
  `< 2`, nó đọc chunk từ replica còn sống và chép sang DataNode sống khác, cập nhật
  metadata, ghi log `[REPLICA] Under-replicated chunk ... -> re-replicated`.
- Demo Pha 4 hỏng DataNode 2: cả 4 chunk của `/data/report.bin` được tái nhân bản
  sang DN1/DN3; Carol đọc lại toàn bộ tệp và kiểm tra nội dung khớp bản gốc.

## 7. Kiểm thử & log
- `run_demo.py` sinh `trace_output.log` với đầy đủ RPC `LOOKUP/CREATE/WRITE/READ/CLOSE`,
  cache hit/miss/stale, trạng thái DataNode và log tái nhân bản.
- `test_lab12.py` có 6 test: cấp file handle + GETATTR, chia chunk + replication 2x,
  cache TTL + mtime, phục hồi sau khi một DataNode hỏng, CLOSE giải phóng handle
  (EBADF khi dùng lại), và metadata sống sót qua restart server.
