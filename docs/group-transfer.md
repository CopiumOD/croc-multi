# Gửi một-nhiều với `croc group` (MRTM, mô hình Star)

Tài liệu này mô tả phần mở rộng **Multi-Receiver Transfer Manager (MRTM)**:
một máy gửi phân phối cùng một tập file cho nhiều máy nhận cùng lúc.

## 1. Cách dùng nhanh

Máy gửi:

```bash
croc group --receivers 5 --limit 10M --scheduler drr lecture.zip
# hoặc đặt tên và trọng số cho từng người nhận
croc group --names An,Binh,Chi --weights 2,1,1 --limit 10M lecture.zip
```

Lệnh in ra **một mã riêng cho từng người nhận**. Mỗi người nhận chạy croc bình
thường, không cần bản sửa đổi:

```bash
CROC_SECRET=<mã-của-mình> croc      # Linux/macOS
croc <mã-của-mình>                  # Windows
```

Các tuỳ chọn chính:

| Tuỳ chọn | Ý nghĩa |
| --- | --- |
| `--receivers N` / `--names a,b,c` | Số người nhận hoặc danh sách tên |
| `--weights 2,1,1` | Trọng số DRR theo thứ tự người nhận |
| `--limit 10M` | Giới hạn upload **chung cho cả nhóm** (byte/giây) |
| `--scheduler drr\|rr\|equal\|none` | Thuật toán chia băng thông |
| `--cache 64M` | Bộ đệm chunk dùng chung (0 = tắt) |
| `--no-shared-source`, `--no-shared-hash` | Tắt tối ưu để làm baseline thực nghiệm |
| `--retries 3` | Số phiên mới cho một người nhận bị rớt (họ chạy lại đúng mã cũ, croc tự resume) |
| `--join-timeout 5m` | Đánh dấu FAILED người nhận không vào sau thời gian này |
| `--report run.json` | Ghi báo cáo JSON (thông lượng, fairness, số lần băm, số lần đọc đĩa...) |
| `--allow-local` | Bật tìm máy trong LAN của croc (mặc định tắt, xem mục 6) |

Trong LAN, nên tự chạy relay trên máy gửi (`croc relay`) rồi dùng
`--relay <ip-máy-gửi>:9009` cho cả hai phía.

## 2. Kiến trúc

```
                    ┌──────────── Manager (manager.go) ────────────┐
                    │ Session Manager   Bandwidth Scheduler        │
                    │ PrepareCache      SharedSource   Progress    │
                    └──────┬──────────────┬──────────────┬─────────┘
                           │ GroupHooks   │              │
                     croc.Client A   croc.Client B   croc.Client C
                     PAKE/khoá A     PAKE/khoá B     PAKE/khoá C
                     relay/P2P A     relay/P2P B     relay/P2P C
```

* Mỗi người nhận là **một `croc.Client` độc lập**: mã riêng, PAKE riêng, khoá
  phiên riêng, AEAD riêng, kết nối và cơ chế reconnect riêng. Không có khoá
  nhóm; dữ liệu dùng chung chỉ là plaintext ở máy gửi.
* `croc.go` chỉ thêm một trường `Options.Group *GroupHooks`. Các hook nằm trong
  `src/croc/group_hooks.go`; không đặt hook thì croc chạy y như bản gốc.

| File | Thành phần |
| --- | --- |
| `src/croc/group_hooks.go` | Hook: `AcquireSend`, `OnChunkSent`, `OnStage`, `ReadAt`, `PrepareFile` |
| `src/grouptransfer/manager.go` | Tạo nhóm, sinh mã (tránh trùng room relay), thêm/xoá người nhận, Start/Wait/Stop |
| `src/grouptransfer/session.go` | Vòng đời phiên từng người nhận, thử lại, join timeout, bắt panic |
| `src/grouptransfer/peer.go` | Máy trạng thái WAITING → AUTHENTICATED → READY → TRANSFERRING → COMPLETED / DISCONNECTED / FAILED |
| `src/grouptransfer/scheduler.go`, `bandwidth.go` | Bộ điều phối: none, equal, rr, drr |
| `src/grouptransfer/manifest.go` | Băm file một lần cho cả nhóm |
| `src/grouptransfer/source.go` | Nguồn đọc dùng chung có đếm tham chiếu, cache LRU, gộp lượt đọc trùng |
| `src/grouptransfer/progress.go` | Tiến độ, thông lượng, chỉ số Jain |
| `src/cli/group.go` | Lệnh `croc group` |

## 3. Bộ điều phối băng thông

Mỗi worker gửi dữ liệu của mỗi phiên phải xin phép `Scheduler.Acquire(peer, n)`
trước khi gửi một chunk (32 KiB). Giới hạn `--limit` là của **cả nhóm**, nên N
phiên không thể cộng lại vượt quá nó (khác với `--throttleUpload` vốn áp cho
từng phiên).

| Chính sách | Cách chia | Work-conserving? |
| --- | --- | --- |
| `none` | Ai xin trước được trước (baseline "N phiên croc độc lập") | Có, nhưng không công bằng: phiên nhiều worker chiếm nhiều hơn |
| `equal` | Mỗi người nhận cố định `limit/N` | **Không**: phần của người mạng yếu bị bỏ phí |
| `rr` | Lần lượt mỗi người một chunk | Có |
| `drr` | Deficit Round Robin theo byte, có trọng số | Có |

"Work-conserving" nghĩa là băng thông người này không dùng được thì chuyển cho
người khác. Với RR/DRR, người nhận có đường truyền chậm đang bị chặn ở lệnh ghi
socket nên không xếp hàng xin quyền, lượt của họ tự chuyển sang người khác. Test
`TestWorkConservingVersusEqualShare` minh hoạ: với một người nhận chậm, người
nhanh dưới DRR nhận nhiều hơn rõ rệt so với Equal Share.

Lưu ý khi phân tích: mỗi phiên có tối đa `--transfers` worker, nên mỗi hàng đợi
chỉ có vài yêu cầu cùng lúc. Trọng số DRR chỉ có tác dụng khi người nhận có đủ
yêu cầu đang chờ (đủ worker).

## 4. Hai cải tiến so với bản tư vấn ban đầu

1. **Băm một lần (`PrepareCache`).** Croc gốc băm toàn bộ file trong *mỗi* phiên
   trước khi gửi. Với N người nhận là N lần đọc file. Cache theo khoá
   (đường dẫn, thuật toán, kích thước, mode, thời gian sửa) nên file bị sửa sẽ
   được băm lại. Báo cáo ghi `hash_computed` và `hash_reused`.
2. **Điều phối work-conserving (RR/DRR)** thay vì chỉ chia đều tĩnh.

`SharedSource` vẫn được làm theo thiết kế (một file handle dùng chung có đếm
tham chiếu, cache LRU và gộp lượt đọc trùng) và có số liệu `disk_reads`,
`cache_hits` để trả lời RQ3. Khi đánh giá cần nhớ rằng hệ điều hành đã có page
cache, nên lợi ích về thời gian đọc đĩa có thể nhỏ; số lần đọc giảm là đo được.

## 5. Cô lập lỗi và phục hồi

* Lỗi, panic hay huỷ của một phiên chỉ kết thúc phiên đó (`session.go`).
* Rớt mạng ngắn: croc tự reconnect bên trong phiên.
* Người nhận tắt hẳn: phiên chuyển DISCONNECTED; người nhận chạy lại **đúng
  mã cũ**, phiên mới mở và croc chỉ gửi phần còn thiếu (resume). Đã thử thật:
  giết tiến trình nhận ở 78%, chạy lại, file khớp md5 và chỉ phần còn lại được
  gửi.
* `RemovePeer` huỷ riêng một người nhận.

## 6. Giới hạn đã biết

* Mô hình Star: máy gửi vẫn upload N bản. Muốn giảm tải upload phải sang
  relay fan-out hoặc mô hình 2 (peer-assisted).
* Croc gửi file tuần tự, mỗi phiên tự quyết định chunk nào cần gửi, nên các
  phiên lệch nhau xa thì cache ít trúng.
* Mặc định tắt tìm máy trong LAN (`--allow-local` để bật) vì nhiều phiên gửi
  trên cùng một máy cùng phát quảng bá, người nhận có thể bắt nhầm.
* Thông lượng trung bình tính từ byte đầu đến byte cuối, nên người nhận từng
  rớt mạng sẽ có thông lượng thấp hơn (gồm cả thời gian chờ). Chỉ số Jain nên
  tính trong khoảng mọi người nhận cùng hoạt động.

## 7. Điểm mở rộng cho mô hình 2

* `Scheduler` có thể đăng ký thêm các máy nhận đóng vai trò chuyển tiếp.
* `Source` là interface: có thể cài đặt nguồn lấy chunk từ máy nhận khác.
* `croc.GroupHooks.ReadAt` cho phép thay nguồn dữ liệu mà không sửa croc.
* Hướng đề xuất: người gửi làm tracker, cấp mã room relay cho từng cặp máy nhận
  (khỏi cần NAT traversal), chuyển tiếp theo chuỗi/cây pipeline, kiểm tra từng
  chunk bằng Merkle tree gửi qua kênh PAKE.

## 8. Test

```bash
go test ./src/grouptransfer/ ./src/cli/ -run 'Group|Sched|DRR|Source|Prepare|Jain|Peer' -v
go test -race ./src/grouptransfer/
```

Gồm: gửi thật qua relay cục bộ cho 3 người nhận, cô lập lỗi (một người không
vào, một người bị xoá), độ công bằng của các bộ điều phối, trọng số DRR,
work-conserving so với Equal Share, đếm tham chiếu và cache của SharedSource,
băm một lần.
