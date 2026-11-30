# Mô hình 2: gửi một-nhiều có máy nhận chuyển tiếp (`croc group --peer-assist`)

Ở mô hình 1 (Star), máy gửi phải upload **N bản** cho N người nhận, nên
đường upload của máy gửi là nút thắt. Ở mô hình 2, mỗi máy nhận vừa tải
vừa **chuyển tiếp** các chunk đã kiểm tra cho máy nhận khác, nên máy gửi chỉ
upload khoảng 1 đến 3 bản dù có bao nhiêu người nhận.

## 1. Cách dùng

Máy gửi (thêm `--peer-assist`, các cờ khác giống mô hình 1):

```bash
croc --relay <relay>:9009 group --peer-assist -n 5 --wait-all --limit 20M --topology hybrid video.mp4
```

Lệnh in ra một lệnh riêng cho từng người nhận, dạng:

```bash
croc --relay <relay>:9009 join <mã-của-mình>
```

Người nhận dùng lệnh mới `croc join` (cả Windows lẫn Linux đều nhận mã ở
tham số; cũng có thể đặt `CROC_SECRET=<mã>` hoặc gõ mã khi được hỏi).
**Người nhận phải để chương trình chạy đến khi thấy "The whole group has
finished"**, vì sau khi tải xong máy đó vẫn đang chuyển tiếp cho người khác.

| Cờ (máy gửi) | Ý nghĩa |
| --- | --- |
| `--peer-assist` | Bật mô hình 2 |
| `--topology tree\|chain\|star\|hybrid` | Hình dạng cây phân phối (mục 3) |
| `--fanout 2` | Số con của mỗi máy nhận (tree, hybrid) |
| `--seed-fanout N` | Số máy nhận lấy trực tiếp từ máy gửi (mặc định = fanout) |
| `--chunk-size 256K` | Kích thước chunk; mỗi chunk có SHA-256 riêng |
| `--limit`, `--scheduler` | Giới hạn upload của máy gửi, chia bằng DRR như mô hình 1 |
| `--wait-for`, `--wait-all`, `--start-after`, `--start-at` | Hẹn giờ bắt đầu, như mô hình 1 |
| `--retries`, `--join-timeout`, `--report` | Như mô hình 1; báo cáo JSON có thêm số bản máy gửi đã upload, độ sâu cây, số lần đổi cha |

| Cờ (`croc join`) | Ý nghĩa |
| --- | --- |
| `--out thư-mục` | Nơi lưu file (mặc định thư mục hiện tại) |
| `--upload-limit 5M` | Giới hạn băng thông máy này dùng để chuyển tiếp |
| `--overwrite` | Ghi đè file trùng tên khác kích thước |

Các cờ chung `--relay`, `--pass`, `--curve` đặt **trước** `group`/`join`.

## 2. Kiến trúc

```
                 ┌──────── Tracker (máy gửi) ────────┐
                 │ manifest: danh sách file +        │
                 │ SHA-256 của từng chunk            │
                 │ cây phân phối, cấp phát link      │
                 └──┬──────────┬──────────┬──────────┘
    kênh điều khiển │ PAKE A   │ PAKE B   │ PAKE C ...   (mỗi người một mã)
                    ▼          ▼          ▼
   dữ liệu:   gửi ──► A ──► C
                 └──► B ──► D, E
```

* **Kênh điều khiển**: mỗi người nhận có mã riêng và PAKE riêng với máy gửi
  (mục đích khoá `peer-assist`, tách biệt với croc thường). Qua kênh này máy
  gửi gửi manifest và các lệnh nối/ngắt link.
* **Link dữ liệu**: với mỗi cạnh của cây, máy gửi tạo một phòng relay ngẫu
  nhiên và một khoá 32 byte ngẫu nhiên, rồi gửi cho **đúng hai đầu** của cạnh
  qua kênh PAKE riêng của từng bên. Không có khoá chung cho cả nhóm; hai máy
  nhận không cần thấy nhau trực tiếp (không cần NAT traversal), mọi link đi
  qua relay của croc. Mỗi gói được mã hoá AES-GCM với nonce = hướng + bộ đếm,
  nên gói bị phát lại, đổi thứ tự hay phản chiếu đều bị từ chối.
* **Giao thức trên link** (giống BitTorrent rút gọn): `HELLO`, `BITFIELD`,
  `HAVE`, `REQUEST`, `PIECE`, `REJECT`. Máy nhận chọn chunk hiếm nhất trong
  các hàng xóm, hoà thì lấy chỉ số nhỏ nhất, nên cây chạy như một đường ống:
  chunk vừa kiểm tra xong đã được chuyển xuống tầng dưới.
* **Kiểm tra từng chunk**: chunk nhận được phải khớp SHA-256 trong manifest
  thì mới được ghi và chuyển tiếp. Một máy chuyển tiếp hỏng hay cố ý sửa dữ
  liệu không thể làm hỏng file của ai: sau 3 chunk sai, link bị cắt, máy đó bị
  đánh dấu không tin cậy (không được làm cha nữa) và các con của nó được
  chuyển sang cha khác.
* **Lỗi giữa chừng**: một máy nhận rớt mạng thì các con của nó được gắn sang
  nút khác ngoài cây con của chính chúng (không tạo vòng), hoặc về máy gửi.
  Máy nhận chạy lại đúng lệnh cũ thì tiếp tục từ chỗ đã có: khi mở thư mục
  đích, nó băm lại các chunk sẵn có và chỉ tải phần còn thiếu.
* **Ghi file an toàn**: mọi đường dẫn trong manifest được kiểm tra
  (`filepath.IsLocal`) và mở qua `os.Root`, nên manifest hay symlink lạ không
  thể ghi ra ngoài thư mục `--out`.

Mã nguồn: `src/peerassist/` (tracker.go, node.go, join.go, topology.go,
manifest.go, store.go, secure.go, relay.go), lệnh CLI ở `src/cli/peerassist.go`.

## 3. Chọn topology

| Topology | Máy gửi upload | Ưu | Nhược |
| --- | --- | --- | --- |
| `star` | N bản | Giống mô hình 1, không phụ thuộc máy nhận | Chậm khi N lớn |
| `chain` | 1 bản | Nhanh nhất khi máy nhận có upload tốt | Một máy chậm làm chậm cả chuỗi; độ sâu N |
| `tree` (fanout k) | k bản | Độ sâu chỉ log_k(N) | Máy nhận phải có upload ≥ k × tốc độ luồng |
| `hybrid` | khoảng 2 đến 3 bản | Cây + mỗi máy có thêm link dự phòng tới máy gửi; ổn định nhất | Máy gửi upload nhiều hơn tree một chút |

Ở `hybrid`, link cây xin chunk từ đầu file, link dự phòng tới máy gửi xin chunk
từ cuối file, và máy gửi phục vụ link dự phòng với trọng số DRR thấp (1 so
với 8). Khi máy nhận upload yếu, phần băng thông máy gửi còn thừa sẽ lấp vào.

## 4. Kết quả đo

Điều kiện: 1 máy, relay cục bộ, file ngẫu nhiên 57,2 MiB, 5 người nhận, máy
gửi giới hạn 20 MiB/s (`--limit 20M`, giả lập đường upload của máy gửi). Upload
của máy nhận giả lập bằng `croc join --upload-limit`. Thời gian là lúc người
nhận cuối cùng xong, tính từ lúc bắt đầu gửi. Cả 5 bản đều khớp md5 trong mọi lần chạy.

| Cách gửi | Máy nhận upload không giới hạn | Máy nhận upload 10 MiB/s | Máy nhận upload 5 MiB/s | Máy gửi upload |
| --- | --- | --- | --- | --- |
| Mô hình 1 (`croc group`) | 14,3 s | 14,3 s | 14,3 s | 5 bản |
| Mô hình 2, star | 14,4 s | 14,4 s | 14,4 s | 5 bản |
| Mô hình 2, tree k=2 | 5,9 s | 11,6 s | 23,1 s | 2 bản |
| Mô hình 2, chain | 3,0 s | 5,9 s | 11,6 s | 1 bản |
| Mô hình 2, hybrid k=2 | 6,3 s | 7,8 s | 10,0 s | 2,2 / 2,6 / 3,2 bản |

Nhận xét:

* Khi upload máy gửi là nút thắt, chuỗi và hybrid luôn nhanh hơn mô hình 1: từ 1,2 lần
  (chuỗi, máy nhận 5 MiB/s) đến 4,7 lần (chuỗi, máy nhận không giới hạn). Máy gửi
  upload ít hơn 1,6 đến 5 lần.
* `tree` thường có thể **chậm hơn** mô hình 1 nếu máy nhận upload yếu (23,1 s so với
  14,3 s), vì mỗi nút phải nuôi k con. `hybrid` khắc phục điều này và luôn
  tốt hơn mô hình 1 trong các lần đo.
* Thử ngắt một nút giữa (R1, đang nuôi R3) khi đang gửi rồi chạy lại: R3 được
  chuyển về máy gửi, R1 vào lại, dùng lại 162/229 chunk có sẵn trên đĩa, cả 5 bản khớp md5.

Kịch bản test chạy bằng lệnh croc (không cần Go) nằm ở [kich-ban-test.md](kich-ban-test.md).

Kiểm thử tự động (`go test ./src/peerassist/`): cây 6 người nhận, thư mục có
chunk vắt qua nhiều file và file rỗng, nút giữa bị ngắt, máy chuyển tiếp sửa dữ
liệu, nối tiếp trên đĩa, cây không tạo vòng khi gắn lại, hybrid. Tất cả qua với `-race`.

## 5. Giới hạn cần biết

* **Mọi link đều đi qua relay.** Mô hình 2 giảm tải cho *máy gửi*, không giảm
  tải cho *relay*: relay vẫn chuyển N bản vào và N bản ra. Nếu relay là nút
  thắt (relay công cộng, hay một máy relay yếu) thì lợi ích giảm. Nên dùng khi
  máy gửi có upload yếu (mạng nhà, 4G) còn relay đặt trên máy chủ hoặc VPS có
  băng thông tốt.
* **Relay giới hạn 30 lần vào phòng mỗi phút cho mỗi IP.** Một lớp học sau
  cùng một NAT dùng chung một IP. Mỗi người nhận cần 1 phòng điều khiển và
  khoảng 1 đến 2 phòng link. Chương trình sẽ tự chờ và thử lại thay vì báo lỗi, nhưng
  với nhóm lớn nên tự chạy relay:
  `croc relay --source-join-limit 500 --room-join-limit 500`.
* Người nhận phải ở lại đến khi cả nhóm xong; ai thoát sớm thì các con của
  họ được chuyển cho nút khác (chậm hơn nhưng vẫn đúng).
* Chưa gửi thư mục rỗng; người nhận phải dùng bản croc có lệnh `join`.

## 6. Hướng tiếp theo

1. **Link trực tiếp trong LAN**: hai máy nhận cùng mạng nối TCP thẳng (dùng cơ
   chế tìm máy trong LAN của croc), chỉ quay về relay khi không nối được.
   Điều này bỏ được giới hạn "mọi link qua relay" ở trên.
2. **Cây theo băng thông đo được**: tracker đã nhận tiến độ của từng máy mỗi
   500 ms; có thể dùng nó để đưa máy nhanh lên gần gốc và máy chậm xuống lá,
   hoặc tự đổi fanout.
3. **Mã hoá xoá (erasure coding)** cho các chunk cuối để giảm thời gian chờ nút chậm.
