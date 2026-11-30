# croc-multi: gửi một file cho nhiều người bằng croc

`croc-multi` mở rộng [croc](https://github.com/schollz/croc), công cụ gửi file mã hoá đầu-cuối chỉ bằng một mã ngắn. croc gốc chỉ gửi **một-một**: muốn gửi cho 5 người thì phải chạy 5 lần, người sau chờ người trước. Bản này thêm gửi **một-nhiều** theo hai mô hình:

- **Mô hình 1 (Star), lệnh `croc group`.** Một lệnh gửi cho cả nhóm. Mỗi người nhận có mã và phiên croc riêng, và nhận bằng croc bình thường. Máy gửi băm và đọc file một lần cho cả nhóm, chia băng thông bằng DRR và hẹn được giờ bắt đầu.
- **Mô hình 2 (peer-assisted), lệnh `croc group --peer-assist`.** Máy nhận vừa tải vừa chuyển tiếp cho nhau từng chunk đã kiểm tra SHA-256, nên máy gửi chỉ upload 1 đến khoảng 3 bản dù có bao nhiêu người. Người nhận dùng lệnh mới `croc join`.

Mọi lệnh cũ của croc vẫn chạy như trước (`croc send`, `croc <mã>`, `croc relay`...). README gốc của croc (tiếng Anh) nằm ở [README.croc.md](README.croc.md).

**Mục lục:** [1. Cải tiến](#1-cải-tiến-so-với-croc-gốc) · [2. Kết quả đo](#2-kết-quả-đo) · [3. Cài đặt](#3-cài-đặt) · [4. Hướng dẫn sử dụng](#4-hướng-dẫn-sử-dụng) · [5. Kịch bản test](#5-kiểm-chứng-cải-tiến-bằng-kịch-bản-test) · [6. Kiến trúc](#6-kiến-trúc-và-mã-nguồn) · [7. Hạn chế](#7-hạn-chế)

## 1. Cải tiến so với croc gốc

| Vấn đề khi dùng croc gốc cho cả nhóm | Cải tiến trong croc-multi | Cách dùng | Kịch bản test |
| --- | --- | --- | --- |
| Gửi cho N người phải chạy N lệnh, người sau chờ người trước xong | Một lệnh gửi cho cả nhóm. Mỗi người một mã, một phiên riêng, mọi người nhận song song | `croc group -n 5 file` | 1 |
| Máy gửi băm và đọc lại cả file cho từng người | Băm một lần rồi dùng lại cho mọi người. Mọi phiên đọc qua một nguồn chung có cache 64 MiB | mặc định | 2 |
| Không có giới hạn băng thông chung; `--throttleUpload` áp riêng từng phiên | `--limit` là giới hạn của cả nhóm, chia bằng DRR có trọng số. Phần băng thông ai không dùng được chuyển cho người khác | `--limit 20M --weights 2,1,1` | 3 |
| Không hẹn được giờ; ai vào trước nhận trước | Giữ dữ liệu đến khi đủ người hoặc đến giờ hẹn | `--wait-all`, `--wait-for 20`, `--start-at 10:00` | 4 |
| Máy gửi phải upload N bản nên đường upload là nút thắt | Máy nhận chuyển tiếp cho nhau theo cây, chuỗi hoặc hybrid. Máy gửi chỉ upload 1 đến khoảng 3 bản | `--peer-assist --topology hybrid` | 5 |
| Khi máy nhận chuyển tiếp cho nhau, một máy rớt sẽ làm kẹt các máy phía sau nó | Tracker chuyển các máy con sang cha khác. Máy rớt chạy lại đúng lệnh cũ thì chỉ tải phần còn thiếu | tự động | 6 |
| Dữ liệu đi qua máy của người nhận khác có thể bị sửa | Mỗi chunk có SHA-256 trong manifest của máy gửi. Chunk sai bị bỏ; 3 chunk sai thì cắt link và không cho máy đó làm cha nữa | tự động | 7 |
| Khó đo đạc để so sánh | Báo cáo JSON: thời gian, thông lượng từng người, chỉ số công bằng Jain, số lần băm, số lần đọc đĩa, số bản máy gửi đã upload | `--report run.json` | mọi kịch bản |

Bảo mật giữ nguyên mức của croc. Mỗi người nhận xác thực bằng mã riêng qua PAKE. Ở mô hình 2, mỗi link giữa hai máy nhận có phòng relay và khoá AES-256-GCM ngẫu nhiên riêng, nên relay và người ngoài nhóm không đọc được dữ liệu.

## 2. Kết quả đo

Số liệu dưới đây lấy từ một lần chạy `scripts/test-cai-tien.sh` (mục 5) ngày 30/11/2026. Điều kiện: một máy Linux, relay cục bộ, file ngẫu nhiên 57,2 MiB, 5 người nhận, upload máy gửi giới hạn 20 MiB/s. Cả 27 mục kiểm tra đều đạt, và mọi bản nhận đều khớp SHA-256 với file gốc.

**Thời gian đến khi người nhận cuối xong, tính từ lúc bắt đầu gửi (kịch bản 5):**

| Cách gửi | Máy nhận upload thoải mái | Máy nhận upload 5 MiB/s | Số bản máy gửi upload |
| --- | --- | --- | --- |
| Mô hình 1 (`croc group`) | 14,28 s | 14,28 s | 5 |
| Mô hình 2, cây k=2 (`tree`) | 5,88 s | 23,06 s | 2 |
| Mô hình 2, chuỗi (`chain`) | 3,00 s | 11,62 s | 1 |
| Mô hình 2, `hybrid` k=2 | 6,32 s | 10,09 s | 2,17 / 3,23 |

**Các cải tiến khác (kịch bản 1 đến 4, 6, 7):**

| Kịch bản | Khi không có cải tiến | croc-multi |
| --- | --- | --- |
| 1. Gửi cho 5 người | Gửi lần lượt: 5 lệnh. Người cuối chờ 13,01 s mới bắt đầu nhận; cả nhóm xong sau 16,18 s | 1 lệnh. Cả nhóm bắt đầu sau 0,24 s, xong sau 14,63 s |
| 2. Băm và đọc file | Mỗi phiên tự làm: 5 lần băm, 9.160 lượt đọc đĩa (286,1 MiB) | 1 lần băm, 1.832 lượt đọc đĩa (57,2 MiB); Jain 1,000 |
| 3. Trọng số 2, 1, 1 | Không chia được: mỗi phiên croc tự giới hạn riêng | An xong lúc 5,71 s, Binh và Chi lúc 8,54 s và 8,55 s (lý thuyết 5,72 s và 8,58 s) |
| 4. 3 người vào cách nhau 2 s | Không hẹn giờ: bắt đầu lệch nhau 4,01 s, xong lệch 4,92 s | `--wait-all`: bắt đầu lệch 0,00 s, xong lệch 0,03 s |
| 6. Máy giữa cây bị tắt rồi chạy lại | Các máy con của nó sẽ kẹt | 5/5 máy xong, 2 lần đổi cha, R1 dùng lại 64/229 chunk đã có |
| 7. Máy chuyển tiếp sửa dữ liệu | Dữ liệu sai lan xuống cả cây | 6 chunk sai bị chặn, 2 lần đổi cha, 5/5 file đúng |

Đọc kết quả:

- **Mô hình 1 chỉ nhanh hơn gửi lần lượt một chút** (14,63 s so với 16,18 s; phần chênh là bắt tay và băm lặp lại), vì upload của máy gửi vẫn là nút thắt và vẫn phải đẩy 5 bản. Lợi ích chính của nó là một lệnh, mọi người cùng nhận, băm và đọc file một lần, và chia băng thông có kiểm soát.
- **Mô hình 2 mới rút ngắn thời gian**, vì máy gửi chỉ upload 1 đến khoảng 3 bản. Chuỗi và hybrid luôn xong trước mô hình 1. Cây thường thì chậm hơn mô hình 1 khi máy nhận chỉ upload được 5 MiB/s, vì mỗi máy phải nuôi 2 con; hybrid khắc phục điều này.
- Mọi số đo khớp công thức lý thuyết trong khoảng 6%. Số đo trên một máy chưa có độ trễ và mất gói như mạng thật (xem mục 7).

## 3. Cài đặt

Cần [Go](https://go.dev/dl/) để build (bản 1.27.3 trở lên, theo `go.mod`):

```bash
git clone -b duy https://github.com/CopiumOD/croc-multi
cd croc-multi
go build -o croc.exe .     # Windows
go build -o croc .         # Linux, macOS
```

Nếu đã có sẵn `croc.exe` của nhóm thì chỉ cần chép file đó, không cần Go. Trên Windows, chạy `.\croc.exe` trong thư mục chứa nó (hoặc thêm thư mục đó vào PATH để gõ `croc`).

| Ai | Cần bản nào |
| --- | --- |
| Máy gửi | croc-multi |
| Máy nhận ở mô hình 1 | croc nào cũng được, kể cả croc gốc |
| Máy nhận ở mô hình 2 | croc-multi (vì cần lệnh `croc join`) |

## 4. Hướng dẫn sử dụng

Các ví dụ dưới đây viết `croc`. Trên Windows thay bằng `.\croc.exe` nếu chưa thêm vào PATH. Cờ chung như `--relay`, `--pass`, `--curve` đặt **trước** tên lệnh (`group`, `join`); cờ riêng đặt sau.

### 4.1 Mô hình 1: `croc group`

**Máy gửi** chạy một lệnh cho cả nhóm:

```bash
croc group -n 5 bai-giang.mp4
```

Lệnh in ra một mã riêng cho từng người nhận:

```text
Give each receiver their own command:
  R1         croc sax-straw-spur
  R2         croc swirl-lash-slush
  ...
```

**Mỗi người nhận** dùng đúng mã của mình, với croc thường:

```bash
croc sax-straw-spur                  # Windows
CROC_SECRET=sax-straw-spur croc      # Linux, macOS
```

Máy gửi hiện tiến độ của từng người, và in bảng tổng kết khi cả nhóm xong.

Một số cách dùng thường gặp:

```bash
# đặt tên người nhận, người đầu được gấp đôi băng thông, cả nhóm tối đa 10 MiB/s
croc group --names An,Binh,Chi --weights 2,1,1 --limit 10M bai-giang.mp4

# phát đề thi: đủ 30 người mới bắt đầu gửi, hoặc 10:00 thì gửi dù chưa đủ
croc group -n 30 --wait-all --start-at 10:00 de-thi.zip

# ghi báo cáo JSON để đo đạc
croc group -n 5 --limit 20M --report ket-qua.json video.mp4
```

| Cờ của `croc group` | Ý nghĩa |
| --- | --- |
| `-n 5` / `--names An,Binh` | Số người nhận, hoặc danh sách tên |
| `--limit 20M` | Giới hạn upload chung cho cả nhóm. `20M` là 20 MiB/s, `500K` là 500 KiB/s |
| `--scheduler drr` | Cách chia băng thông: `drr` (mặc định, có trọng số), `rr`, `equal`, `none` |
| `--weights 2,1,1` | Trọng số DRR theo thứ tự người nhận |
| `--wait-all` / `--wait-for 20` | Giữ dữ liệu đến khi đủ cả nhóm / đủ 20 người |
| `--start-after 5m` / `--start-at 10:00` | Bắt đầu sau một khoảng / vào một giờ (cái nào đến trước thì bắt đầu) |
| `--retries 3` | Số lần một người rớt được vào lại (chạy lại đúng mã cũ, croc tự gửi tiếp phần thiếu) |
| `--join-timeout 5m` | Ai chưa vào sau thời gian này thì bị đánh dấu FAILED để nhóm không chờ mãi |
| `--max-receivers 10` | Số người nhận tối đa (mặc định 10) |
| `--cache 64M` | Cache dùng chung cho các phiên đọc file (0 = tắt) |
| `--report run.json` | Ghi báo cáo JSON |
| `--no-shared-hash`, `--no-shared-source` | Tắt tối ưu, dùng làm đường cơ sở khi đo |

### 4.2 Mô hình 2: `croc group --peer-assist` và `croc join`

**Máy gửi** thêm `--peer-assist` và chọn kiểu phân phối:

```bash
croc group --peer-assist -n 5 --topology hybrid --wait-all bai-giang.mp4
```

Lệnh in ra một lệnh `join` riêng cho từng người nhận:

```text
  R1         croc join think-wish-stung
  R2         croc join shout-blade-alike
  ...
```

**Mỗi người nhận** (Windows, Linux, macOS như nhau):

```bash
croc join think-wish-stung
croc join --out D:\nhan-file think-wish-stung      # lưu vào thư mục khác
```

**Người nhận phải để chương trình chạy đến khi thấy dòng `The whole group has finished`.** Sau khi tải xong, máy đó vẫn đang chuyển tiếp cho người khác. Ai thoát sớm thì các máy con của họ được chuyển sang máy khác, vẫn xong nhưng chậm hơn.

| Cờ của máy gửi | Ý nghĩa |
| --- | --- |
| `--peer-assist` | Bật mô hình 2 |
| `--topology tree\|chain\|star\|hybrid` | Hình dạng phân phối (bảng dưới) |
| `--fanout 2` | Số máy con của mỗi máy nhận (tree, hybrid) |
| `--seed-fanout 2` | Số máy nhận lấy thẳng từ máy gửi (mặc định bằng `--fanout`) |
| `--chunk-size 256K` | Cỡ chunk, từ 4K đến 16M; mỗi chunk có một SHA-256 |
| `--limit`, `--wait-all`, `--start-at`, `--report`... | Như mô hình 1 |

| Cờ của `croc join` | Ý nghĩa |
| --- | --- |
| `--out thư-mục` | Nơi lưu file (mặc định thư mục hiện tại) |
| `--upload-limit 5M` | Giới hạn băng thông máy này dùng để chuyển tiếp cho người khác |
| `--overwrite` | Ghi đè file trùng tên nhưng khác kích thước |

Chọn kiểu phân phối:

| `--topology` | Máy gửi upload | Khi nào dùng |
| --- | --- | --- |
| `hybrid` | Khoảng 2 đến 3 bản | **Nên dùng khi không biết mạng của máy nhận.** Cây k=2, cộng thêm link dự phòng từ máy gửi tới các máy ở sâu, chỉ dùng phần băng thông máy gửi còn thừa |
| `tree` (mặc định) | k bản (`--fanout`) | Máy nhận có upload từ k lần tốc độ cần nhận trở lên |
| `chain` | 1 bản | Máy nhận nào cũng có upload tốt và ổn định; một máy chậm làm chậm cả chuỗi phía sau |
| `star` | N bản | Đối chứng, tương đương mô hình 1 |

### 4.3 Dùng trong lớp học hoặc mạng LAN

Mặc định cả hai mô hình dùng relay công cộng của croc. Relay này cho mỗi địa chỉ IP 30 lần vào phòng mỗi phút. Cả lớp ngồi sau một NAT thì dùng chung một IP, nên nhóm lớn dễ chạm giới hạn này và phải chờ (ở mô hình 2, mỗi người nhận cần khoảng 4 đến 6 lần vào phòng, tính cả hai đầu). Khi đó nên tự chạy relay trên một máy trong mạng:

```bash
croc relay --source-join-limit 500 --room-join-limit 500
```

Mọi người thêm `--relay <ip-máy-relay>:9009` vào lệnh của mình, ví dụ `croc --relay 192.168.1.10:9009 join <mã>`. Ở mô hình 2, relay nên đặt trên máy **khác** máy gửi, vì mọi dữ liệu chuyển tiếp đều đi qua relay. Lần đầu chạy relay trên Windows, tường lửa có thể hỏi; chọn cho phép trong mạng riêng (Private).

### 4.4 Đọc báo cáo `--report`

| Trường | Mô hình | Ý nghĩa |
| --- | --- | --- |
| `elapsed_s` / `elapsed_seconds` | 1 / 2 | Tổng thời gian chạy của máy gửi |
| `started_at`, `start_reason` | cả hai | Lúc bắt đầu gửi dữ liệu và lý do (đủ người, đến giờ) |
| `jain_fairness` | 1 | Độ công bằng Jain: 1 là chia đều tuyệt đối |
| `hash_computed`, `hash_reused` | 1 | Số lần băm thật và số lần dùng lại kết quả băm |
| `source.Reads`, `source.DiskReads`, `source.CacheHits` | 1 | Lượt đọc của các phiên, lượt chạm đĩa thật, lượt lấy từ cache |
| `peers[].throughput_bytes_per_s`, `first_byte_at`, `completed_at` | 1 | Tốc độ và mốc thời gian của từng người |
| `sender_copies`, `seed_offload` | 2 | Số bản máy gửi đã upload, và phần tải được giảm so với gửi N bản |
| `reparents` | 2 | Số lần tracker chuyển máy con sang cha mới |
| `peers[].parent`, `depth`, `forwarded_bytes`, `bad_chunks`, `seconds_from_start` | 2 | Vị trí trong cây, lượng đã chuyển tiếp, số chunk sai đã chặn, lúc xong |

## 5. Kiểm chứng cải tiến bằng kịch bản test

Script `scripts/test-cai-tien.sh` tự chạy 7 kịch bản ở mục 1 trên **một máy**: relay, máy gửi và các máy nhận đều là tiến trình croc nối qua relay cục bộ, nên không cần Internet hay nhiều máy. Upload của từng máy được giả lập bằng `--limit` và `--upload-limit`. Mỗi kịch bản in bảng so sánh, các mục **ĐẠT / CHƯA ĐẠT**, và kiểm tra SHA-256 của mọi bản nhận.

```bash
go build -o croc.exe .               # hoặc chép croc.exe có sẵn vào thư mục gốc repo
bash scripts/test-cai-tien.sh        # chạy cả 7 kịch bản, khoảng 3 đến 5 phút
bash scripts/test-cai-tien.sh 5 7    # chỉ chạy kịch bản 5 và 7
bash scripts/test-cai-tien.sh list   # xem danh sách kịch bản
```

Trên Windows, chạy trong **Git Bash** (cài kèm Git for Windows). Script chạy được trên Linux và macOS. Kết quả được ghi vào `ket-qua-test/ket-qua.md`, kèm log và report JSON của từng lượt chạy. Có thể đổi điều kiện bằng biến môi trường, ví dụ `SIZE_MB=20 RECEIVERS=4 LIMIT=10M bash scripts/test-cai-tien.sh`.

| Kịch bản | Cải tiến được kiểm | So với |
| --- | --- | --- |
| 1 | Một lệnh cho cả nhóm, mọi người nhận cùng lúc | Gửi lần lượt từng người như croc gốc |
| 2 | Băm và đọc file một lần | Số yêu cầu băm và đọc của 5 phiên |
| 3 | Chia băng thông DRR có trọng số, không để phí | Thời gian tính theo lý thuyết |
| 4 | Hẹn giờ `--wait-all` | Gửi ngay khi có người vào |
| 5 | Mô hình 2 giảm số bản máy gửi upload | Mô hình 1, ở hai mức upload của máy nhận |
| 6 | Tự gắn lại cây và tải tiếp khi một máy rớt | Lần chạy không có sự cố |
| 7 | Kiểm tra SHA-256 từng chunk, cô lập máy gian lận | Máy chuyển tiếp sửa dữ liệu (cờ ẩn `croc join --demo-corrupt`) |

Mục tiêu, các bước, tiêu chí đạt và cách demo bằng tay trên nhiều máy của từng kịch bản nằm trong [docs/kich-ban-test.md](docs/kich-ban-test.md).

Kiểm thử tự động bằng Go (cần Go):

```bash
go test ./src/grouptransfer/ ./src/peerassist/ ./src/cli/
go test -race ./src/peerassist/
```

## 6. Kiến trúc và mã nguồn

| Phần | Vị trí | Tài liệu |
| --- | --- | --- |
| Hook cho croc (5 hook, không đặt thì croc chạy như bản gốc) | `src/croc/group_hooks.go` | [docs/group-transfer.md](docs/group-transfer.md) |
| Mô hình 1: quản lý phiên, bộ chia băng thông, băm và đọc dùng chung, tiến độ | `src/grouptransfer/` | [docs/group-transfer.md](docs/group-transfer.md) |
| Mô hình 2: tracker, cây phân phối, giao thức link, kiểm tra chunk, lưu đĩa | `src/peerassist/` | [docs/peer-assisted.md](docs/peer-assisted.md) |
| Lệnh `croc group`, `croc join` | `src/cli/group.go`, `src/cli/peerassist.go` | mục 4 ở trên |
| Kịch bản test | `scripts/test-cai-tien.sh` | [docs/kich-ban-test.md](docs/kich-ban-test.md) |

Ở mô hình 1, mỗi người nhận là một `croc.Client` độc lập (mã, PAKE, khoá và kết nối riêng); máy gửi chỉ dùng chung phần đọc file, kết quả băm và bộ chia băng thông. Ở mô hình 2, máy gửi vừa là tracker vừa là nguồn đầu tiên: kênh điều khiển với từng người nhận có dạng hình sao, còn dữ liệu chảy theo cây qua relay.

## 7. Hạn chế

- **Mọi dữ liệu vẫn đi qua relay.** Mô hình 2 giảm tải đường upload của máy gửi, không giảm tải relay. Nó có lợi khi máy gửi ở mạng yếu còn relay đặt trên máy có mạng tốt.
- **Máy gửi là điểm lỗi duy nhất**: nó vừa là tracker vừa là nguồn đầy đủ duy nhất lúc đầu.
- Ở mô hình 2, máy cha im lặng (không trả lời yêu cầu chunk) chưa bị phát hiện, vì chưa có thời hạn cho từng yêu cầu. Dữ liệu sai thì luôn bị phát hiện.
- Số đo mới làm trên một máy, mỗi cấu hình chạy một lần, tối đa 6 người nhận. Bước tiếp theo là đo với độ trễ và mất gói (`tc netem`, Mininet) và trên nhiều máy thật.
- Mô hình 2 chưa gửi được thư mục rỗng.

## Nguồn gốc và giấy phép

Dựa trên [croc](https://github.com/schollz/croc) của Zack Scholl, giấy phép MIT (xem [LICENSE](LICENSE)). Các phần thêm mới dùng cùng giấy phép.
