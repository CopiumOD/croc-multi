# Kịch bản test: kiểm chứng các cải tiến của croc-multi

Tài liệu này mô tả 7 kịch bản test, mỗi kịch bản kiểm một cải tiến ở [README](../README.md#1-cải-tiến-so-với-croc-gốc). Mỗi kịch bản ghi rõ cải tiến được kiểm, đường cơ sở để so sánh, cách làm, tiêu chí đạt và kết quả đo. Có hai cách chạy:

- **Tự động trên một máy** bằng `scripts/test-cai-tien.sh`. Nên dùng cách này để lấy số đo, vì điều kiện giống nhau giữa các lần chạy.
- **Bằng tay trên nhiều máy** để demo trực tiếp (mục 4).

## 1. Chuẩn bị và cách chạy

| Cần có | Ghi chú |
| --- | --- |
| Bản croc-multi | `go build -o croc.exe .` ở thư mục gốc repo, hoặc chép `croc.exe` có sẵn vào đó. Script tự tìm `./croc.exe`, `./croc`, rồi `croc` trong PATH; có thể chỉ định bằng `CROC=đường/dẫn` |
| bash | Windows: Git Bash (cài kèm Git for Windows). Linux, macOS: bash có sẵn |
| Cổng 9301 đến 9305 trên 127.0.0.1 còn trống | Đổi bằng `PORT=9401` nếu bận |
| Khoảng 400 MB đĩa trống | File thử 57,2 MiB và tối đa 5 bản nhận cùng lúc. Bản nhận bị xoá ngay sau khi kiểm tra SHA-256 (đặt `KEEP=1` để giữ) |
| Khoảng 3 đến 5 phút | Cho cả 7 kịch bản. Kịch bản 5 lâu nhất (khoảng 1,5 phút) |

```bash
bash scripts/test-cai-tien.sh            # cả 7 kịch bản
bash scripts/test-cai-tien.sh 1 5 7      # chỉ một số kịch bản
bash scripts/test-cai-tien.sh list       # danh sách kịch bản
SIZE_MB=20 RECEIVERS=4 bash scripts/test-cai-tien.sh 5   # đổi điều kiện
```

| Biến môi trường | Mặc định | Ý nghĩa |
| --- | --- | --- |
| `SIZE_MB` | 60.000.000 byte (57,2 MiB) | Cỡ file thử, theo MiB |
| `RECEIVERS` | 5 | Số máy nhận ở kịch bản 1, 2, 5, 6, 7 |
| `LIMIT` | `20M` | Upload giả lập của máy gửi (20 MiB/s) |
| `SLOW` | `5M` | Upload giả lập của máy nhận yếu (kịch bản 5, 6) |
| `PORT` | 9301 | Cổng đầu của relay cục bộ |
| `OUT` | `ket-qua-test` | Thư mục kết quả |
| `KEEP` | (trống) | Đặt `1` để giữ lại các file đã nhận |

**Script làm gì ở mọi kịch bản:**

1. Tạo một file ngẫu nhiên (để croc không nén được) và chạy một relay croc trên 127.0.0.1, nới giới hạn số lần vào phòng (`--source-join-limit 1000 --room-join-limit 1000`) vì mọi tiến trình đều cùng một IP.
2. Chạy máy gửi, đọc mã của từng người nhận từ dòng nó in ra, rồi chạy các máy nhận. Mọi máy là tiến trình croc trên cùng máy.
3. Giả lập đường upload: máy gửi `--limit 20M`, máy nhận ở mô hình 2 `croc join --upload-limit`.
4. Đọc report JSON của máy gửi (`--report`), so mọi bản nhận với file gốc bằng SHA-256, in bảng so sánh và từng mục **ĐẠT / CHƯA ĐẠT**.
5. Ghi tất cả vào `ket-qua-test/ket-qua.md`. Log của từng tiến trình và report JSON nằm trong thư mục con của từng kịch bản (`ket-qua-test/kb1/`...).

"Thời gian tính từ lúc bắt đầu gửi" là từ `started_at` trong report (lúc dữ liệu bắt đầu chảy) đến lúc người nhận cuối xong, nên không tính lúc chờ mọi người vào.

## 2. Các kịch bản

### Kịch bản 1: một lệnh cho cả nhóm, so với gửi lần lượt như croc gốc

| Mục | Nội dung |
| --- | --- |
| Cải tiến được kiểm | `croc group`: một lệnh gửi cho cả nhóm, mỗi người một mã, mọi người nhận song song |
| Đường cơ sở | Gửi lần lượt 5 lượt, mỗi lượt một phiên croc cho một người, người sau chờ người trước xong. Đó là cách duy nhất khi dùng croc gốc |
| Điều kiện | 5 người nhận, máy gửi 20 MiB/s |
| Lệnh máy gửi | Lần lượt: `croc group --names Rk --limit 20M video.bin`, 5 lần. Mô hình 1: `croc group -n 5 --wait-all --limit 20M video.bin` |
| Lệnh máy nhận | `CROC_SECRET=<mã> croc --yes --out Rk` (croc thường) |
| Đo | Số lệnh máy gửi phải chạy, số lần băm (`hash_computed`), lúc người cuối bắt đầu nhận (`started_at`), lúc cả nhóm xong |
| Tiêu chí đạt | (1) Mô hình 1: người cuối bắt đầu nhận sau dưới 3 s. (2) Mô hình 1 băm file 1 lần. (3) Mô hình 1 xong không chậm hơn gửi lần lượt. (4) 10/10 bản đúng |

Vì sao mỗi lượt gửi lần lượt dùng `croc group` với một người nhận thay vì `croc send --throttleUpload 20M`: cờ `--throttleUpload` của croc gốc cho vọt 1 giây đầu (khoảng 20 MiB) không giới hạn. Nếu dùng nó thì lượt nào cũng được lợi vài giây so với một đường mạng 20 MiB/s thật, và phép so sánh không công bằng. `croc group` với một người là đúng một phiên croc thường, có cùng bộ giới hạn chặt như mô hình 1.

**Kết quả (30/11/2026):**

| Tiêu chí | Gửi lần lượt (croc gốc) | Mô hình 1 |
| --- | --- | --- |
| Số lệnh máy gửi phải chạy | 5 | 1 |
| Số lần máy gửi băm file | 5 | 1 |
| Người cuối bắt đầu nhận sau | 13,01 s | 0,24 s |
| Cả nhóm nhận xong sau | 16,18 s | 14,63 s |
| Số bản nhận đúng | 5/5 | 5/5 |

Tổng thời gian chỉ chênh phần bắt tay và băm lặp lại, vì nút thắt là upload của máy gửi: cách nào cũng phải đẩy 5 bản. Mô hình 1 không hứa làm nhanh hơn ở điểm này; mô hình 2 mới giảm thời gian (kịch bản 5).

### Kịch bản 2: băm và đọc file một lần cho cả nhóm

| Mục | Nội dung |
| --- | --- |
| Cải tiến được kiểm | `PrepareCache` (băm một lần, dùng lại cho mọi phiên) và `SharedSource` (một nguồn đọc chung có cache LRU 64 MiB, gộp các lượt đọc trùng) |
| Đường cơ sở | Số yêu cầu của chính 5 phiên trong lần chạy đó: 5 yêu cầu băm, và mỗi phiên đọc cả file theo lát 32 KiB. Nếu không dùng chung thì yêu cầu nào cũng phải băm hoặc đọc đĩa thật, như 5 phiên croc gốc |
| Lệnh máy gửi | `croc group -n 5 --wait-all --limit 20M --report report.json video.bin` |
| Đo | `hash_computed`, `hash_reused`, `source.Reads` (yêu cầu đọc), `source.DiskReads` và `source.DiskBytes` (chạm đĩa thật), `source.CacheHits`, `jain_fairness` |
| Tiêu chí đạt | (1) Băm 1 lần, dùng lại 4 lần. (2) Đọc từ đĩa không quá 1,1 lần cỡ file. (3) Số lượt chạm đĩa ít hơn số yêu cầu đọc ít nhất 4 lần. (4) Jain ≥ 0,99. (5) 5/5 bản đúng |

**Kết quả (30/11/2026):**

| Tiêu chí | Nếu mỗi phiên tự làm | Mô hình 1 (đo được) |
| --- | --- | --- |
| Số lần băm cả file | 5 | 1 (dùng lại 4 lần) |
| Số lượt đọc chạm đĩa | 9.160 | 1.832 |
| Dữ liệu đọc từ đĩa | 286,1 MiB | 57,2 MiB |
| Lượt đọc lấy từ cache dùng chung | - | 7.328 |
| Chỉ số công bằng Jain | - | 1,000 |

Muốn chạy đường cơ sở thật để đối chứng, thêm `--no-shared-hash --no-shared-source` vào lệnh máy gửi. Thời gian gần như không đổi, vì hệ điều hành đã có page cache; lợi ích là giảm số lần băm và đọc đĩa, đáng kể khi file lớn hơn RAM hoặc nằm trên ổ chậm.

### Kịch bản 3: chia băng thông theo trọng số (DRR), không để phí

| Mục | Nội dung |
| --- | --- |
| Cải tiến được kiểm | Bộ chia băng thông DRR: giới hạn `--limit` là của cả nhóm, chia theo trọng số; phần của người đã xong chuyển cho người khác (work-conserving) |
| Điều kiện | 3 người nhận An, Binh, Chi, trọng số 2, 1, 1; máy gửi 20 MiB/s |
| Lệnh máy gửi | `croc group --names An,Binh,Chi --weights 2,1,1 --wait-all --limit 20M video.bin` |
| Lý thuyết | Khi cả 3 cùng nhận, An được 1/2 băng thông, Binh và Chi mỗi người 1/4. An xong lúc 2S/L = 5,72 s. Sau đó Binh và Chi dùng hết phần của An, nên xong lúc 3S/L = 8,58 s, đúng bằng thời gian nếu không ai bị giới hạn riêng |
| Tiêu chí đạt | (1) An xong trước Binh và Chi ít nhất 20%. (2) Cả nhóm xong trong 3S/L + 15%. (3) 3/3 bản đúng |

**Kết quả (30/11/2026):**

| Người nhận | Trọng số | Xong sau | Lý thuyết | Tốc độ trung bình |
| --- | --- | --- | --- | --- |
| An | 2 | 5,71 s | 5,72 s | 10,0 MiB/s |
| Binh | 1 | 8,54 s | 8,58 s | 6,7 MiB/s |
| Chi | 1 | 8,55 s | 8,58 s | 6,7 MiB/s |

### Kịch bản 4: hẹn giờ, đủ người mới bắt đầu gửi

| Mục | Nội dung |
| --- | --- |
| Cải tiến được kiểm | Cổng bắt đầu: `--wait-all`, `--wait-for`, `--start-after`, `--start-at` |
| Điều kiện | 3 người nhận vào cách nhau 2 giây; máy gửi 20 MiB/s |
| Lần A (đường cơ sở) | `croc group -n 3 --limit 20M video.bin`: ai vào thì được gửi ngay, như croc thường |
| Lần B | `croc group -n 3 --wait-all --limit 20M video.bin`: giữ dữ liệu đến khi đủ 3 người |
| Đo | Chênh lệch giữa người sớm nhất và muộn nhất ở `first_byte_at` (bắt đầu nhận) và `completed_at` (nhận xong) |
| Tiêu chí đạt | (1) Lần B bắt đầu lệch dưới 0,5 s. (2) Lần B xong lệch dưới 1 s. (3) Lần A bắt đầu lệch từ 3 s (để thấy vấn đề mà cổng giải quyết) |

**Kết quả (30/11/2026):**

| Tiêu chí | A: không hẹn giờ | B: `--wait-all` |
| --- | --- | --- |
| Chênh lệch lúc bắt đầu nhận | 4,01 s | 0,00 s |
| Chênh lệch lúc nhận xong | 4,92 s | 0,03 s |

Ứng dụng: phát đề thi hay tài liệu cho cả lớp cùng lúc, không ai được nhận trước.

### Kịch bản 5: mô hình 2 giảm số bản máy gửi phải upload

| Mục | Nội dung |
| --- | --- |
| Cải tiến được kiểm | Mô hình 2: máy nhận chuyển tiếp cho nhau, máy gửi chỉ upload k bản (cây), 1 bản (chuỗi) hoặc khoảng 2 đến 3 bản (hybrid) |
| Điều kiện | 5 người nhận, máy gửi 20 MiB/s. Hai mức upload của máy nhận: không giới hạn, và 5 MiB/s |
| Lệnh máy gửi | Mô hình 1: `croc group -n 5 --wait-all --limit 20M video.bin`. Mô hình 2: `croc group --peer-assist -n 5 --wait-all --limit 20M --topology tree\|chain\|hybrid video.bin` |
| Lệnh máy nhận | Mô hình 2: `croc join --upload-limit 5M --out Rk <mã>` (bỏ `--upload-limit` ở mức không giới hạn) |
| Đo | Thời gian từ lúc bắt đầu đến khi người cuối xong (`seconds_from_start`), số bản máy gửi upload (`sender_copies`) |
| Lý thuyết | Mô hình 1: N·S/U_s = 14,3 s. Cây: S / min(U_s/k_s, U_r/k). Chuỗi: S / min(U_s, U_r) |
| Tiêu chí đạt | (1) Cây k=2: máy gửi upload ≤ 2,2 bản. (2) Chuỗi: ≤ 1,2 bản. (3) Máy nhận upload thoải mái: cả 3 kiểu xong trước mô hình 1. (4) Máy nhận upload 5 MiB/s: hybrid xong trước cả mô hình 1 lẫn cây thường. (5) 35/35 bản đúng |

**Kết quả (30/11/2026):**

| Cách gửi | Máy nhận upload thoải mái | Máy nhận upload 5 MiB/s | Số bản máy gửi upload |
| --- | --- | --- | --- |
| Mô hình 1 | 14,28 s | 14,28 s | 5 |
| Mô hình 2, cây k=2 | 5,88 s (lý thuyết 5,72) | 23,06 s (22,89) | 2 |
| Mô hình 2, chuỗi | 3,00 s (2,86) | 11,62 s (11,44) | 1 |
| Mô hình 2, hybrid k=2 | 6,32 s | 10,09 s | 2,17 / 3,23 |

Cây thường chậm hơn mô hình 1 khi máy nhận upload yếu, vì mỗi máy phải chia 5 MiB/s cho 2 con (2,5 MiB/s mỗi con, trong khi mô hình 1 cho mỗi người 4 MiB/s). Hybrid lấp chỗ thiếu bằng link dự phòng từ máy gửi, nên luôn xong trước mô hình 1.

### Kịch bản 6: một máy giữa cây rớt rồi chạy lại

| Mục | Nội dung |
| --- | --- |
| Cải tiến được kiểm | Tracker tự gắn lại cây khi một máy rớt (không tạo vòng); máy chạy lại chỉ tải phần còn thiếu (băm lại các chunk đã có trên đĩa) |
| Điều kiện | Cây k=2, 5 người nhận, máy nhận upload 5 MiB/s (để lượt gửi đủ dài). R1 nuôi R3 và R4 |
| Các bước | Bắt đầu gửi. Khi R1 đã nhận khoảng 1/4 file (theo dòng tiến độ của chính nó), tắt R1 như khi đóng cửa sổ. 3 giây sau chạy lại R1 đúng lệnh cũ, cùng thư mục `--out` |
| Đo | `completed`, `reparents`, cha cuối cùng của R3 và R4, số chunk R1 dùng lại (dòng `already on disk, resuming` trong log của R1) |
| Tiêu chí đạt | (1) 5/5 máy hoàn tất. (2) Có ít nhất 1 lần đổi cha. (3) R1 chạy lại dùng lại hơn 0 chunk. (4) 5/5 bản đúng |

**Kết quả (30/11/2026):** 5/5 máy hoàn tất; 2 lần đổi cha (R3 về máy gửi, R4 sang R2); R1 chạy lại dùng lại 64/229 chunk đã có (dòng `64 already on disk, resuming`); 5/5 bản đúng.

### Kịch bản 7: máy chuyển tiếp cố tình sửa dữ liệu

| Mục | Nội dung |
| --- | --- |
| Cải tiến được kiểm | Mỗi chunk được kiểm SHA-256 theo manifest của máy gửi trước khi ghi và chuyển tiếp. 3 chunk sai thì cắt link, máy gửi sai bị đánh dấu không tin cậy và các con của nó được chuyển sang cha khác |
| Điều kiện | Cây k=2, 5 người nhận, `--seed-fanout 1`: máy gửi chỉ nuôi R1, nên mọi dữ liệu lúc đầu đều đi qua R1 |
| Máy gian lận | R1 chạy `croc join --demo-corrupt <mã>`. Đây là cờ ẩn chỉ dùng để demo: lật 1 byte trong mọi chunk R1 chuyển tiếp. Bản của chính R1 vẫn đúng |
| Đo | `bad_chunks` của từng máy, `reparents`, cha lúc cuối; dòng `link down: parent R1 (dropped after 3 bad chunks)` trong log máy con |
| Tiêu chí đạt | (1) Có chunk sai bị chặn. (2) Có ít nhất 1 lần đổi cha. (3) 5/5 bản đúng, kể cả của R1 |

**Kết quả (30/11/2026):** cả hai con của R1 (R2, R3) đều chặn 3 chunk sai rồi cắt link, tổng cộng 6 chunk sai bị chặn; tracker chuyển chúng sang cha khác (2 lần đổi cha); cả lượt xong sau 5,98 s; 5/5 bản đúng. Chunk sai không được ghi xuống đĩa và không được chuyển tiếp cho ai.

## 3. Tổng kết lần chạy ngày 30/11/2026

Máy Linux, relay cục bộ, file 57,2 MiB, cả 7 kịch bản chạy một lượt hết 3 phút 10 giây. **27/27 mục đạt**, mọi bản nhận khớp SHA-256 với file gốc.

| Kịch bản | Số mục đạt |
| --- | --- |
| 1. Một lệnh cho cả nhóm | 4/4 |
| 2. Băm và đọc file một lần | 5/5 |
| 3. Chia băng thông DRR có trọng số | 3/3 |
| 4. Hẹn giờ | 3/3 |
| 5. Mô hình 2 giảm số bản máy gửi upload | 5/5 |
| 6. Máy giữa cây rớt rồi chạy lại | 4/4 |
| 7. Máy chuyển tiếp sửa dữ liệu | 3/3 |

Giới hạn của cách đo: mọi tiến trình chạy trên một máy nên không có độ trễ hay mất gói; băng thông được giới hạn trong chương trình chứ không ở tầng mạng; mỗi cấu hình chạy một lần trong một lượt (chạy lại thì số đo lệch vài phần trăm). Bước tiếp theo là đo bằng `tc netem` hoặc Mininet và trên nhiều máy thật.

## 4. Demo trực tiếp trên nhiều máy

Cần 1 máy chạy relay, 1 máy gửi và 3 máy nhận trong cùng mạng, đều có `croc.exe` của croc-multi. Nên dùng mạng dây hoặc Wi-Fi tốt, vì mọi dữ liệu đi qua máy relay. Một file khoảng 100 MB là vừa. Các lệnh dưới đây chạy trong PowerShell hoặc cmd, trong thư mục chứa `croc.exe`; `192.168.1.10` là IP của máy relay (xem bằng `ipconfig`).

**Bước 0, máy relay:**

```powershell
.\croc.exe relay --source-join-limit 500 --room-join-limit 500
```

**Demo 1, mô hình 1 với hẹn giờ và trọng số.** Máy gửi:

```powershell
.\croc.exe --relay 192.168.1.10:9009 group --names An,Binh,Chi --weights 2,1,1 --limit 5M --wait-all --report m1.json video.mp4
```

Mỗi máy nhận gõ đúng mã của mình: `.\croc.exe --relay 192.168.1.10:9009 <mã>`. Điểm cần chỉ ra: dữ liệu chỉ bắt đầu khi đủ 3 người (dòng `START`); An nhận nhanh gấp đôi khi cả 3 cùng nhận; bảng cuối có tốc độ từng người, độ công bằng, và dòng `hash: 1 computed, 2 reused`.

**Demo 2, mô hình 2.** Máy gửi:

```powershell
.\croc.exe --relay 192.168.1.10:9009 group --peer-assist -n 3 --topology tree --seed-fanout 1 --limit 5M --wait-all --report m2.json video.mp4
```

Mỗi máy nhận: `.\croc.exe --relay 192.168.1.10:9009 join <mã>`. Với `--seed-fanout 1`, máy gửi chỉ đẩy 1 bản cho R1, R1 chuyển tiếp cho R2 và R3. Điểm cần chỉ ra: các dòng `tree: sender -> R1`, `tree: R1 -> R2`; cột FORWARDED của R1; dòng cuối `Sender uploaded ... = 1.00 copies (star would be 3 copies)`. Ước lượng: mô hình 1 cần khoảng 3 × S / 5 MiB/s, mô hình 2 khoảng S / 5 MiB/s nếu mạng giữa các máy nhận nhanh. Với nhóm không biết rõ mạng, nên dùng `--topology hybrid`.

**Demo 3, máy rớt giữa chừng.** Trong lúc demo 2 đang chạy, nhấn Ctrl+C ở R1. Máy gửi in dòng `tree:` mới cho R2 và R3. Chạy lại đúng lệnh của R1: nó in `(N already on disk, resuming)` rồi tải tiếp phần còn thiếu.

**Demo 4, máy gian lận.** Chạy lại demo 2, nhưng R1 thêm cờ ẩn: `.\croc.exe --relay 192.168.1.10:9009 join --demo-corrupt <mã>`. Ở R2 và R3 sẽ thấy `link down: parent R1 (dropped after 3 bad chunks)`, rồi chúng nối sang cha khác. Kiểm tra file cuối cùng trên mọi máy bằng `certutil -hashfile video.mp4 SHA256` (Windows) hoặc `sha256sum video.mp4` (Linux): mọi máy cho cùng một giá trị với file gốc.

Mỗi người nhận ở mô hình 2 phải để cửa sổ chạy đến khi thấy `The whole group has finished`.
