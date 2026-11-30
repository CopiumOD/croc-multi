#!/usr/bin/env bash
# =============================================================================
# Kịch bản test cho thấy các cải tiến của croc-multi so với croc gốc.
#
#   bash scripts/test-cai-tien.sh            chạy cả 7 kịch bản (khoảng 5 phút)
#   bash scripts/test-cai-tien.sh 5 7        chỉ chạy kịch bản 5 và 7
#   bash scripts/test-cai-tien.sh list       liệt kê các kịch bản
#
# Chạy được trên Linux, macOS và Git Bash của Windows. Relay, máy gửi và các
# máy nhận đều là tiến trình croc trên chính máy này, nối với nhau qua một
# relay cục bộ (127.0.0.1), nên không cần Internet. Upload của từng máy được
# giả lập bằng giới hạn trong chương trình (--limit, --upload-limit).
#
# Biến môi trường (không bắt buộc):
#   CROC=đường/dẫn/croc   bản croc-multi cần test. Mặc định tìm ./croc.exe,
#                         ./croc, rồi croc trong PATH.
#   SIZE_MB=20            cỡ file thử theo MiB. Mặc định 60.000.000 byte
#                         (57,2 MiB), giống lần đo trong README.
#   RECEIVERS=5           số máy nhận ở kịch bản 1, 2, 5, 6, 7
#   LIMIT=20M             upload giả lập của máy gửi (1M = 1 MiB/s)
#   SLOW=5M               upload giả lập của máy nhận yếu (kịch bản 5, 6)
#   PORT=9301             cổng đầu của relay cục bộ (dùng 5 cổng liên tiếp)
#   OUT=ket-qua-test      thư mục chứa log, report JSON và file ket-qua.md
#   KEEP=1                giữ lại các file đã nhận (mặc định xoá ngay sau khi
#                         kiểm tra SHA-256 để đỡ tốn đĩa; log và report vẫn giữ)
# =============================================================================

set -u
export LC_NUMERIC=C
export CROC_NO_UPDATE_CHECK=true

RECEIVERS=${RECEIVERS:-5}
LIMIT=${LIMIT:-20M}
SLOW=${SLOW:-5M}
PORT=${PORT:-9301}
OUT=${OUT:-ket-qua-test}
RELAY="127.0.0.1:$PORT"
RUN_TIMEOUT=${RUN_TIMEOUT:-240}
if [ -n "${SIZE_MB:-}" ]; then
	SIZE=$(awk -v m="$SIZE_MB" 'BEGIN { printf "%d", m * 1048576 }')
else
	SIZE=60000000
fi

# "20M" -> "20 MiB/s" để in ra cho dễ đọc
human_rate() {
	case $1 in
	*[kK]) echo "${1%?} KiB/s" ;;
	*[mM]) echo "${1%?} MiB/s" ;;
	*[gG]) echo "${1%?} GiB/s" ;;
	*) echo "$1 byte/s" ;;
	esac
}
LIMIT_TXT=$(human_rate "$LIMIT")
SLOW_TXT=$(human_rate "$SLOW")

PIDS=""
RELAY_PID=""
PASSED=0
FAILED=0
SUMMARY=""

# ----------------------------------------------------------------------------
# Tiện ích chung
# ----------------------------------------------------------------------------

say() { printf '%s\n' "$*"; printf '%s\n' "$*" >>"$OUT/ket-qua.md"; }
note() { printf '%s\n' "$*"; }
die() {
	printf 'LỖI: %s\n' "$*" >&2
	exit 1
}

# Thời điểm hiện tại, tính bằng giây (có phần thập phân).
now() {
	if [ -n "${EPOCHREALTIME:-}" ]; then
		echo "${EPOCHREALTIME/,/.}"
		return
	fi
	local t
	t=$(date +%s.%N 2>/dev/null)
	case $t in
	*N* | '') perl -MTime::HiRes=time -e 'printf "%.3f\n", time' ;;
	*) echo "$t" ;;
	esac
}

# calc "biểu thức awk" -> số, 2 chữ số thập phân
calc() { awk "BEGIN { printf \"%.2f\", $* }"; }
# rate "20M" -> byte/giây (1024-based, giống croc)
rate() {
	awk -v r="$1" 'BEGIN {
		u = toupper(substr(r, length(r))); n = r + 0; m = 1
		if (u == "K") m = 1024; else if (u == "M") m = 1048576; else if (u == "G") m = 1073741824
		printf "%d", n * m }'
}
mib() { awk -v b="$1" 'BEGIN { printf "%.1f", b / 1048576 }'; }

filehash() {
	if command -v sha256sum >/dev/null 2>&1; then
		sha256sum "$1" | awk '{print $1}'
	elif command -v shasum >/dev/null 2>&1; then
		shasum -a 256 "$1" | awk '{print $1}'
	elif command -v md5sum >/dev/null 2>&1; then
		md5sum "$1" | awk '{print $1}'
	else
		md5 -q "$1"
	fi
}

track() { PIDS="$PIDS $*"; }

cleanup() {
	local p
	for p in $PIDS $RELAY_PID; do
		kill "$p" 2>/dev/null
	done
}
trap cleanup EXIT
trap 'echo; echo "Đã dừng."; exit 130' INT TERM

# wait_all <giây tối đa> <pid>... : chờ các tiến trình kết thúc; quá hạn thì dừng chúng.
wait_all() {
	local limit=$1 p alive
	shift
	local deadline=$(($(date +%s) + limit))
	while :; do
		alive=0
		for p in "$@"; do
			if kill -0 "$p" 2>/dev/null; then alive=1; fi
		done
		[ $alive -eq 0 ] && break
		if [ "$(date +%s)" -ge $deadline ]; then
			for p in "$@"; do kill "$p" 2>/dev/null; done
			note "  (quá $limit giây, đã dừng các tiến trình còn chạy)"
			return 1
		fi
		sleep 0.2
	done
	for p in "$@"; do wait "$p" 2>/dev/null; done
	return 0
}

# wait_line <file> <chuỗi> <giây> : chờ đến khi file log có dòng chứa chuỗi.
wait_line() {
	local i=0 tries=$(($3 * 10))
	while [ $i -lt "$tries" ]; do
		if grep -q -- "$2" "$1" 2>/dev/null; then return 0; fi
		sleep 0.1
		i=$((i + 1))
	done
	return 1
}

# code_of <log máy gửi> <tên máy nhận> : lấy mã mà máy gửi in ra cho máy đó.
code_of() {
	awk -v id="$2" '$1 == id && $2 == "croc" { print $NF; exit }' "$1"
}

# Đọc report JSON (đã thụt lề, mỗi dòng một khoá) thành các dòng "khoá giá trị".
# Khoá trong mảng peers có dạng peer.<tên>.<khoá>.
FLAT_AWK='
function days(y, m, d,   era, yoe, doy, doe) {
	y -= (m <= 2); era = int(y / 400); yoe = y - era * 400
	doy = int((153 * (m + (m > 2 ? -3 : 9)) + 2) / 5) + d - 1
	doe = yoe * 365 + int(yoe / 4) - int(yoe / 100) + doy
	return era * 146097 + doe - 719468
}
function epoch(s,   rest, sec, off, sign) {
	if (s !~ /^[0-9][0-9][0-9][0-9]-/ || substr(s, 1, 4) == "0001") return ""
	rest = substr(s, 18)
	match(rest, /^[0-9.]+/); sec = substr(rest, 1, RLENGTH) + 0; rest = substr(rest, RLENGTH + 1)
	off = 0
	if (rest ~ /^[+-]/) { sign = (substr(rest, 1, 1) == "-") ? -1 : 1; off = sign * (substr(rest, 2, 2) * 3600 + substr(rest, 5, 2) * 60) }
	return sprintf("%.6f", days(substr(s, 1, 4) + 0, substr(s, 6, 2) + 0, substr(s, 9, 2) + 0) * 86400 + substr(s, 12, 2) * 3600 + substr(s, 15, 2) * 60 + sec - off)
}
/"peers": *\[/ { inpeers = 1; next }
/^ *"[A-Za-z_]+": / {
	key = $0; sub(/^ *"/, "", key); sub(/".*/, "", key)
	val = $0; sub(/^ *"[A-Za-z_]+": */, "", val); sub(/,$/, "", val); gsub(/"/, "", val)
	if (val ~ /^[\[{]/) next
	if (key ~ /_at$/) val = epoch(val)
	if (inpeers) { if (key == "id") cur = val; print "peer." cur "." key, val } else print key, val
}'

flat() { awk "$FLAT_AWK" "$1" >"$1.flat"; }
# get <report> <khoá> : giá trị của khoá (sau khi flat), rỗng nếu không có.
get() { awk -v k="$2" '$1 == k { print $2; exit }' "$1.flat"; }

row() {
	local line="|" c
	for c in "$@"; do line="$line $c |"; done
	say "$line"
}

check() {
	local desc=$1
	shift
	if "$@"; then
		say "- ĐẠT: $desc"
		PASSED=$((PASSED + 1))
	else
		say "- CHƯA ĐẠT: $desc"
		FAILED=$((FAILED + 1))
	fi
}
le() { awk -v a="$1" -v b="$2" 'BEGIN { exit !(a + 0 <= b + 0) }'; }
maxof() { printf '%s\n' "$@" | awk 'NR == 1 || $1 + 0 > m { m = $1 + 0 } END { printf "%.2f", m }'; }
minof() { printf '%s\n' "$@" | awk 'NR == 1 || $1 + 0 < m { m = $1 + 0 } END { printf "%.2f", m }'; }
lt() { awk -v a="$1" -v b="$2" 'BEGIN { exit !(a + 0 < b + 0) }'; }
eq() { [ "$1" = "$2" ]; }

# ----------------------------------------------------------------------------
# Chuẩn bị: croc, relay cục bộ, file thử
# ----------------------------------------------------------------------------

find_croc() {
	local c
	if [ -n "${CROC:-}" ]; then
		c=$CROC
	elif [ -f ./croc.exe ]; then
		c=./croc.exe
	elif [ -f ./croc ] && [ ! -d ./croc ]; then
		c=./croc
	else
		c=$(command -v croc 2>/dev/null)
	fi
	[ -n "$c" ] && [ -f "$c" ] || die "không tìm thấy croc. Build bằng: go build -o croc.exe .   rồi chạy lại, hoặc đặt CROC=đường/dẫn/croc"
	case $c in
	/*) ;;
	*) c="$(cd "$(dirname "$c")" && pwd)/$(basename "$c")" ;;
	esac
	CROC=$c
	"$CROC" join --help >/dev/null 2>&1 || die "$CROC không phải bản croc-multi (thiếu lệnh join). Hãy build lại từ nhánh có mô hình 1 và 2."
}

start_relay() {
	local ports="$PORT,$((PORT + 1)),$((PORT + 2)),$((PORT + 3)),$((PORT + 4))"
	"$CROC" relay --host 127.0.0.1 --ports "$ports" --source-join-limit 1000 --room-join-limit 1000 >"$OUT/relay.log" 2>&1 &
	RELAY_PID=$!
	local i=0
	while [ $i -lt 100 ]; do
		if [ "$(grep -c 'starting TCP server' "$OUT/relay.log" 2>/dev/null)" -ge 5 ]; then return 0; fi
		kill -0 "$RELAY_PID" 2>/dev/null || break
		sleep 0.1
		i=$((i + 1))
	done
	cat "$OUT/relay.log" >&2
	die "không mở được relay cục bộ trên cổng $ports. Cổng đang bận thì đặt PORT=khác, ví dụ PORT=9401"
}

make_file() {
	mkdir -p "$OUT/src"
	FILE="$OUT/src/video.bin"
	if [ ! -f "$FILE" ] || [ "$(wc -c <"$FILE" | tr -d ' ')" != "$SIZE" ]; then
		note "Tạo file thử ngẫu nhiên $(mib "$SIZE") MiB..."
		head -c "$SIZE" /dev/urandom >"$FILE" || die "không tạo được file thử"
	fi
	SRC_HASH=$(filehash "$FILE")
}

# count_ok <thư mục> <tên máy>... : đếm số máy nhận có file giống hệt file gốc.
count_ok() {
	local dir=$1 n=0 id
	shift
	for id in "$@"; do
		if [ -f "$dir/$id/video.bin" ] && [ "$(filehash "$dir/$id/video.bin")" = "$SRC_HASH" ]; then
			n=$((n + 1))
		fi
	done
	echo $n
}

# prune <thư mục> : xoá các bản đã nhận (đã kiểm tra xong) để đỡ tốn đĩa.
prune() {
	[ -n "${KEEP:-}" ] && return 0
	find "$1" -type f -name video.bin -delete 2>/dev/null
	return 0
}

ids() {
	local i=1 out=""
	while [ $i -le "$1" ]; do
		out="$out R$i"
		i=$((i + 1))
	done
	echo $out
}

# ----------------------------------------------------------------------------
# Chạy một lượt gửi
# ----------------------------------------------------------------------------

# run_group <thư mục> <danh sách tên> <trễ giữa các máy nhận (giây)> [cờ của croc group...]
# Mô hình 1: máy gửi chạy "croc group", mỗi máy nhận chạy croc thường.
run_group() {
	local dir=$1 names=$2 stagger=$3 id code pids=""
	shift 3
	rm -rf "$dir"
	mkdir -p "$dir"
	T_LAUNCH=$(now)
	"$CROC" --relay "$RELAY" group --port "$PORT" --report "$dir/report.json" --interval 1s "$@" "$FILE" >"$dir/sender.log" 2>&1 &
	local sp=$!
	track $sp
	local first=1
	for id in $names; do
		wait_line "$dir/sender.log" "^  $id " 20 || {
			note "  máy gửi không in mã cho $id, xem $dir/sender.log"
			break
		}
		code=$(code_of "$dir/sender.log" "$id")
		[ $first -eq 1 ] || sleep "$stagger"
		first=0
		mkdir -p "$dir/$id"
		CROC_SECRET="$code" "$CROC" --relay "$RELAY" --yes --overwrite --out "$dir/$id" >"$dir/$id.log" 2>&1 &
		pids="$pids $!"
		track $!
	done
	wait_all "$RUN_TIMEOUT" $sp $pids
	T_END=$(now)
	[ -f "$dir/report.json" ] && flat "$dir/report.json"
}

# run_peer <thư mục> <số máy nhận> <upload máy nhận> [cờ của croc group...]
# Mô hình 2: máy gửi chạy "croc group --peer-assist", máy nhận chạy "croc join".
run_peer() {
	local dir=$1 n=$2 up=$3 id code pids=""
	shift 3
	rm -rf "$dir"
	mkdir -p "$dir"
	"$CROC" --relay "$RELAY" group --peer-assist -n "$n" --wait-all --limit "$LIMIT" --report "$dir/report.json" --interval 1s "$@" "$FILE" >"$dir/sender.log" 2>&1 &
	local sp=$!
	track $sp
	for id in $(ids "$n"); do
		wait_line "$dir/sender.log" "^  $id " 20 || break
		code=$(code_of "$dir/sender.log" "$id")
		"$CROC" --relay "$RELAY" join --out "$dir/$id" --upload-limit "$up" --interval 1s "$code" >"$dir/$id.log" 2>&1 &
		pids="$pids $!"
		track $!
	done
	wait_all "$RUN_TIMEOUT" $sp $pids
	[ -f "$dir/report.json" ] && flat "$dir/report.json"
}

# Thời điểm người nhận cuối xong, tính từ lúc bắt đầu gửi dữ liệu.
m1_finish() { # report mô hình 1
	local start last=0 id t
	start=$(get "$1" started_at)
	for id in $2; do
		t=$(get "$1" "peer.$id.completed_at")
		[ -n "$t" ] && last=$(awk -v a="$last" -v b="$t" -v s="$start" 'BEGIN { d = b - s; printf "%.2f", (d > a ? d : a) }')
	done
	echo "$last"
}
m2_finish() { # report mô hình 2
	awk '$1 ~ /^peer\..*\.seconds_from_start$/ { if ($2 > m) m = $2 } END { printf "%.2f", m }' "$1.flat"
}

# ----------------------------------------------------------------------------
# Các kịch bản
# ----------------------------------------------------------------------------

kb_title() {
	say ""
	say "## Kịch bản $1: $2"
	say ""
}

# 1. Gửi lần lượt từng người (cách làm với croc gốc) so với mô hình 1.
kb1() {
	kb_title 1 "Gửi cho $RECEIVERS người: gửi lần lượt như croc gốc so với mô hình 1"
	say "Máy gửi giới hạn upload $LIMIT_TXT. Gửi lần lượt: mỗi lượt một phiên croc cho một người, người sau chờ người trước xong (đó là cách duy nhất với croc gốc). Mô hình 1: một lệnh \`croc group -n $RECEIVERS --wait-all\`."
	say ""
	local dir="$OUT/kb1" names id t0="" last_start=0 seq_ok=0 seq_hash=0 rep
	names=$(ids "$RECEIVERS")
	rm -rf "$dir"
	note "  gửi lần lượt cho $RECEIVERS người..."
	for id in $names; do
		run_group "$dir/lan-luot/$id" "$id" 0 --names "$id" --limit "$LIMIT"
		rep="$dir/lan-luot/$id/report.json"
		[ -n "$t0" ] || t0=$T_LAUNCH
		last_start=$(calc "$(get "$rep" started_at) - $t0")
		seq_hash=$((seq_hash + $(get "$rep" hash_computed)))
		seq_ok=$((seq_ok + $(count_ok "$dir/lan-luot/$id" "$id")))
		prune "$dir/lan-luot/$id"
	done
	local seq_total
	seq_total=$(calc "$T_END - $t0")

	note "  mô hình 1: một lệnh croc group..."
	run_group "$dir/mo-hinh-1" "$names" 0 -n "$RECEIVERS" --wait-all --limit "$LIMIT"
	rep="$dir/mo-hinh-1/report.json"
	local m1_total m1_wait m1_ok
	m1_total=$(calc "$T_END - $T_LAUNCH")
	m1_wait=$(calc "$(get "$rep" started_at) - $T_LAUNCH")
	m1_ok=$(count_ok "$dir/mo-hinh-1" $names)
	prune "$dir"

	row "Tiêu chí" "Gửi lần lượt (croc gốc)" "Mô hình 1"
	row "---" "---" "---"
	row "Số lệnh máy gửi phải chạy" "$RECEIVERS" "1"
	row "Số lần máy gửi băm file" "$seq_hash" "$(get "$rep" hash_computed)"
	row "Người cuối bắt đầu nhận sau" "$last_start s" "$m1_wait s"
	row "Cả nhóm nhận xong sau" "$seq_total s" "$m1_total s"
	row "Số bản nhận đúng (SHA-256)" "$seq_ok/$RECEIVERS" "$m1_ok/$RECEIVERS"
	say ""
	check "mô hình 1 chỉ cần 1 lệnh, cả nhóm bắt đầu nhận cùng lúc (người cuối chờ $m1_wait s thay vì $last_start s)" lt "$m1_wait" 3
	check "mô hình 1 băm file 1 lần thay vì $seq_hash lần" eq "$(get "$rep" hash_computed)" 1
	check "mô hình 1 không chậm hơn gửi lần lượt" le "$m1_total" "$seq_total"
	check "mọi bản nhận đều đúng" eq "$seq_ok$m1_ok" "$RECEIVERS$RECEIVERS"
	say ""
	say "Tổng thời gian chỉ chênh phần bắt tay và băm lặp lại, vì nút thắt là upload $LIMIT_TXT của máy gửi: cách nào cũng phải đẩy $RECEIVERS bản. Muốn nhanh hơn hẳn phải giảm số bản máy gửi upload, đó là việc của mô hình 2 (kịch bản 5)."
	say ""
	say "Mỗi lượt gửi lần lượt dùng \`croc group --names Rk --limit $LIMIT\` với một người nhận, tức một phiên croc thường có cùng bộ giới hạn tốc độ. Không dùng \`croc send --throttleUpload\` vì cờ đó cho vọt 1 giây đầu (khoảng 20 MiB) không giới hạn, nên lượt nào cũng được lợi vài giây so với một đường mạng 20 MiB/s thật."
}

# 2. Băm và đọc file một lần cho cả nhóm.
kb2() {
	kb_title 2 "Băm và đọc file một lần cho cả nhóm"
	say "Mô hình 1 gửi cho $RECEIVERS người, giới hạn $LIMIT_TXT. Report của máy gửi đếm số yêu cầu băm, yêu cầu đọc của cả $RECEIVERS phiên, và số lần thực sự chạm đĩa."
	say ""
	local dir="$OUT/kb2" names rep comp reuse reads disk dbytes
	names=$(ids "$RECEIVERS")
	run_group "$dir" "$names" 0 -n "$RECEIVERS" --wait-all --limit "$LIMIT"
	rep="$dir/report.json"
	comp=$(get "$rep" hash_computed)
	reuse=$(get "$rep" hash_reused)
	reads=$(get "$rep" Reads)
	disk=$(get "$rep" DiskReads)
	dbytes=$(get "$rep" DiskBytes)
	local ok
	ok=$(count_ok "$dir" $names)
	prune "$dir"
	row "Tiêu chí" "Nếu mỗi phiên tự làm (croc gốc)" "Mô hình 1 (đo được)"
	row "---" "---" "---"
	row "Số lần băm cả file" "$((comp + reuse))" "$comp (dùng lại $reuse lần)"
	row "Số lượt đọc chạm đĩa" "$reads" "$disk"
	row "Dữ liệu đọc từ đĩa" "$(mib "$((SIZE * RECEIVERS))") MiB" "$(mib "$dbytes") MiB"
	row "Lượt đọc lấy từ cache dùng chung / gộp chung" "-" "$(get "$rep" CacheHits) / $(get "$rep" Coalesced)"
	row "Chỉ số công bằng Jain (1 = chia đều tuyệt đối)" "-" "$(awk -v j="$(get "$rep" jain_fairness)" 'BEGIN { printf "%.3f", j }')"
	row "Số bản nhận đúng" "-" "$ok/$RECEIVERS"
	say ""
	say "Cột trái suy ra từ chính các yêu cầu đo được: $RECEIVERS phiên gửi $((comp + reuse)) yêu cầu băm và $reads yêu cầu đọc (mỗi phiên đọc cả file theo lát 32 KiB). Không dùng chung thì yêu cầu nào cũng phải băm hoặc đọc đĩa thật."
	say ""
	check "băm file đúng 1 lần, dùng lại cho $((RECEIVERS - 1)) người còn lại" eq "$comp/$reuse" "1/$((RECEIVERS - 1))"
	check "file chỉ được đọc từ đĩa khoảng 1 lần (≤ 1,1 lần cỡ file)" le "$dbytes" "$(calc "$SIZE * 1.1")"
	check "số lượt đọc giảm ít nhất $((RECEIVERS - 1)) lần nhờ cache dùng chung" le "$(calc "$disk * ($RECEIVERS - 1)")" "$reads"
	check "chia đều cho $RECEIVERS người (Jain ≥ 0,99)" le 0.99 "$(get "$rep" jain_fairness)"
	check "mọi bản nhận đều đúng" eq "$ok" "$RECEIVERS"
}

# 3. Chia băng thông có trọng số (DRR) và không để phí băng thông.
kb3() {
	kb_title 3 "Chia băng thông theo trọng số (DRR), không để phí"
	say "3 người nhận An, Binh, Chi với trọng số 2, 1, 1; máy gửi giới hạn $LIMIT_TXT: \`croc group --names An,Binh,Chi --weights 2,1,1 --wait-all\`."
	say ""
	local dir="$OUT/kb3" rep L s ta tb tc
	run_group "$dir" "An Binh Chi" 0 --names An,Binh,Chi --weights 2,1,1 --wait-all --limit "$LIMIT"
	rep="$dir/report.json"
	L=$(rate "$LIMIT")
	s=$(get "$rep" started_at)
	ta=$(calc "$(get "$rep" peer.An.completed_at) - $s")
	tb=$(calc "$(get "$rep" peer.Binh.completed_at) - $s")
	tc=$(calc "$(get "$rep" peer.Chi.completed_at) - $s")
	local ok
	ok=$(count_ok "$dir" An Binh Chi)
	prune "$dir"
	row "Người nhận" "Trọng số" "Xong sau (s)" "Lý thuyết (s)" "Tốc độ trung bình"
	row "---" "---" "---" "---" "---"
	row "An" "2" "$ta" "$(calc "2 * $SIZE / $L")" "$(mib "$(get "$rep" peer.An.throughput_bytes_per_s)") MiB/s"
	row "Binh" "1" "$tb" "$(calc "3 * $SIZE / $L")" "$(mib "$(get "$rep" peer.Binh.throughput_bytes_per_s)") MiB/s"
	row "Chi" "1" "$tc" "$(calc "3 * $SIZE / $L")" "$(mib "$(get "$rep" peer.Chi.throughput_bytes_per_s)") MiB/s"
	say ""
	say "Lý thuyết: khi cả 3 cùng nhận, An được 1/2 băng thông, Binh và Chi mỗi người 1/4, nên An xong lúc 2S/L. Sau đó Binh và Chi dùng hết phần của An nên cả nhóm vẫn xong lúc 3S/L, như thể không ai bị giới hạn riêng."
	say ""
	check "An (trọng số 2) xong trước Binh và Chi ít nhất 20%" le "$ta" "$(calc "0.8 * $(minof "$tb" "$tc")")"
	check "không phí băng thông: cả nhóm xong trong khoảng 3S/L + 15%" le "$(maxof "$tb" "$tc")" "$(calc "1.15 * 3 * $SIZE / $L")"
	check "mọi bản nhận đều đúng" eq "$ok" 3
}

# 4. Hẹn giờ: đủ người mới gửi.
kb4() {
	kb_title 4 "Hẹn giờ: đủ người mới bắt đầu gửi"
	say "3 người nhận vào cách nhau 2 giây. Lần A gửi ngay khi có người vào (như croc thường). Lần B dùng \`--wait-all\`: giữ dữ liệu đến khi đủ 3 người."
	say ""
	local dir="$OUT/kb4" a b names="R1 R2 R3"
	note "  lần A: không hẹn giờ..."
	run_group "$dir/khong-hen" "$names" 2 -n 3 --limit "$LIMIT"
	a="$dir/khong-hen/report.json"
	note "  lần B: --wait-all..."
	run_group "$dir/wait-all" "$names" 2 -n 3 --wait-all --limit "$LIMIT"
	b="$dir/wait-all/report.json"
	local sa fa sb fb oka okb
	oka=$(count_ok "$dir/khong-hen" $names)
	okb=$(count_ok "$dir/wait-all" $names)
	prune "$dir"
	sa=$(spread "$a" first_byte_at "$names")
	fa=$(spread "$a" completed_at "$names")
	sb=$(spread "$b" first_byte_at "$names")
	fb=$(spread "$b" completed_at "$names")
	row "Tiêu chí" "A: không hẹn giờ" "B: --wait-all"
	row "---" "---" "---"
	row "Chênh lệch lúc bắt đầu nhận" "$sa s" "$sb s"
	row "Chênh lệch lúc nhận xong" "$fa s" "$fb s"
	row "Số bản nhận đúng" "$oka/3" "$okb/3"
	say ""
	check "có hẹn giờ thì 3 người bắt đầu cùng lúc (lệch dưới 0,5 s)" lt "$sb" 0.5
	check "có hẹn giờ thì 3 người xong gần như cùng lúc (lệch dưới 1 s)" lt "$fb" 1
	check "không hẹn giờ thì người vào trước được gửi trước (lệch từ 3 s)" le 3 "$sa"
}

# spread <report> <khoá thời điểm> <tên...> : max - min của thời điểm đó giữa các máy nhận.
spread() {
	local rep=$1 key=$2 id vals=""
	for id in $3; do vals="$vals $(get "$rep" "peer.$id.$key")"; done
	echo "$vals" | awk '{ mn = $1; mx = $1; for (i = 2; i <= NF; i++) { if ($i < mn) mn = $i; if ($i > mx) mx = $i } printf "%.2f", mx - mn }'
}

# 5. Mô hình 2 giảm số bản máy gửi phải upload và rút ngắn thời gian.
kb5() {
	kb_title 5 "Mô hình 2: máy gửi upload ít bản hơn, nhóm xong sớm hơn"
	say "$RECEIVERS người nhận, máy gửi giới hạn $LIMIT_TXT. Máy nhận có upload thoải mái, hoặc chỉ $SLOW_TXT (\`croc join --upload-limit $SLOW\`). Thời gian tính từ lúc bắt đầu gửi đến khi người cuối xong."
	say ""
	local dir="$OUT/kb5" names m1 t rep
	names=$(ids "$RECEIVERS")
	note "  mô hình 1..."
	run_group "$dir/mo-hinh-1" "$names" 0 -n "$RECEIVERS" --wait-all --limit "$LIMIT"
	rep="$dir/mo-hinh-1/report.json"
	m1=$(m1_finish "$rep" "$names")
	local m1_copies
	m1_copies=$(calc "$(get "$rep" sent_bytes) / $SIZE")
	KB5_OK=$(count_ok "$dir/mo-hinh-1" $names)
	KB5_RUNS=1
	prune "$dir"
	for t in tree chain hybrid; do
		note "  mô hình 2, $t..."
		run_peer "$dir/$t-nhanh" "$RECEIVERS" 0 --topology "$t"
		run_peer "$dir/$t-cham" "$RECEIVERS" "$SLOW" --topology "$t"
		eval "T_${t}_fast=\$(m2_finish \"$dir/$t-nhanh/report.json\")"
		eval "T_${t}_slow=\$(m2_finish \"$dir/$t-cham/report.json\")"
		eval "C_${t}_fast=\$(calc \"\$(get \"$dir/$t-nhanh/report.json\" sender_copies)+0\")"
		eval "C_${t}_slow=\$(calc \"\$(get \"$dir/$t-cham/report.json\" sender_copies)+0\")"
		KB5_OK=$((KB5_OK + $(count_ok "$dir/$t-nhanh" $names) + $(count_ok "$dir/$t-cham" $names)))
		KB5_RUNS=$((KB5_RUNS + 2))
		prune "$dir"
	done
	row "Cách gửi" "Máy nhận upload thoải mái" "Máy nhận upload $SLOW_TXT" "Số bản máy gửi upload"
	row "---" "---" "---" "---"
	row "Mô hình 1 (croc group)" "$m1 s" "$m1 s" "$m1_copies"
	row "Mô hình 2, cây k=2 (tree)" "$T_tree_fast s" "$T_tree_slow s" "$C_tree_fast / $C_tree_slow"
	row "Mô hình 2, chuỗi (chain)" "$T_chain_fast s" "$T_chain_slow s" "$C_chain_fast / $C_chain_slow"
	row "Mô hình 2, hybrid k=2" "$T_hybrid_fast s" "$T_hybrid_slow s" "$C_hybrid_fast / $C_hybrid_slow"
	say ""
	say "Cột cuối ghi số bản máy gửi upload ở hai điều kiện (thoải mái / $SLOW_TXT). Mô hình 1 luôn phải upload $RECEIVERS bản."
	say ""
	check "cây k=2 chỉ cần máy gửi upload khoảng 2 bản (≤ 2,2)" le "$C_tree_fast" 2.2
	check "chuỗi chỉ cần máy gửi upload khoảng 1 bản (≤ 1,2)" le "$C_chain_fast" 1.2
	check "máy nhận upload thoải mái: cả 3 kiểu của mô hình 2 xong trước mô hình 1" lt "$(maxof "$T_tree_fast" "$T_chain_fast" "$T_hybrid_fast")" "$m1"
	check "máy nhận upload yếu: hybrid vẫn xong trước mô hình 1 và trước cây thường" lt "$T_hybrid_slow" "$(minof "$m1" "$T_tree_slow")"
	check "mọi bản nhận đều đúng ($KB5_OK/$((KB5_RUNS * RECEIVERS)))" eq "$KB5_OK" "$((KB5_RUNS * RECEIVERS))"
}

# 6. Một máy giữa cây rớt rồi chạy lại.
kb6() {
	kb_title 6 "Mô hình 2: một máy giữa cây rớt rồi chạy lại"
	local kids="R3"
	[ "$RECEIVERS" -ge 4 ] && kids="R3, R4"
	say "Cây k=2 với $RECEIVERS người, máy nhận upload $SLOW_TXT. R1 (đang chuyển tiếp cho $kids) bị tắt khi đã nhận khoảng 1/4 file, 3 giây sau chạy lại đúng lệnh cũ."
	say ""
	local dir="$OUT/kb6" names id code pids="" sp r1 rep
	names=$(ids "$RECEIVERS")
	rm -rf "$dir"
	mkdir -p "$dir"
	"$CROC" --relay "$RELAY" group --peer-assist -n "$RECEIVERS" --wait-all --limit "$LIMIT" --topology tree --report "$dir/report.json" --interval 1s "$FILE" >"$dir/sender.log" 2>&1 &
	sp=$!
	track $sp
	for id in $names; do
		wait_line "$dir/sender.log" "^  $id " 20 || break
		code=$(code_of "$dir/sender.log" "$id")
		"$CROC" --relay "$RELAY" join --out "$dir/$id" --upload-limit "$SLOW" --interval 200ms "$code" >"$dir/$id.log" 2>&1 &
		track $!
		if [ "$id" = R1 ]; then r1=$!; else pids="$pids $!"; fi
	done
	wait_line "$dir/sender.log" "START:" 30
	# chờ R1 nhận được khoảng 1/4 file (dòng tiến độ dạng "[12:00:01] 27% (62/229 chunks)")
	local i=0
	while [ $i -lt 600 ]; do
		if awk '{ for (f = 1; f <= NF; f++) if ($f ~ /^[0-9]+%$/ && $f + 0 >= 25) found = 1 } END { exit !found }' "$dir/R1.log" 2>/dev/null; then break; fi
		sleep 0.1
		i=$((i + 1))
	done
	note "  tắt R1..."
	kill "$r1" 2>/dev/null
	wait "$r1" 2>/dev/null
	sleep 3
	note "  chạy lại R1..."
	code=$(code_of "$dir/sender.log" R1)
	"$CROC" --relay "$RELAY" join --out "$dir/R1" --upload-limit "$SLOW" --interval 1s "$code" >"$dir/R1-chay-lai.log" 2>&1 &
	track $!
	wait_all "$RUN_TIMEOUT" $sp $pids $!
	rep="$dir/report.json"
	flat "$rep"
	local resumed reparents done_n ok
	resumed=$(sed -n 's/.*(\([0-9]*\) already on disk, resuming).*/\1/p' "$dir/R1-chay-lai.log" | head -1)
	resumed=${resumed:-0}
	reparents=$(get "$rep" reparents)
	done_n=$(get "$rep" completed)
	ok=$(count_ok "$dir" $names)
	prune "$dir"
	row "Tiêu chí" "Kết quả"
	row "---" "---"
	row "Số máy hoàn tất" "$done_n/$RECEIVERS"
	row "Số lần tracker chuyển máy con sang cha mới" "$reparents"
	row "Chunk R1 dùng lại khi chạy lại" "$resumed/$(get "$rep" chunks)"
	local parents="R3: $(get "$rep" peer.R3.parent)"
	[ "$RECEIVERS" -ge 4 ] && parents="$parents, R4: $(get "$rep" peer.R4.parent)"
	row "Cha lúc cuối của máy con của R1" "$parents"
	row "Số bản nhận đúng" "$ok/$RECEIVERS"
	say ""
	check "cả $RECEIVERS máy hoàn tất dù R1 bị tắt giữa chừng" eq "$done_n" "$RECEIVERS"
	check "các máy con của R1 được chuyển sang cha khác" le 1 "${reparents:-0}"
	check "R1 chạy lại dùng lại phần đã tải, không tải lại từ đầu" lt 0 "$resumed"
	check "mọi bản nhận đều đúng" eq "$ok" "$RECEIVERS"
}

# 7. Một máy chuyển tiếp cố tình sửa dữ liệu.
kb7() {
	kb_title 7 "Mô hình 2: máy chuyển tiếp sửa dữ liệu bị phát hiện"
	say "Cây k=2 với $RECEIVERS người, máy gửi chỉ nuôi R1 (\`--seed-fanout 1\`), nên mọi dữ liệu ban đầu đi qua R1. R1 chạy với cờ ẩn \`--demo-corrupt\`: lật 1 byte trong mọi chunk nó chuyển tiếp."
	say ""
	local dir="$OUT/kb7" names id code pids="" sp rep bad=0 b
	names=$(ids "$RECEIVERS")
	rm -rf "$dir"
	mkdir -p "$dir"
	"$CROC" --relay "$RELAY" group --peer-assist -n "$RECEIVERS" --wait-all --limit "$LIMIT" --topology tree --seed-fanout 1 --report "$dir/report.json" --interval 1s "$FILE" >"$dir/sender.log" 2>&1 &
	sp=$!
	track $sp
	for id in $names; do
		wait_line "$dir/sender.log" "^  $id " 20 || break
		code=$(code_of "$dir/sender.log" "$id")
		local extra=""
		[ "$id" = R1 ] && extra="--demo-corrupt"
		"$CROC" --relay "$RELAY" join --out "$dir/$id" --interval 1s $extra "$code" >"$dir/$id.log" 2>&1 &
		pids="$pids $!"
		track $!
	done
	wait_all "$RUN_TIMEOUT" $sp $pids
	rep="$dir/report.json"
	flat "$rep"
	row "Máy nhận" "Cha lúc cuối" "Chunk sai đã chặn" "File đúng"
	row "---" "---" "---" "---"
	for id in $names; do
		b=$(get "$rep" "peer.$id.bad_chunks")
		bad=$((bad + ${b:-0}))
		row "$id" "$(get "$rep" "peer.$id.parent")" "${b:-0}" "$([ "$(count_ok "$dir" "$id")" = 1 ] && echo có || echo KHÔNG)"
	done
	say ""
	say "Số lần đổi cha: $(get "$rep" reparents). Trích log: cây lúc đầu và sau khi đổi (máy gửi), lúc máy con cắt link với R1 (máy nhận):"
	say ""
	say '```'
	{
		grep "tree:" "$dir/sender.log"
		for id in $names; do
			grep "bad chunks)" "$dir/$id.log" | sed "s/^/$id /"
		done
	} | head -16 | while IFS= read -r line; do say "$line"; done
	say '```'
	say ""
	check "chunk bị sửa bị phát hiện và bỏ đi ($bad chunk)" le 1 "$bad"
	check "máy con của R1 được chuyển sang cha khác" le 1 "$(get "$rep" reparents)"
	check "mọi bản nhận đều đúng, kể cả của R1" eq "$(count_ok "$dir" $names)" "$RECEIVERS"
	prune "$dir"
}

# ----------------------------------------------------------------------------

list() {
	cat <<'EOF'
1  Gửi cho cả nhóm: croc gốc gửi lần lượt so với mô hình 1
2  Băm và đọc file một lần cho cả nhóm (mô hình 1)
3  Chia băng thông theo trọng số DRR, không để phí (mô hình 1)
4  Hẹn giờ: đủ người mới bắt đầu gửi
5  Mô hình 2: máy gửi upload ít bản hơn, nhóm xong sớm hơn
6  Mô hình 2: một máy giữa cây rớt rồi chạy lại
7  Mô hình 2: máy chuyển tiếp sửa dữ liệu bị phát hiện
EOF
}

main() {
	local sel="$*" k
	case $sel in
	list | -h | --help)
		list
		exit 0
		;;
	"" | all) sel="1 2 3 4 5 6 7" ;;
	esac
	for k in $sel; do
		case $k in
		[1-7]) ;;
		*) die "không có kịch bản '$k' (chạy: bash $0 list)" ;;
		esac
	done
	mkdir -p "$OUT"
	find_croc
	: >"$OUT/ket-qua.md"
	say "# Kết quả chạy kịch bản test croc-multi"
	say ""
	say "Ngày chạy: $(date '+%Y-%m-%d %H:%M') · croc: $("$CROC" --version 2>/dev/null | head -1) · file thử $(mib "$SIZE") MiB · máy gửi giới hạn $LIMIT_TXT · relay cục bộ $RELAY"
	make_file
	start_relay
	note "Relay cục bộ đã chạy ở $RELAY. Kết quả ghi vào $OUT/ket-qua.md"
	for k in $sel; do
		"kb$k"
	done
	say ""
	say "## Tổng kết"
	say ""
	say "$PASSED mục ĐẠT, $FAILED mục CHƯA ĐẠT. Log và report JSON của từng lượt nằm trong thư mục $OUT/."
	[ $FAILED -eq 0 ]
}

main "$@"
