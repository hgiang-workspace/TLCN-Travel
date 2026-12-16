# Phân công Fedora hiện tại

Cấu hình `configs/osm/images.yaml` hiện đặt input_csv thành
`artifacts/osm-images-kaggle/input/batches/batch_0.csv`.
Vì vậy lệnh --all mặc định chỉ đọc 2.000 điểm của batch 0, không truy vấn lại
toàn bộ Trino. --input-csv trên CLI vẫn có thể ghi đè khi chủ động đổi batch.

`skip_failed_on_resume=true` khiến các ID có trạng thái failed được bỏ qua
khi chạy tiếp bình thường, kể cả lỗi thiếu hoặc không xác minh được dữ liệu.
Các ID no_images và partial đã exhausted cũng không được chạy lại.
Không đổi failed thành no_images vì nguyên nhân lỗi và lịch sử cần được giữ.
`--retry-failed` là lựa chọn chủ động để thử lại failed hoặc partial do lỗi.
Không tự chuyển lỗi tên cũ về pending khi chế độ bỏ qua failed đang bật.

Giữ nguyên output/attraction_images và toàn bộ ảnh, metadata, checkpoint cũ,
kể cả ảnh của batch khác. Summary và thanh tiến độ của lượt mới chỉ tính
các ID trong batch 0. Máy khác nên chạy batch 1–4, không chạy trùng batch 0.

```bash
.venv/bin/python -u scripts/osm/collect_images.py --all --confirmed-permission
```

Lệnh chỉ rõ CSV cho cùng phần việc.

```bash
.venv/bin/python -u scripts/osm/collect_images.py \
  --all --confirmed-permission \
  --input-csv artifacts/osm-images-kaggle/input/batches/batch_0.csv
```

Các hướng dẫn nguồn Trino và chạy toàn tập bên dưới là luồng trước khi phân
công. Chúng chỉ áp dụng nếu chủ động bỏ input_csv khỏi cấu hình.

---

# Pipeline chính thức thu thập ảnh attraction trên Google Maps

Luồng chính thức tái sử dụng `source_places`, `Network`, `encode_jpeg` và
quy trình Maps Search → Xem ảnh → Googleusercontent đã kiểm thử.
`--all` đọc toàn bộ đầu vào hợp lệ, không áp dụng `places_limit` của CLI thử
nghiệm. Endpoint duy nhất là `maps_homepage` với query đúng tên cộng tỉnh.
Không có truy vấn mở rộng hoặc fallback theo từ khóa khác.

## Phạm vi đầu vào và chất lượng

Trino cung cấp `travel.silver_v2.osm_place`, category `attraction`, tên gốc và
quan hệ tỉnh `assigned` hiện có. Các snapshot nguồn được lấy từ release OSM
hiện tại. `input_snapshot.json` lưu phiên bản và số liệu của lượt chạy.
Lượt khởi chạy chính thức đọc 23.341 attraction, 13.135 điểm đủ đầu vào và
10.206 điểm bị loại. Các trường thiếu tên (9.851) và thiếu tỉnh (801) có thể
chồng lấn. `failed_places.jsonl` ghi từng nguyên nhân.

Tên panel Google không bắt buộc khớp tên OSM. Tên khác nhau chỉ ghi warning
và tiếp tục thu thập ảnh. Không dùng fuzzy matching hoặc embedding similarity.
Metadata giữ place_name của OSM và google_place_name của panel Google để
kiểm tra, đối sánh sau này. Ảnh cũ chưa ghi tên Google được giữ null ở trường
mới, không tự điền bằng tên OSM. Khi có tọa độ Google và OSM,
kiểm tra khoảng cách địa lý theo Haversine, giới hạn cấu hình hiện tại
`place_match_max_distance_km=10`. Với địa điểm dạng vùng lớn, đại diện OSM
có thể xa marker Google nên quy tắc này có thể loại nhầm và cần xem log.
Nếu không có cặp tọa độ để đối chiếu thì yêu cầu tên tỉnh trong panel.
Không suy tên hoặc tỉnh từ nguồn khác và không cập nhật Geographic Assignment.

Ảnh ưu tiên lấy từ viewer của địa điểm đã xác nhận, tiếp đến các ảnh được
panel địa điểm công khai. Chỉ dùng điều khiển Next photo khi UI cung cấp.
Không gọi API nội bộ để bổ sung ảnh. URL cùng định danh ảnh khác biến thể
kích thước được coi là trùng. Byte JPEG giống nhau trong cùng điểm cũng
được bỏ qua, không dùng SHA256.

Chỉ loại được logo/icon/avatar theo metadata, URL và kích thước. Không có
bộ phân loại nội dung ảnh nên chưa thể bảo đảm mọi ảnh đều trực tiếp thể hiện
địa điểm. Tên tác giả được lưu khi viewer hiển thị, còn thiếu để null.
Giấy phép được ghi `user_confirmed` theo xác nhận quyền cho phạm vi này.
Không tự gán Creative Commons hoặc tuyên bố đã xác minh độc lập quyền sở hữu.

Đầu ra JPEG rộng tối đa 700 px, giữ tỷ lệ, quality 75, optimize. Không upscale
hoặc crop trong xử lý local. URL Googleusercontent yêu cầu chiều rộng phù hợp
ngay tại nguồn. Giới hạn tải 30 MiB, không lưu ảnh gốc hoặc thumbnail riêng.
Xử lý lần lượt từng ảnh để giới hạn RAM, JPEG draft decoding hỗ trợ nguồn lớn.

## Cấu trúc local

```text
output/attraction_images/
  images/{place_id}/image_001.jpg
  images/{place_id}/image_002.jpg
  images/{place_id}/image_003.jpg
  metadata.jsonl
  checkpoint.jsonl
  failed_places.jsonl
  crawling.log
  summary.json
  input_snapshot.json
  crawler.pid
  crawler.lock
```

Metadata có các trường nghiệp vụ yêu cầu và kích thước, số byte, slot,
image_key phục vụ kiểm tra và resume. Tên file dùng slot cố định theo place_id.
Metadata được append và fsync ngay sau mỗi ảnh. Checkpoint ghi cả intent trước
khi rename ảnh. Nếu process chết giữa rename và metadata, intent cho phép
khôi phục bản ghi tương ứng. File `.part` chưa commit được tải lại khi resume.
JSONL có dòng cuối bị xé khi dừng đột ngột được cắt đến dòng hoàn chỉnh cuối.
Lỗi JSON ở giữa journal sẽ dừng có báo lỗi, không âm thầm bỏ mất dữ liệu.

Khi khởi động, đối chiếu metadata, số byte, định dạng, kích thước và Pillow
verify với ảnh trên đĩa. File mất/lỗi được đưa lại vào pending để tải phần
còn thiếu. Checkpoint được compact định kỳ bằng atomic rename. Filelock ngăn
hai process cùng ghi một output. Ảnh hợp lệ đã lưu không bị tải lại khi resume.

Các trạng thái gồm pending, processing, completed (đủ 3), partial (có ảnh,
chưa đủ 3), no_images và failed. `partial` có `exhausted=true` nghĩa là hết
ứng viên hợp lệ đã tìm thấy, được bỏ qua khi resume. Partial do lỗi hoặc
processing bị gián đoạn tiếp tục từ phần ảnh thiếu. `--retry-failed` chọn
failed và partial do lỗi, giữ ảnh hợp lệ và ứng viên đã lưu. Đối tượng không xác minh được vị trí được ghi failed để kiểm tra.
Tên khác nhau không tạo lỗi place_name_mismatch. Khi khởi động, các checkpoint
failed cũ vì lỗi này được chuyển sang pending, giữ nguyên ảnh hợp lệ và log
lịch sử. Thanh tiến độ đếm các trạng thái đã xử lý thực tế, không tính các
pending/processing không được chọn vào số đã hoàn thành khi retry-failed.

## Khởi chạy toàn bộ và resume

Từ thư mục gốc, với lakehouse và Trino hiện tại đang chạy. Connection lấy qua
ApiSettings như các CLI OSM đã có. Không ghi credentials vào YAML.

```bash
.venv/bin/python scripts/osm/collect_images.py --all --confirmed-permission
```

Cùng lệnh trên tự resume. Không xóa checkpoint để chạy lại.
Không cần cờ giới hạn địa điểm. Configuration tại `configs/osm/images.yaml`.
Chromium dùng biến OSM_IMAGES_BROWSER_EXECUTABLE hoặc binary chromium-browser
hiện có, giữ một context trong run và khởi tạo lại định kỳ để thu hồi RAM.
Các lần chờ trạng thái UI dùng điều kiện DOM/URL, khoảng chờ rate-limit vẫn
theo cấu hình request_interval_seconds. Browser context không tự vượt consent.

## Chạy nền Fedora

Lượt chính thức được khởi chạy bằng transient systemd user unit `attraction-images`.
Từ root repository, có thể khởi chạy hoặc resume bằng cùng lệnh sau khi unit
trước đã dừng. Không tự restart sau CAPTCHA/403/429.

```bash
systemd-run --user --unit=attraction-images --collect \
  --property=KillSignal=SIGINT --property=TimeoutStopSec=120s \
  --property=Restart=no --setenv=PYTHONUNBUFFERED=1 \
  --working-directory="$PWD" \
  "$PWD/.venv/bin/python" scripts/osm/collect_images.py \
  --all --confirmed-permission
```

Dịch vụ độc lập với terminal. Khi đăng xuất toàn bộ phiên người dùng, việc
user service còn chạy phụ thuộc cấu hình linger của Fedora. Kiểm tra bằng
`loginctl show-user "$USER" --property=Linger`. Không thay cấu hình hệ thống
hoặc bật linger tự động trong task này.

Có thể dùng nohup khi không dùng systemd user.

```bash
mkdir -p output/attraction_images
nohup setsid .venv/bin/python -u scripts/osm/collect_images.py \
  --all --confirmed-permission \
  >output/attraction_images/runner.log 2>&1 </dev/null &
```

Tqdm hiển thị tổng/đã xử lý, elapsed, ETA và các số have, images, failed, MB.
Trong systemd, xem tiến độ qua journal. Summary JSON có trạng thái và số liệu
được cập nhật sau mỗi ảnh và địa điểm, không chỉ khi kết thúc.

```bash
systemctl --user status attraction-images.service
journalctl --user -u attraction-images.service -f
# Nhật ký nghiệp vụ
tail -f output/attraction_images/crawling.log
# Snapshot tiến độ hiện tại
cat output/attraction_images/summary.json
```

Dừng an toàn bằng một trong hai cách sau, hoặc Ctrl+C khi chạy foreground.

```bash
systemctl --user stop attraction-images.service
kill -INT "$(cat output/attraction_images/crawler.pid)"
```

SIGINT/SIGTERM đánh dấu yêu cầu dừng. Crawler hoàn tất thao tác commit ảnh
đang thực hiện rồi giữ checkpoint, không bắt đầu địa điểm mới. Yêu cầu HTTP
đang chờ cần hết timeout/retry trước khi dừng được xử lý. Không dùng kill -9
nếu không cần thiết. `summary.status=paused_operator` là dừng bởi người vận hành.
`paused_access` là CAPTCHA, consent hoặc HTTP 401/403/429. Không tự đổi IP,
stealth, vượt CAPTCHA hay restart tự động sau trạng thái này.

Chạy lại các địa điểm thất bại, bằng foreground hoặc thay --all bằng
--retry-failed trong lệnh systemd-run ở trên.

```bash
.venv/bin/python scripts/osm/collect_images.py \
  --retry-failed --confirmed-permission
```

Một lượt có trạng thái completed nghĩa là đã xử lý hết danh sách chờ của
lượt đó. Nó không có nghĩa mọi địa điểm đều có ba ảnh. Kiểm tra các trạng thái
completed/partial/no_images/failed trong summary để biết kết quả thực tế.
Các số liệu processed và ảnh là lũy kế kho local, elapsed là của run hiện tại.
ETA dựa trên tốc độ xử lý của run và có thể thay đổi theo mạng và dữ liệu.

---

# Ghi chú luồng thử nghiệm trước đây

Phần dưới giữ lại hướng dẫn của các lượt thử trước. Vận hành chính thức dùng
`--all` và Maps Search như phần trên, không dùng Google Images Search.

# Thu thập ảnh OSM qua trình duyệt

Luồng hiện tại dùng một session Chromium qua Playwright. Với mỗi địa điểm,
nhập `place_name + " " + province_name` vào Google Search, mở tab Hình ảnh,
xét đúng ba kết quả đầu theo thứ tự mặc định. Không mở rộng truy vấn,
không lấy kết quả thứ tư để bù kết quả bị loại. Số vị trí cần xét có thể
thay đổi bằng `images_per_place`.

Lưu JPEG với chiều rộng tối đa 700 px, quality 75, giữ tỷ lệ và không phóng to.
Chỉ xử lý ảnh khi xác minh được URL, quyền sử dụng, chất lượng và metadata
liên quan đến địa điểm. Vì vậy số ảnh tải thành công có thể ít hơn ba.
Không còn yêu cầu Google Custom Search API key hoặc Search Engine ID.

## Đầu vào và output

Schema thực tế có `travel.silver_v2.osm_place`, không có
`travel.gold_v2.osm_place`. Lọc kết quả phân loại hiện có `category='attraction'`.
Tên ưu tiên `name_vi`, `name`, `name_en`. Tỉnh lấy từ các quan hệ `assigned`
trong `travel.gold_v2.osm_place_destination`, đối chiếu danh mục province
đang hiệu lực, loại đối tượng thiếu tên hoặc tỉnh và xung đột tỉnh.
Tái sử dụng snapshot do `release` của API OSM cung cấp.

`place_id` local là `node_<id>`, `way_<id>` hoặc `relation_<id>`.
Không thay schema hay chạy lại các pipeline Iceberg. Quy ước địa giới của
hệ thống vẫn theo danh mục 63 tỉnh, xem [GEOGRAPHY.md](GEOGRAPHY.md).

Mặc định output ở `data/osm-images-browser/`, tách checkpoint của luồng API cũ.

```text
data/osm-images-browser/
  sample.jsonl
  skipped_inputs.jsonl
  checkpoint.json
  metadata.jsonl
  report.json
  crawler.lock
  node_123/
    <image_id>.jpg
    <image_id>.license.json
```

Metadata có `image_id`, `place_id`, `place_name`, `province_name`,
`search_query`, `source`, `source_url`, `image_url`, `local_path`, `license`,
`collected_at`. `local_path` tính từ thư mục output.
Report lưu số điểm, ảnh, byte, tỷ lệ, thời gian, lỗi và snapshot nguồn.
Khi chưa hoàn tất tìm kiếm điểm nào, tỷ lệ và thời gian trung bình là `null`.
`skipped_inputs.jsonl` ghi từng đối tượng thiếu đầu vào hợp lệ.

## Cài đặt và chạy

Môi trường đã có Pillow, tqdm, httpx, Trino và PyYAML.
Lượt đổi logic đã cài Playwright 1.66.0 và greenlet 3.5.6 vào `.venv`.
Dependency Playwright cũng đã có trong `ingestion/requirements.txt` của repo.
Dùng Chromium có sẵn hoặc cài bản Playwright quản lý.

```bash
uv sync --dev
uv pip install --python .venv/bin/python playwright pillow tqdm
# Chỉ cần khi chưa có Chromium sẵn trên máy.
.venv/bin/python -m playwright install chromium
```

CLI đọc connection settings Trino qua `ApiSettings` hiện có, từ các biến
`TRINO_HOST`, `TRINO_PORT`, `TRINO_USER`, `TRINO_CATALOG`, `TRINO_SCHEMA`,
`TRINO_HTTP_SCHEME`, `TRINO_REQUEST_TIMEOUT_SECONDS`. Có thể nạp `.env` của
repository trước khi chạy. Không ghi credentials vào configuration.

```bash
set -a
source .env
set +a

# Cấu hình User-Agent có thông tin liên hệ thực tế của người vận hành.
export OSM_IMAGES_USER_AGENT='travel-osm-images/0.1 (mailto:YOUR_CONTACT)'
# Nếu dùng Chromium có sẵn, cung cấp đường dẫn thực tế qua biến này.
export OSM_IMAGES_BROWSER_EXECUTABLE="$(command -v chromium-browser)"

# Chỉ thống kê Trino và chuẩn bị mẫu.
.venv/bin/python scripts/osm/collect_images.py --prepare-only --places-limit 50

# Chạy hoặc tiếp tục từ checkpoint.
.venv/bin/python scripts/osm/collect_images.py --places-limit 50 --images-per-place 3
```

Không dùng giá trị `YOUR_CONTACT` nguyên mẫu trong vận hành.
Nếu dùng Chromium do Playwright quản lý, bỏ biến executable.
Số điểm, số ảnh, interval, timeout, retry, backoff, headless và DOM selectors
nằm trong [images.yaml](../../configs/osm/images.yaml). Một context dùng chung
trong mỗi lượt chạy. Browser session đóng khi kết thúc. Checkpoint local được
giữ qua các lượt chạy. Không cấu hình stealth hoặc thay đổi IP.

Chỉ retry lỗi tải tạm thời với exponential backoff. Browser search bị lỗi
sẽ dừng để kiểm tra, tránh âm thầm gửi lại truy vấn. Những kết quả thành công
được giữ trong checkpoint, tiếp tục tải từ cùng danh sách. Các trạng thái
`success`, `partial`, `no_images` được bỏ qua khi chạy lại cùng số ảnh.
File ảnh mất có thể tải lại từ URL đã có. Khi kết quả một truy vấn cũ không
xác định do process chết, trạng thái `search_inflight` yêu cầu kiểm tra thủ công.
Filelock ngăn hai process ghi cùng thư mục.

## Quyền truy cập và kết quả chạy thật

Crawler kiểm tra robots.txt trước khi mở Search và trước khi tải ảnh từ
host nguồn. Hiện [Google robots.txt](https://www.google.com/robots.txt)
khai báo `Disallow: /search`. Lượt thử ngày 14/12/2026 nhận robots.txt HTTP 200
và dừng với blocker `Google Search automation unavailable: robots_disallow`.
Chưa thực hiện tìm kiếm hoặc tải ảnh Google trong lượt thử đó.
Không có tùy chọn bỏ qua quy tắc này.

Ngoài ra crawler dừng khi phát hiện CAPTCHA, trang consent hoặc HTTP
401/403/429. Chuyển sang Playwright không chứng minh được rằng Google cho phép
crawler. Đây là blocker đối với yêu cầu truy cập tự động được phép.

Lượt thử đọc được 23.341 attraction, có 13.135 điểm đủ tên và tỉnh hợp lệ.
Mẫu thử lần này là 1 điểm để kiểm tra điều kiện truy cập. Số điểm hoàn tất
và số ảnh tải đều bằng 0. Xem `data/osm-images-browser/report.json`.
Mẫu 50 điểm ở 50 tỉnh và 34 subcategory đã chuẩn bị trong lượt trước vẫn ở
`data/osm-images/sample.jsonl`.

Smoke test với Chromium và các trang mô phỏng đã kiểm tra điền truy vấn,
submit Google Search, bấm tab Hình ảnh, lấy ba vị trí đầu trong năm kết quả,
URL ảnh gốc, tái sử dụng context và dừng khi bị từ chối. Kiểm tra này không
xác nhận selector đang khớp DOM Google thật. DOM có thể thay đổi, các selector
được cấu hình để điều chỉnh khi có môi trường truy cập được phép.

## Kiểm tra ảnh và giấy phép

Kiểm tra HTTP status, Content-Type, giới hạn tải 30 MiB và Pillow.
Đầu ra JPEG được giới hạn chiều rộng 700 px, giữ tỷ lệ ảnh, không phóng to,
quality 75 và optimize. Hai cấu hình max_width và jpeg_quality có thể đổi trong
YAML. JPEG draft decoding giảm RAM khi nguồn lớn. Không dùng SHA256, captioning
hoặc embedding. Metadata lưu dung lượng và kích thước đầu vào cùng đầu ra.
Khi đổi cấu hình xử lý, checkpoint xét lại URL ứng viên đã lưu để cập nhật ảnh.

Giữ yêu cầu quyền tải và tái sử dụng trong phạm vi gốc. Với ảnh Commons xuất
hiện trong ba kết quả Google, xác minh đúng URL bằng imageinfo/extmetadata,
kiểm tra LicenseUrl thuộc CC BY, CC BY-SA, CC0 hoặc Public Domain Mark.
Lưu metadata tác giả và attribution trong `.license.json` cạnh ảnh.
Không tìm bổ sung trên Commons. Với nguồn khác, có thể cung cấp
`license_evidence` JSONL đã được xác minh cho từng URL ảnh.

```json
{"image_url":"https://example.org/original.jpg","source_url":"https://example.org/place","license":"license URL or written permission reference","download_allowed":true,"reuse_allowed":true,"relevant":true,"not_logo":true,"reviewer":"person who verified the evidence"}
```

Ảnh chưa xác minh giấy phép bị loại. Bộ lọc dựa vào tên trong title/snippet/URL,
loại từ logo, icon, banner, poster và mặc định yêu cầu cạnh ngắn ít nhất
300 pixel. Điều này chưa xác nhận nội dung ảnh đúng địa điểm. Cần kiểm tra
trực quan trước khi đưa lên ứng dụng. Xem
[hướng dẫn kiểm tra giấy phép của Google](https://support.google.com/websearch/answer/29508?hl=en).
Hiện chưa hỗ trợ tải qua redirect ảnh và tự xác minh giấy phép mọi website.

## Tải lại mẫu Google Maps đã được xác nhận quyền

Dùng lại report Photo Viewer, 5 định danh, tên và tỉnh của lượt thử trước.
CLI đối chiếu đầu vào với các attraction đủ điều kiện hiện có trong Trino.
Mỗi điểm trong report cung cấp một ảnh đã chọn, không tìm kiếm ảnh mới.
Với các URL Googleusercontent trong report, yêu cầu biến thể rộng tối đa
700 px ngay từ máy chủ để giảm băng thông, sau đó nén JPEG quality 75 local.
Kích thước original_width và original_height trong metadata là của response
được tải, không khẳng định là kích thước file upload gốc.

```bash
.venv/bin/python scripts/osm/collect_images.py \
  --viewer-report data/osm-maps-photo-viewer/report.json \
  --confirmed-permission --places-limit 5 --images-per-place 1 \
  --output-dir data/osm-maps-download-trial-jpeg700
```

Dùng User-Agent đã cấu hình theo hướng dẫn ở trên. Cờ confirmed-permission ghi
nhận quyền do người vận hành xác nhận cho các ảnh trong report được chọn,
không gán Creative Commons. Lượt thử này dùng xác nhận của người dùng trong
phiên làm việc hiện tại. Không thay đổi schema hoặc pipeline Lakehouse.

Thư mục output mới giữ riêng kết quả của cấu hình 700 px. Chạy lại cùng lệnh
sẽ bỏ qua các ảnh đã hoàn tất theo checkpoint. Nếu dùng lại thư mục cũ với
max_width hoặc quality khác, crawler xử lý lại các ứng viên đã có.
Nguồn nào không hỗ trợ yêu cầu kích thước từ máy chủ vẫn được giới hạn
dung lượng tải theo max_image_bytes và xử lý chiều rộng khi ghi JPEG.

## Trạng thái lượt chính thức đầu tiên

Ngày 15/12/2026, lượt chạy không giới hạn đã khởi động dưới
`attraction-images.service`. Sau khoảng 121 giây, Google trả HTTP 403 và crawler
dừng ở `paused_access`. Đã hoàn tất 13 địa điểm gồm 5 partial có ảnh,
1 no_images và 7 failed do không khớp tên. Một processing được giữ để resume.
5 ảnh JPEG đã commit chiếm 440.989 byte, đều rộng 700 px và quality 75.
13.121 điểm còn pending. Không tự restart sau HTTP 403.

Đây là lượt chạy chính thức trên toàn tập 13.135 điểm hợp lệ, không phải mẫu
hoặc giới hạn 13 điểm. Chưa hoàn thành kho ảnh toàn bộ do nguồn từ chối truy
cập. Chỉ resume khi truy cập hợp lệ được khôi phục. Không đổi IP, stealth
hoặc lặp lại request để vượt tình trạng từ chối này.
