# Triển khai crawler ảnh attraction trên Kaggle CPU

Bộ triển khai dùng lại logic của `scripts/osm/collect_images.py` và các hàm
Network, MapsPhotos, Store, encode_jpeg hiện tại. Notebook nhúng phiên bản
runtime được sinh từ source, không cần clone repository hoặc kết nối Trino,
Iceberg, Docker, systemd khi chạy trên Kaggle. Không dùng GPU, captioning,
embedding, SHA256 hoặc proxy/stealth.

## File bàn giao

| File | Mục đích |
|---|---|
| `notebooks/osm_attraction_images_kaggle.ipynb` | Một notebook dùng chung cho batch 0–4 |
| `artifacts/osm-images-kaggle/osm-attraction-images-ingioput.zip` | Dataset input cố định, CSV và ảnh resume |
| `artifacts/osm-images-kaggle/input/attractions.csv` | Danh sách chưa đủ 3 ảnh, sắp xếp theo place_id |
| `artifacts/osm-images-kaggle/input/batches/batch_0.csv` đến `batch_4.csv` | Năm phần việc Kaggle |
| `artifacts/osm-images-kaggle/input/batches/fedora.csv` | Phần còn lại cho Fedora |
| `artifacts/osm-images-kaggle/input/manifest.json` | Export ID, snapshot nguồn, phạm vi batch |
| `scripts/osm/export_image_batches.py` | Export lại khi cần một phiên dữ liệu mới |
| `scripts/osm/build_image_notebook.py` | Sinh lại notebook sau khi cập nhật source crawler |
| `scripts/osm/merge_image_batches.py` | Hợp nhất kết quả, giữ nguồn nguyên vẹn |

Danh sách lấy từ `travel.silver_v2.osm_place`, category `attraction`, tên và
quan hệ tỉnh hợp lệ như pipeline hiện có. Chỉ loại khỏi phân công điểm có
ít nhất 3 ảnh khác nhau đã qua kiểm tra file và metadata. Các trạng thái
partial, failed, no_images, processing và pending còn được phân công để có
thể tiếp tục. Tên và tỉnh không được tự sinh, query giữ nguyên tên cộng
một dấu cách cộng tỉnh. Thứ tự là thứ tự chuỗi place_id, không phải osm_id số.

## Kết quả export thực tế

Snapshot export có ID `1e97bc15-a29c-40a5-be90-dba7b8b1725b`.

| Phần việc | Số điểm | Ảnh đã có được đưa vào resume |
|---|---:|---:|
| batch_0 | 2.000 | 14 |
| batch_1 | 2.000 | 12 |
| batch_2 | 2.000 | 10 |
| batch_3 | 2.000 | 11 |
| batch_4 | 2.000 | 0 |
| fedora | 3.135 | 0 |
| Tổng | 13.135 | 47 |

Có 23.341 attraction và 13.135 điểm đủ đầu vào. Không có điểm nào đủ 3 ảnh,
nên số loại vì completed là 0. 47 ảnh của 34 điểm partial được giữ nguyên
byte và chia theo batch sở hữu place_id. Các checkpoint seed giữ ảnh và
ứng viên cũ, mở lại phần ảnh còn thiếu. Những checkpoint no_images hoặc
failed cũ được đưa về pending trong bản copy seed để có thể xử lý lại.
Checkpoint và 47 ảnh gốc trên Fedora không bị thay đổi trong export.

Đã kiểm tra 5 batch không chồng lấn và ghép với Fedora phủ đúng CSV cố định.
Đã chạy merge kiểm chứng với dữ liệu thật, giữ 47 ảnh và nhận ra 47 bản sao
trong các seed. Đã kiểm tra runtime độc lập đọc CSV, tự dừng vì hết ngân sách,
khôi phục checkpoint, xử lý collision và giữ ảnh overflow bằng kiểm tra local.
Chưa upload, chạy hoặc kiểm chứng kết nối Google từ máy Kaggle của bạn.

## Export một phiên mới trên Fedora

Trước khi export, dừng crawler đang ghi cùng output để chốt checkpoint nhất
quán và tránh Fedora tiếp tục xử lý phần việc đã giao cho Kaggle.
Lượt bàn giao này đã kiểm tra không còn process Fedora đang giữ filelock.

```bash
cd /home/hgiang/travel-intelligent-lakehouse
systemctl --user stop attraction-images.service
.venv/bin/python scripts/osm/export_image_batches.py \
  --source output/attraction_images \
  --output-dir artifacts/osm-images-kaggle-v2/input
```

Nếu unit không còn tồn tại thì không cần dừng lại. Nếu crawler chạy foreground,
dùng Ctrl+C và chờ quá trình đóng an toàn. Exporter dùng filelock và từ chối
export khi crawler vẫn giữ lock.

Một export đã có manifest được giữ cố định. Không sửa CSV hoặc export đè
trong khi các notebook đang dùng phiên đó. Khi cần cập nhật nguồn, dùng
thư mục mới và một phiên Kaggle Dataset mới. Các batch của hai export khác
ID không được trộn. Không cần chạy lại export cho bộ file bàn giao hiện tại.

## Chuẩn bị Kaggle

1. Tạo một Kaggle Dataset private từ
   `osm-attraction-images-input.zip`, để Kaggle giải nén các file input.
   Dùng cùng một phiên Dataset cố định cho cả 5 notebook. Chọn quyền sử dụng
   phù hợp với quyền đã được cấp, không tự gán CC hoặc Public Domain.
2. Upload `osm_attraction_images_kaggle.ipynb`, tạo 5 bản private.
3. Trong từng notebook, đặt Accelerator là None và bật Internet.
4. Add Input Dataset vừa tạo. Notebook tự tìm file `attractions.csv`.
   Nếu có nhiều phiên CSV cùng được gắn, đặt INPUT_DIR trong cell cấu hình
   tới đúng thư mục chứa `attractions.csv`, `manifest.json`, `seeds/`.
5. Đặt BATCH_ID lần lượt 0, 1, 2, 3, 4. Giữ BATCH_SIZE = 2000.
6. Chọn Save Version và Run All để chạy và lưu Notebook Output.

Cell cài đặt bổ sung Playwright, Pillow, HTTPX, tqdm, PyYAML và Chromium.
Các thư viện crawler hiện tại đã dùng được đóng gói trong notebook, không
cài package travel-intelligence hoặc client Lakehouse. Chromium và cache
cài đặt nằm ngoài thư mục lưu output. Headless được bật trên Kaggle.

Kaggle hiện mô tả giới hạn phiên CPU 12 giờ và vùng output `/kaggle/working`
20 GB. Kiểm tra quota thực tế của tài khoản trước khi mở đồng thời 5 phiên.
[Tài liệu Kaggle Notebooks](https://www.kaggle.com/docs/notebooks).
Notebook này tự đặt ngân sách thấp hơn, tối đa 10 giờ từ cell cấu hình đầu.
Không có bảo đảm mỗi batch hoàn thành 2.000 điểm trong một phiên.

## Thời hạn và output

MAX_SESSION_SECONDS = 10 * 3600. Thời gian cài dependency được tính vào ngân
sách. Crawler nhận thời hạn còn lại, yêu cầu dừng sớm 180 giây để hoàn tất
commit, đóng browser và chuẩn bị output. Parent notebook còn giới hạn thời
gian chờ process, gửi SIGINT trước và chỉ dùng kill nếu process không dừng.
Trường hợp buộc dừng vẫn dùng cơ chế phục hồi intent của checkpoint.

Nếu quá sát thời hạn, bỏ qua tạo ZIP để giữ thời gian lưu các file output.
Các file batch vẫn có trong `/kaggle/working`, không phụ thuộc việc có ZIP.
Hệ thống Kaggle hoặc kernel bị hủy có thể làm mất Draft chưa được lưu.
Checkpoint trên filesystem tạm không thay thế một Notebook Output đã lưu.
Vì vậy cần chạy bằng Save Version / Run All và giữ output của phiên hoàn tất.

```text
/kaggle/working/
  batch_0/
    input.csv
    config.yaml
    attraction_images/
      images/{place_id}/image_001.jpg
      metadata.jsonl
      checkpoint.jsonl
      failed_places.jsonl
      summary.json
      crawling.log
      batch_info.json
  batch_0-images.zip
  _crawler_runtime/
```

Các batch khác dùng tên batch_1 đến batch_4. Không dùng chung output hoặc
checkpoint giữa hai batch. Thông tin batch có export ID và danh sách place_id
để phát hiện nhầm CSV, nhầm batch hoặc nhầm output khi resume và merge.

Giữ nguyên tối đa 3 ảnh/place, width 700, JPEG quality 75, tải tối đa 30 MiB,
không upscale hoặc crop trong xử lý local. Ưu tiên ảnh kích thước phù hợp
ngay ở nguồn. Không lưu ảnh gốc hoặc thumbnail riêng. Tên Google khác tên
OSM chỉ cảnh báo, google_place_name được giữ trong metadata. Các kiểm tra vị
trí hiện có và giới hạn truy cập vẫn áp dụng. Tác giả thiếu được để null.

CAPTCHA, consent, HTTP 401/403/429 khiến batch dừng và lưu trạng thái. Không
có auto restart, đổi IP, stealth hoặc tự chuyển điểm bị chặn sang batch khác.
Khả năng truy cập trên Fedora không bảo đảm khả năng truy cập từ Kaggle.
Cùng một phiên export phân chia trước công việc cố định, không dùng để né
kiểm soát truy cập của nguồn.

## Resume trên Kaggle

Giữ cùng Dataset export và BATCH_ID. Add Input Notebook Output của lần đã
lưu trước đó. Notebook tìm output `batch_N/attraction_images` phù hợp và copy
sang thư mục ghi hiện tại. Nếu có nhiều output cùng batch, đặt RESUME_DIR
đến thư mục cụ thể của phiên cần tiếp tục.

Ví dụ đường dẫn dưới đây chỉ minh họa cấu trúc, thay bằng đường dẫn Input
thực tế hiển thị trong Kaggle.

```python
BATCH_ID = 2
BATCH_SIZE = 2000
RESUME_DIR = "/kaggle/input/your-saved-notebook-output/batch_2/attraction_images"
```

Không trỏ RESUME_DIR vào ZIP hoặc thư mục batch khác. Không copy seed đè
lên tiến độ đang có trong cùng session. Notebook kiểm tra export ID, batch,
và danh sách place_id trước khi chạy. Các ảnh hợp lệ đã lưu không được tải
lại, chỉ tiếp tục phần thiếu. Thư mục input readonly không bị sửa.

Trạng thái paused_time_limit nghĩa là hết ngân sách, có thể resume ở phiên
sau. paused_access cần xử lý quyền truy cập hợp lệ trước, không tự chạy lại
để vượt chặn. completed nghĩa là đã duyệt hết danh sách chờ, không cam kết
mọi địa điểm có đủ 3 ảnh. Xem partial, no_images và failed trong summary.

## Tiếp tục phần Fedora

Không chạy lại `--all` với đầu vào Trino trên output cũ trong khi các batch
Kaggle đang xử lý, vì sẽ chồng lấn phân công. Chạy với CSV Fedora cố định.
Tạo output mới từ seed một lần, không copy đè lên checkpoint đang tiến triển.

```bash
cp -a artifacts/osm-images-kaggle/input/seeds/fedora/attraction_images \
  output/attraction_images_fedora

.venv/bin/python scripts/osm/collect_images.py --all --confirmed-permission \
  --input-csv artifacts/osm-images-kaggle/input/batches/fedora.csv \
  --output-dir output/attraction_images_fedora
```

Chạy lại đúng lệnh Python để resume. Cấu hình Fedora giữ nguyên lựa chọn
headless hiện có. Khi chạy không có desktop, có thể truyền
`--config artifacts/osm-images-kaggle/input/image_config.json` để dùng headless.
Không cần Trino hoạt động cho đường chạy có input-csv trong môi trường dự án
Fedora đã cài dependency. Riêng notebook đã bỏ cả dependency client Trino.

## Merge kết quả

Giữ output Fedora cũ chứa 47 ảnh làm một nguồn baseline. Download các ZIP từ
Notebook Output và cung cấp cùng output Fedora mới nếu đã xử lý phần dư.
Script nhận thư mục output, thư mục cha chứa nhiều output hoặc ZIP.

```bash
.venv/bin/python scripts/osm/merge_image_batches.py \
  --export-dir artifacts/osm-images-kaggle/input \
  --input output/attraction_images \
  --input downloads/batch_0-images.zip \
  --input downloads/batch_1-images.zip \
  --input downloads/batch_2-images.zip \
  --input downloads/batch_3-images.zip \
  --input downloads/batch_4-images.zip \
  --input output/attraction_images_fedora \
  --output-dir output/attraction_images_merged
```

Chỉ truyền những nguồn đã có thật. Destination cần là một thư mục mới hoặc
rỗng. Nguồn không bị xóa, sửa, move hoặc ghi đè. Nếu cần merge lại, dùng một
thư mục destination mới. Không xóa nguồn trước khi kiểm tra merge_report.json.

Script kiểm tra place_id và quyền sở hữu batch theo export, image_id có thuộc
place_id, đường dẫn không vượt source, file hiện hữu, định dạng JPEG, chiều
rộng <=700, kích thước và dung lượng khớp metadata, Pillow load đọc được ảnh.
So sánh byte theo chunk để phát hiện bản sao, không dùng SHA256.

Ảnh trùng byte của cùng điểm được giữ một bản trong metadata chính, thông tin
bản còn lại được giữ ở merge_events.jsonl. Image ID trùng nhưng ảnh khác được
đổi sang slot trống, lưu original_image_id và nguồn. Nếu đã có ba ảnh hợp lệ,
ảnh dư được giữ trong overflow_images/ và overflow_metadata.jsonl. Không tự
chọn ảnh đẹp hơn hoặc xóa ảnh để giải quyết xung đột.

Record lỗi có báo cáo và file hiện hữu an toàn được giữ ở quarantine/. File
ảnh thiếu metadata được giữ riêng ở untracked_images/. File gốc vẫn còn ở
nguồn. Metadata chính và checkpoint hợp nhất chỉ tham chiếu các file hợp lệ.
Script trả code 2 khi phát hiện record hoặc file cần xử lý, không báo thành
công tuyệt đối cho output còn lỗi. Các trường hợp trùng ID đã giải quyết hoặc
ảnh overflow có báo cáo và không bị coi là mất dữ liệu.

## Sinh lại notebook

```bash
.venv/bin/python scripts/osm/build_image_notebook.py
```

Lệnh đọc source hiện tại và nhúng chính các lớp/hàm crawler đang dùng, bỏ
các import hạ tầng và thay đầu vào bằng CSV. Sau khi sửa crawler, sinh lại và
upload notebook mới. Các file ảnh, CSV cố định và các output cũ được giữ riêng.
