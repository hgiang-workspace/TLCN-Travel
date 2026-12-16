# OSM Việt Nam → Bronze v2 → `travel.silver_v2.osm_place`

Pipeline dùng PBF toàn Việt Nam; không geocode, không xác định địa phương, không
đối sánh thực thể và không ghi Gold hoặc các bảng nguồn khác.

Nguồn: [Geofabrik Việt Nam](https://download.geofabrik.de/asia/vietnam.html),
© [OpenStreetMap contributors](https://www.openstreetmap.org/copyright),
[ODbL 1.0](https://opendatacommons.org/licenses/odbl/1-0/).
Attribution và giấy phép được lưu trong manifest Bronze.

## Dependency và runtime

- Host: Osmium Tool; `uv sync --extra osm` cài Pyosmium/Shapely từ `uv.lock`.
- Dagster code image: Osmium Tool, `osmium==4.4.0`, `shapely==2.2.0`.
- Dùng lại PyArrow, MinIO, Spark 3.5.9, Iceberg 1.12.0, Trino và PostgreSQL catalog.
- Cache Node là `sparse_file_array`, không phân bổ mảng theo ID Node lớn nhất.
- Parquet: tối đa 10.000 bản ghi mỗi batch; không đọc toàn PBF vào RAM.
- Khi thay đổi dữ liệu, upsert theo khóa rồi ghi lại bảng POI chưa partition bằng
  một DSv2 overwrite. Đây là lựa chọn đơn giản cho snapshot quốc gia hiện tại;
  không phải incremental OSM diff và không chỉ ghi các data file bị ảnh hưởng.

Tại thư mục repository, dùng đủ các Compose override hiện đang giữ dữ liệu:

```bash
C=(docker compose --env-file .env
  -f infra/compose/compose.lakehouse.yaml
  -f infra/compose/compose.dagster.yaml
  -f infra/compose/compose.app.yaml
  -f infra/compose/compose.reuse-volumes.yaml
  -f infra/compose/compose.osm.yaml)

"${C[@]}" build dagster-code
"${C[@]}" up -d --no-deps dagster-code spark-worker
```

Chỉ dùng `compose.reuse-volumes.yaml` trên môi trường đang dùng các volume đó.
Overlay OSM mount `data/raw` chỉ đọc; workspace `/var/lib/travel-osm` được chia sẻ
giữa driver Dagster và Spark worker. Không có service hoặc database mới.

## Chạy từ Dagster

Reload code location `tlcn_m1_observe` tại UI `http://localhost:3000`.

```text
osm_raw_snapshot → osm_filtered_snapshot → osm_bronze
  → osm_silver → iceberg/silver_v2/osm_place
```

Các job:

- `osm_pipeline`: toàn bộ 5 asset.
- `ingest_osm_bronze`: 3 asset đầu.
- `load_osm_silver`: chuẩn hóa và commit từ Bronze; không giải mã lại PBF.

Chọn job rồi **Materialize/Launch Run** với cấu hình mặc định. Không chọn partition.
Mặc định dùng `data/raw/vietnam-261213.osm.pbf`; mốc đọc là thời điểm bắt đầu run
theo `Asia/Ho_Chi_Minh`, dùng chung trong run. Timestamp lưu trong bảng là UTC.
Các tùy chọn `pbf`, `rules`, `work_dir`, `manifest_key`, `as_of` có thể ghi đè trong
config của từng asset. Nếu thay cấu hình chung, dùng cùng giá trị cho mọi asset
được chọn. Silver mặc định chọn Bronze snapshot mới nhất đủ điều kiện trước mốc
run và tương thích với version extractor/rules đang triển khai; `manifest_key`
cho phép pin chính xác một bản Bronze để kiểm tra hoặc chạy lại Silver.

## Chạy từng bước bằng CLI

```bash
"${C[@]}" exec -T dagster-code python scripts/osm/ingest.py --stage check-download
"${C[@]}" exec -T dagster-code python scripts/osm/ingest.py --stage raw
"${C[@]}" exec -T dagster-code python scripts/osm/ingest.py --stage filter
"${C[@]}" exec -T dagster-code python scripts/osm/ingest.py --stage bronze

"${C[@]}" exec -T dagster-code spark-submit --driver-memory 768m \
  scripts/silver/load_osm_place.py --stage normalize
"${C[@]}" exec -T dagster-code spark-submit --driver-memory 768m \
  scripts/silver/load_osm_place.py --stage commit
```

`--stage check-download` chỉ gửi HTTP HEAD, không tải PBF. Với file local hợp lệ,
pipeline không tải lại. Nếu file thiếu, downloader dùng streaming, file `.partial`
và checksum Geofabrik trước khi đổi tên. File local có tên bản ngày Geofabrik được
đối chiếu MD5 khi đăng ký raw lần đầu; luôn có SHA256 và kiểm tra toàn bộ PBF.

Có thể chạy cả phần Bronze bằng `--stage all`. Khi chạy trên host:

```bash
uv sync --extra osm
set -a
source .env
set +a
MINIO_ENDPOINT=localhost:9000 PYTHONPATH=src \
  .venv/bin/python scripts/osm/ingest.py --stage all \
  --pbf data/raw/vietnam-261213.osm.pbf --work-dir data/osm-work
```

Workspace host và container là hai đường dẫn khác nhau. Khi chuyển môi trường,
Silver có thể tái tải các shard Bronze đã kiểm checksum; PBF nguồn vẫn được tái sử
dụng. Không dùng Parquet ở host cho Spark worker nếu chưa mount cùng đường dẫn.

## Lưu trữ và contract

```text
s3://travel-lakehouse/bronze/osm/raw/sha256=<PBF_SHA256>/source.osm.pbf
s3://travel-lakehouse/bronze/osm/raw/sha256=<PBF_SHA256>/snapshot.json
s3://travel-lakehouse/bronze/osm/place/ingest_date=<UTC_DATE>/batch_id=b_osm_<HASH>/part-00000.parquet
s3://travel-lakehouse/bronze/_manifests/osm/b_osm_<HASH>.json
```

Bucket có thể đổi bằng `BRONZE_BUCKET`. Manifest thành công được xuất bản sau cùng;
shard thiếu hoặc checksum sai không được báo thành công. Retry dùng lại staging
bất biến. File đã lọc và cache làm việc nằm ở `/var/lib/travel-osm/<HASH>/`.
Cache Node được xóa khi extraction kết thúc; giữ filtered PBF để dễ preview.

Bronze giữ nguyên schema envelope `bronze-contract-v2` / `bronze-v2`.
`source_record_id` có dạng `node/123`, `way/123` hoặc `relation/123`.
`payload_json` chứa 9 trường OSM logic, toàn bộ tags và WKB mã hóa base64;
Spark giải mã WKB thành BINARY. Không có cột riêng cho mỗi tag.

Iceberg có đúng 14 cột theo thứ tự:

```text
osm_id BIGINT NOT NULL, osm_type STRING NOT NULL,
name STRING, name_vi STRING, name_en STRING,
category STRING NOT NULL, subcategory STRING,
latitude DOUBLE, longitude DOUBLE, geometry BINARY,
address STRING, tags MAP<STRING,STRING>,
osm_updated_at TIMESTAMP, collected_at TIMESTAMP NOT NULL
```

Khóa logic: `(osm_type, osm_id)`. `osm_type` là `node`, `way`, `relation` gốc,
không dùng ID nội bộ của Area. Không hợp nhất các đối tượng khác ID vì trùng tên.
Geometry dùng WGS84, trật tự longitude/latitude; Point lấy tọa độ nguồn,
Polygon/MultiPolygon/LineString lấy `representative_point()`.
Geometry rỗng, không hợp lệ hoặc không dựng được để NULL cùng tọa độ; lỗi được
đếm và ghi ví dụ có giới hạn trong manifest, không tự sửa geometry hoặc geocode.
Relation không phải multipolygon được đếm là không hỗ trợ và không xuất.

Quy tắc trong `configs/osm/place_tags.yaml`: accommodation trước food_and_drink,
rồi attraction. Trong mỗi nhóm, rule xuất hiện trước thắng. `waterway=waterfall`
được phân loại attraction/waterfall.
Các đối tượng có tag `highway`, `junction`, `power` bị loại khỏi danh mục;
giá trị phủ định/rỗng không được coi là phân loại địa điểm.
Địa chỉ chỉ dùng `addr:full` hoặc những thành phần `addr:*` có trong nguồn;
thiếu thì NULL. Tên không được dịch hoặc tự sinh.

Silver lấy `name = COALESCE(name, name_vi, name_en)` từ các tag nguồn, theo thứ tự
`name` → `name:vi` → `name:en`. Chỉ loại đối tượng khi cả ba tên đều NULL.
`name_vi`, `name_en` và toàn bộ tags vẫn giữ nguyên; không lọc ở PBF/Bronze.
Khi cập nhật từ dữ liệu Silver cũ, cùng commit sẽ điền tên dự phòng và loại các
dòng không có cả ba tên. Đây là quy tắc chất lượng, không phải xóa đối tượng chỉ
vì nó vắng trong snapshot mới. Schema vẫn đúng 14 cột.

Receipt và report có `input_row_count`, `rows_filtered_missing_name`,
`rows_name_filled` (tên dự phòng trong đầu vào). `write_result` báo riêng
`rows_deleted`, `rows_name_filled` trong bảng và `rows_updated` là số khóa bị
ảnh hưởng. Metadata snapshot ghi `osm.name-policy`, `osm.rows-deleted` và các
thống kê này; hash code hiện có tự làm mới cache normalized Parquet.

Sau thay đổi chất lượng, chạy lần lượt `load_osm_silver`,
`load_osm_geographic_assignment`, `place_resolution_pipeline`. Geographic job
dùng boundary hiện có, không giải mã lại PBF. Các truy vấn OSM của UI đọc snapshot
được pin bởi geographic release nên cần bước assignment để thấy dữ liệu mới.
ER chỉ dọn nguồn bị loại nếu xác minh được ID đó có cả ba tên NULL trong parent
snapshot của một cleanup OSM đã commit. Giữ ID place còn nguồn hợp lệ; chỉ loại
place và redirect không còn nguồn. Các trường hợp mất nguồn khác vẫn báo lỗi.

```sql
SELECT count(*), count_if(name IS NULL) FROM travel.silver_v2.osm_place;
-- count_if phải bằng 0. Đối chiếu tên điền từ nguồn:
SELECT osm_type, osm_id, name, name_vi, name_en
FROM travel.silver_v2.osm_place
WHERE element_at(tags, 'name') IS NULL LIMIT 20;
```

### Kiểm chứng quy tắc tên ngày 15/12/2026

Đã nạp lại Silver từ Bronze hiện có: 59.270 dòng đầu vào, loại 14.600 dòng
có cả ba tên NULL, điền name cho 4.578 dòng và giữ 44.670 dòng. Trino xác nhận
0 name NULL, 0 trùng định danh, name đúng theo COALESCE và hai cột ngôn ngữ
giữ đúng tag nguồn. Bảng vẫn có 14 cột. Category sau lọc: attraction 13.490,
accommodation 9.898, food_and_drink 21.282.

Snapshot mới: `397488871026245082`. Đã giả lập lỗi ngay sau commit rồi chạy lại
job mặc định từ UI (`f5a0b43f-3210-475a-a7f4-bb945c7aeac0`): SUCCESS, hai asset
báo không có dữ liệu mới, rows_updated = 0, snapshot giữ nguyên. Hai lượt CLI
commit chạy đồng thời cũng kết thúc exit code 0, already_present và giữ nguyên
snapshot. Log nằm tại `/var/lib/travel-osm/validation/name-concurrent-{a,b}.log`.

Job geographic assignment `a70658c1-e038-492b-8bc0-cc9a41b4ae5f` SUCCESS,
giữ 53.840 quan hệ và không còn quan hệ trỏ tới OSM đã loại. Không xử lý lại PBF
hoặc Bronze. Đây là số liệu sau quy tắc tên; các thống kê 59.270 dòng của snapshot
ban đầu ở phần dưới là lịch sử trước khi lọc Silver.

## Kiểm tra PBF và dữ liệu đã lọc

```bash
osmium fileinfo -e -j data/raw/vietnam-261213.osm.pbf
sha256sum data/raw/vietnam-261213.osm.pbf

# Thay <HASH> bằng identity trong report của bước filter.
"${C[@]}" exec -T dagster-code osmium fileinfo -e -j \
  /var/lib/travel-osm/<HASH>/filtered.osm.pbf

# Preview 20 đối tượng, có thể gồm Node/Way phụ trợ để dựng geometry.
"${C[@]}" exec -T dagster-code sh -c \
  'osmium cat /var/lib/travel-osm/<HASH>/filtered.osm.pbf -f opl | head -n 20'
```

Extractor kiểm tra lại tag; các đối tượng chỉ được giữ để hoàn thiện tham chiếu
không tự trở thành địa điểm nghiệp vụ.

## Đọc mẫu Parquet, WKT và GeoJSON

```bash
# Dùng manifest_key thực tế trong report ingestion/Dagster.
"${C[@]}" exec -T dagster-code python scripts/osm/inspect.py \
  --manifest-key bronze/_manifests/osm/b_osm_<HASH>.json --limit 3

# Hoặc đọc một file Parquet Bronze đã tải vào workspace.
"${C[@]}" exec -T dagster-code python scripts/osm/inspect.py \
  --parquet /var/lib/travel-osm/bronze/b_osm_<HASH>/part-00000.parquet \
  --format wkt --limit 3

# Mẫu trực tiếp từ bảng Silver; không xuất toàn bộ Việt Nam sang GeoJSON.
"${C[@]}" exec -T dagster-code python scripts/osm/inspect.py \
  --silver --osm-type relation --format geojson --limit 100 \
  --output /var/lib/travel-osm/osm-sample.geojson
"${C[@]}" cp dagster-code:/var/lib/travel-osm/osm-sample.geojson /tmp/osm-sample.geojson
```

Mở `/tmp/osm-sample.geojson` trong QGIS hoặc công cụ bản đồ hỗ trợ GeoJSON.

## SQL kiểm tra qua Trino

Chạy SQL bằng CLI hiện có, ví dụ:

```bash
"${C[@]}" exec -T trino trino --execute \
  'SELECT count(*) FROM travel.silver_v2.osm_place'
```

```sql
SHOW CREATE TABLE travel.silver_v2.osm_place;
DESCRIBE travel.silver_v2.osm_place;
SELECT count(*) AS row_count FROM travel.silver_v2.osm_place;

SELECT category, subcategory, osm_type, count(*) AS places
FROM travel.silver_v2.osm_place
GROUP BY category, subcategory, osm_type
ORDER BY category, subcategory, osm_type;

SELECT
    count_if(name IS NULL OR trim(name) = '') AS missing_name,
    count_if(name_vi IS NULL) AS missing_name_vi,
    count_if(name_en IS NULL) AS missing_name_en,
    count_if(latitude IS NULL OR longitude IS NULL) AS missing_coordinates,
    count_if(address IS NULL OR trim(address) = '') AS missing_address,
    count_if(geometry IS NULL) AS missing_geometry,
    count_if(osm_updated_at IS NULL) AS missing_osm_timestamp,
    count_if(latitude NOT BETWEEN -90 AND 90
             OR longitude NOT BETWEEN -180 AND 180) AS invalid_coordinates
FROM travel.silver_v2.osm_place;

SELECT osm_type, osm_id, count(*) AS occurrences
FROM travel.silver_v2.osm_place
GROUP BY osm_type, osm_id HAVING count(*) > 1;

SELECT osm_type, osm_id, name, name_vi, address, latitude, longitude,
       element_at(tags, 'tourism') AS tourism,
       element_at(tags, 'amenity') AS amenity
FROM travel.silver_v2.osm_place
WHERE lower(coalesce(name, '') || ' ' || coalesce(name_vi, '')) LIKE '%đà lạt%'
   OR lower(coalesce(name, '') || ' ' || coalesce(name_en, '')) LIKE '%da lat%'
LIMIT 20;

SELECT osm_type, osm_id, name,
       ST_AsText(ST_GeomFromBinary(geometry)) AS geometry_wkt
FROM travel.silver_v2.osm_place
WHERE geometry IS NOT NULL LIMIT 3;

SELECT snapshot_id, committed_at, summary['silver.build-id'] AS silver_build_id,
       summary['osm.snapshot-at'] AS source_snapshot_at,
       summary['osm.bronze-manifest'] AS bronze_manifest,
       summary['osm.rows-updated'] AS rows_updated
FROM travel.silver_v2."osm_place$snapshots" ORDER BY committed_at;
```

## Chạy lại và kiểm tra idempotency

1. Ghi nhận `count(*)`, snapshot ID hiện tại và `silver.build-id` bằng SQL trên.
2. Chạy lại `osm_pipeline` với cùng PBF/rules/code hoặc chạy `load_osm_silver` với
   cùng `manifest_key`.
3. Run phải SUCCESS, log có **“Thành công, không có dữ liệu mới được cập nhật”**,
   metadata `status=skipped`, `rows_updated=0`; số dòng, snapshot ID và data version
   không thay đổi.

Snapshot source cũ hơn watermark đã commit bị bỏ qua trước ghi, kể cả đối tượng
mới trong snapshot cũ. Cùng timestamp nguồn nhưng khác checksum bị từ chối.
Snapshot mới thêm/cập nhật theo khóa; không xóa đối tượng vắng mặt. So sánh dữ liệu
bỏ qua `collected_at`; bản ghi không đổi giữ thời điểm thu thập đã commit.

Nếu snapshot nguồn mới hơn có kết quả giống hệt, chỉ ghi mốc nguồn đã xét vào
Iceberg table properties để chặn snapshot cũ. Snapshot dữ liệu, data version và
lineage của dữ liệu giữ nguyên. Chạy lại cùng nguồn không ghi lại properties.

Để kiểm tra retry trên một snapshot **chưa xuất bản**, có thể chạy Bronze với
`--fail-after-shard 1`, sau đó chạy lại không có cờ đó. Không cần fixture riêng.
Silver hỗ trợ `--fail-before-commit` và `--fail-after-commit`; cờ sau chủ động báo lỗi
sau commit để kiểm tra retry nhận ra snapshot đã thành công. Trên build đã có sẵn,
loader bỏ qua ghi nên cờ chèn lỗi không được kích hoạt.

Hai tiến trình Silver dùng khóa advisory PostgreSQL hiện có theo tên bảng. Kiểm
version diễn ra lại bên trong khóa; overwrite có kiểm tra snapshot gốc và mức
isolation serializable. Không có trạng thái “đã xử lý” riêng trước commit.
Lineage gắn trực tiếp snapshot, manifest và fingerprint logic; không thêm cột kỹ
thuật hoặc bảng ledger khác.

## Bằng chứng chạy

Kết quả thực tế của lần triển khai nằm tại `artifacts/osm-pipeline-report.json`,
gồm số lượng qua từng bước, manifest, snapshot, các lần chạy/retry và kiểm tra SQL.
Các giới hạn hoặc bước chưa thực hiện được phải được ghi rõ trong report.

Lần chạy với `vietnam-261213.osm.pbf` đã xác nhận:

- Sau lọc: 372.931 Node, 16.788 Way, 292 Relation, gồm cả đối tượng tham chiếu.
- Bronze và Silver: 59.270 địa điểm; 6 shard Bronze; đúng 14 cột, không trùng khóa.
- Tham quan: 23.341; lưu trú: 11.600; ăn uống: 24.329.
- Có Point, LineString, Polygon, MultiPolygon; 1 Relation giữ NULL geometry.
- Job toàn luồng và chạy lại với config mặc định đều SUCCESS qua Dagster API.
  Lần chạy lại: cả 5 asset báo bỏ qua, cập nhật 0 dòng; snapshot/version giữ nguyên.
- Retry sau ngắt staging, retry sau lỗi ngay sau commit và hai lượt Silver đồng
  thời đã được kiểm chứng với dữ liệu thật.
- 50 test Bronze hiện có thành công. Bộ Dagster có 16 test thành công và 3 lỗi
  nền do test còn gọi `ObservationResource.bronze()` đã không tồn tại ở HEAD gốc.

Chưa thao tác nút Materialize bằng trình duyệt; đã dùng cùng API với cấu hình mặc
định. Chưa chạy so sánh giữa hai file PBF thuộc hai snapshot nguồn khác nhau vì
chỉ có một file đầu vào trong phạm vi lần triển khai này.
