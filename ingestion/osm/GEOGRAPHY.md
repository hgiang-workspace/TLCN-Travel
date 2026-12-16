# Ranh giới destination và liên kết OSM

Hai bảng Iceberg nằm trong `travel.gold_v2`. Bảng `destination_boundary` lưu
một phạm vi cho mỗi destination, kể cả ứng viên chờ duyệt.
`osm_place_destination` lưu quan hệ theo khóa `(osm_type, osm_id, destination_id)`.
Chỉ dùng `assignment_status = 'assigned'` cho kết quả đã xác nhận.

## Phạm vi

- 63 tỉnh/thành dùng polygon HDX năm 2020 và crosswalk của repo. Tách tiền tố
  `vn63:` trước khi đối chiếu với mã trong Iceberg. Đây là bản đồ giản lược
  theo danh mục 63 tỉnh. Chưa xác nhận độ chính xác năm 2024 hay đầy đủ đảo nhỏ.
- 21 địa phương dùng địa giới cũ kết thúc ngày 30/06/2025 làm quy ước du lịch.
  Đà Lạt dùng relation 19394120, Sa Pa 7097141. Phú Quốc dùng đảo chính
  12033833. Không tự mở rộng phạm vi tới các đảo lân cận.
- Hạ Long 7133707 và Móng Cái 6911714 có `was:boundary=administrative` nhưng
  thiếu ngày kết thúc. Có thể xem geometry ở trạng thái `pending_review`.
  Hai phạm vi này không tham gia gán. POI vẫn có thể thuộc Quảng Ninh.
- Tệp [cấu hình](../../configs/geography/destination_boundaries.yaml) cố định
  SHA256 PBF, ID và loại đối tượng đã duyệt. Khi thay snapshot phải kiểm tra
  lại quan hệ, tên, loại, thời kỳ và tỉnh trước khi thay checksum. Không đổi
  riêng trạng thái để bỏ qua kiểm tra địa giới lịch sử.
- WGS84, WKB theo thứ tự kinh độ, vĩ độ. Tọa độ ranh giới lấy bằng
  `representative_point()`, có thể khác trung tâm đô thị.
- Chỉ mục STRtree lọc ứng viên rồi kiểm tra `covers` trên điểm đại diện.
  Địa điểm có thể đồng thời thuộc một tỉnh và một thành phố con. Nếu hai
  tỉnh cùng phủ điểm, ghi `province_conflict`, không tự chọn một tỉnh.
  Cùng cấp chưa phân định hoặc chỉ giao một phần diện tích được đánh dấu
  `ambiguous`. Điểm ngoài bản đồ có dòng `unassigned`, thiếu tọa độ có dòng
  `missing_coordinates`. Dòng có destination_id NULL là trạng thái của
  đối tượng chưa gán, có thể đi kèm ứng viên cần xem xét. Không suy tỉnh từ tên.
  Không có phạm vi bán kính trong cấu hình này.

## Chạy

Chạy ở thư mục gốc với stack lakehouse hiện có. Ví dụ dưới đây dùng volume
G01 đã có trên máy dự án. Kiểm tra tên volume trước khi dùng ở máy khác.

```bash
compose_geo=(docker compose --env-file .env
  -f infra/compose/compose.lakehouse.yaml
  -f infra/compose/compose.dagster.yaml
  -f infra/compose/compose.app.yaml
  -f infra/compose/compose.reuse-volumes.yaml
  -f infra/compose/compose.osm.yaml)
"${compose_geo[@]}" build dagster-code
"${compose_geo[@]}" up -d --no-deps dagster-code
spark_geo=("${compose_geo[@]}" exec -T -e SPARK_EXECUTOR_MEMORY=768m dagster-code spark-submit --driver-memory 768m)
"${spark_geo[@]}" scripts/setup/iceberg_tables.py --osm-geography-only
"${spark_geo[@]}" scripts/setup/iceberg_tables.py --osm-geography-only --execute
```

Bootstrap chỉ tạo hai bảng còn thiếu, kiểm tra schema trước khi ghi.
Trong Dagster, reload code location `tlcn_m1_observe`. Chọn job
`osm_geography_pipeline` với cấu hình rỗng hoặc Materialize hai asset
trong nhóm `osm_geography`. Job chỉ chọn hai bảng mới. Cần có snapshot gốc
trong MinIO, PBF local đúng checksum, province, destination và osm_place
đã nạp. Không chạy lại job ingestion.

Chạy riêng bằng CLI trong cùng shell:

```bash
"${spark_geo[@]}" scripts/gold/load_osm_geography.py --stage boundary
"${spark_geo[@]}" scripts/gold/load_osm_geography.py --stage assignment
```

Job `load_osm_geographic_assignment` hoặc Materialize riêng
`iceberg/gold_v2/osm_place_destination` chỉ đọc Iceberg. Nếu danh mục tỉnh
hoặc destination thay đổi, chạy lại cả hai bước. Mốc `--as-of` có múi giờ
là giới hạn thời gian của lần chạy, mặc định theo Asia/Ho_Chi_Minh.
Đọc snapshot main đã ghim tại lúc chạy. Không phục hồi lịch sử bằng tham số này.

Đầu vào, logic và DDL quyết định version. Kiểm tra lại pin dưới khóa ghi
trước khi commit. Ghi thay thế nguyên tử từng bảng để loại liên kết hết hiệu lực.
Quan hệ giữ nguyên được bảo toàn assigned_at. Hai bước có hai commit độc lập.
Nếu bước hai lỗi, chạy lại bước hai và đối chiếu snapshot boundary trong
`geo.inputs` trước khi sử dụng kết quả.

## Kiểm tra thủ công

Dùng Trino CLI trong stack trên hoặc chạy SQL trong trình truy vấn.

```bash
"${compose_geo[@]}" exec trino trino --catalog travel --schema gold_v2
```

```sql
DESCRIBE travel.gold_v2.destination_boundary;
DESCRIBE travel.gold_v2.osm_place_destination;

-- Tất cả phạm vi và nguồn, kể cả phạm vi thiếu hoặc chờ duyệt.
SELECT d.destination_id, d.name, d.province_id, b.boundary_status,
       b.boundary_method, b.boundary_source, b.boundary_source_id,
       b.boundary_version, b.geometry IS NOT NULL AS has_geometry
FROM travel.gold_v2.destination d
LEFT JOIN travel.gold_v2.destination_boundary b ON b.destination_id=d.destination_id
ORDER BY d.destination_id;

-- Địa điểm Đà Lạt. Thay 78 bằng 66 để xem Sa Pa hoặc 43 để xem Phú Quốc.
SELECT p.osm_type, p.osm_id, p.name, p.name_vi, p.category, p.subcategory,
       p.latitude, p.longitude, p.address
FROM travel.gold_v2.osm_place_destination m
JOIN travel.silver_v2.osm_place p ON p.osm_type=m.osm_type AND p.osm_id=m.osm_id
WHERE m.assignment_status='assigned' AND m.destination_id=78
ORDER BY p.name NULLS LAST;

-- Tham quan Đà Lạt.
SELECT p.name, p.subcategory, p.latitude, p.longitude, p.address
FROM travel.gold_v2.osm_place_destination m
JOIN travel.silver_v2.osm_place p ON p.osm_type=m.osm_type AND p.osm_id=m.osm_id
WHERE m.assignment_status='assigned' AND m.destination_id=78
  AND p.category='attraction';

-- Địa điểm Sa Pa.
SELECT p.name, p.category, p.subcategory, p.latitude, p.longitude, p.address
FROM travel.gold_v2.osm_place_destination m
JOIN travel.silver_v2.osm_place p ON p.osm_type=m.osm_type AND p.osm_id=m.osm_id
WHERE m.assignment_status='assigned' AND m.destination_id=66;

-- Lưu trú Phú Quốc. Thêm AND p.subcategory='hotel' để chỉ lấy khách sạn.
SELECT p.name, p.subcategory, p.latitude, p.longitude, p.address
FROM travel.gold_v2.osm_place_destination m
JOIN travel.silver_v2.osm_place p ON p.osm_type=m.osm_type AND p.osm_id=m.osm_id
WHERE m.assignment_status='assigned' AND m.destination_id=43
  AND p.category='accommodation';

-- Số địa điểm từng destination, bao gồm cả trường hợp 0.
SELECT d.destination_id, d.name, count(m.osm_id) AS places
FROM travel.gold_v2.destination d
LEFT JOIN travel.gold_v2.osm_place_destination m
  ON m.destination_id=d.destination_id AND m.assignment_status='assigned'
GROUP BY 1,2 ORDER BY 3 DESC;

-- Nhóm và loại chi tiết trong từng destination.
SELECT d.destination_id, d.name, p.category, p.subcategory, count(*) AS places
FROM travel.gold_v2.osm_place_destination m
JOIN travel.silver_v2.osm_place p ON p.osm_type=m.osm_type AND p.osm_id=m.osm_id
JOIN travel.gold_v2.destination d ON d.destination_id=m.destination_id
WHERE m.assignment_status='assigned'
GROUP BY 1,2,3,4 ORDER BY 1,3,5 DESC;

-- Chưa có quan hệ hợp lệ, kể cả khi có ứng viên mơ hồ.
SELECT p.osm_type,p.osm_id,p.name,p.latitude,p.longitude,p.address
FROM travel.silver_v2.osm_place p
WHERE NOT EXISTS (
  SELECT 1 FROM travel.gold_v2.osm_place_destination m
  WHERE m.osm_id=p.osm_id AND m.osm_type=p.osm_type AND m.assignment_status='assigned'
);

-- Đếm địa điểm duy nhất, phân biệt chỉ thuộc cấp tỉnh và nhiều destination.
WITH totals AS (
  SELECT osm_type, osm_id, count_if(assignment_status='assigned') AS n,
         count_if(assignment_status='assigned' AND assignment_method='province_polygon') AS provinces
  FROM travel.gold_v2.osm_place_destination GROUP BY 1,2
)
SELECT count(*) AS total, count_if(n=0) AS unassigned,
       count_if(n=1 AND provinces=1) AS province_only, count_if(n>1) AS multiple
FROM totals;

SELECT m.osm_type,m.osm_id,array_agg(d.name ORDER BY d.name) AS destinations
FROM travel.gold_v2.osm_place_destination m
JOIN travel.gold_v2.destination d ON d.destination_id=m.destination_id
WHERE m.assignment_status='assigned'
GROUP BY 1,2 HAVING count(*)>1;

SELECT assignment_status,assignment_method,count(*) AS rows_n
FROM travel.gold_v2.osm_place_destination GROUP BY 1,2;

-- Cả hai truy vấn trùng khóa phải trả về 0 dòng.
SELECT osm_type, osm_id, destination_id, count(*)
FROM travel.gold_v2.osm_place_destination GROUP BY 1,2,3 HAVING count(*)>1;
SELECT destination_id,count(*) FROM travel.gold_v2.destination_boundary
GROUP BY 1 HAVING count(*)>1;

SELECT destination_id, ST_IsValid(ST_GeomFromBinary(geometry)) AS valid,
       substr(ST_AsText(ST_GeomFromBinary(geometry)),1,120) AS wkt
FROM travel.gold_v2.destination_boundary WHERE destination_id IN (43,66,78);
```

Chạy lại cùng job, so sánh kết quả truy vấn sau trước và sau lần chạy.
Với đầu vào giữ nguyên, không có snapshot mới, Dagster ghi rows_updated bằng 0
và log “Thành công, không có dữ liệu mới được cập nhật”.

```sql
SELECT 'boundary' AS stage, snapshot_id, committed_at, summary['gold.build-id'] AS version,
       summary['total-records'] AS rows_n, summary['geo.inputs'] AS inputs
FROM travel.gold_v2."destination_boundary$snapshots"
UNION ALL
SELECT 'assignment', snapshot_id, committed_at, summary['gold.build-id'],
       summary['total-records'], summary['geo.inputs']
FROM travel.gold_v2."osm_place_destination$snapshots"
ORDER BY committed_at DESC;
```

## GeoJSON cho QGIS

Dùng môi trường Python của repo với extra osm, Trino tại localhost:8080.

```bash
.venv/bin/python scripts/osm/inspect_geography.py
.venv/bin/python scripts/osm/inspect_geography.py --destination 78 --destination 66 --destination 43 \
  --limit 50 --output artifacts/geography/osm-destination-sample.geojson
```

Mỗi destination có tối đa 50 POI mẫu. Trong QGIS mở dưới dạng vector,
chọn các lớp theo kiểu geometry, lọc trường `layer` theo `boundary` hoặc `place`.
Giữ WGS84 (EPSG:4326). Đây là mẫu kiểm tra, dùng SQL để lấy toàn bộ dữ liệu.

Nguồn dữ liệu © [OpenStreetMap contributors](https://www.openstreetmap.org/copyright),
trích xuất [Geofabrik](https://download.geofabrik.de/asia/vietnam.html), ODbL 1.0.
Bản đồ tỉnh của Government of Viet Nam / HDX qua
[geoBoundaries gbHumanitarian](https://www.geoboundaries.org/api/current/gbHumanitarian/VNM/ADM1/),
CC BY 3.0 IGO.

## Kết quả kiểm tra trên snapshot 13/12/2026

- 87 ranh giới hợp lệ, 85 được sử dụng. Kiểm tra Trino xác nhận điểm đại diện
  nằm trong từng vùng. Không có liên kết với Hạ Long hoặc Móng Cái.
- 59.270 khóa OSM, gồm 47.178 địa điểm chỉ có liên kết cấp tỉnh, 11.044 có cả
  liên kết cấp tỉnh và địa phương, 1.048 chưa có liên kết hợp lệ. Trong số
  chưa gán, 1.047 không được polygon tỉnh nào phủ và một đối tượng thiếu tọa độ.
- 70.431 dòng kết quả gồm 69.266 quan hệ đã xác nhận, 114 ứng viên mơ hồ,
  3 ứng viên xung đột tỉnh và 1.048 dòng không có destination_id. Ứng viên
  có thể đi kèm một dòng trạng thái hoặc một quan hệ đã xác nhận khác.
  Cả hai bảng đều có 0 nhóm trùng khóa. Bảng osm_place giữ nguyên 14 cột.
- Ba ứng viên xung đột là Núi Ngũ Chỉ Sơn (Sa Pa), Bé Lan (Cam Ranh) và
  Thác Dray H'Linh (Buôn Ma Thuột). Cần đối chiếu địa giới trước khi
  chấp nhận các quan hệ này. Ứng dụng chỉ lấy các dòng đã xác nhận.
- Không chạy thử với snapshot PBF khác hoặc với bán kính ước lượng.

| Destination | Tham quan | Lưu trú | Trong đó khách sạn | Ăn uống | Tổng |
|---|---:|---:|---:|---:|---:|
| Đà Lạt | 244 | 494 | 276 | 796 | 1.534 |
| Sa Pa | 149 | 345 | 168 | 307 | 801 |
| Phú Quốc | 257 | 343 | 218 | 533 | 1.133 |

[Báo cáo và số liệu 87 destination](../../artifacts/osm-geography-report.json) ·
[Mẫu WGS84 gồm 3 ranh giới và 150 POI](../../artifacts/geography/osm-destination-sample.geojson)
