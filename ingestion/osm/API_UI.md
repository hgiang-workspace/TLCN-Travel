# Kiểm tra OpenStreetMap trên trang Khám phá

Mở [OSM Preview](http://localhost:5173/explore?source=osm) hoặc bấm
**Khám phá trên OpenStreetMap** trên trang Khám phá. Có thể mở thẳng
[Đà Lạt](http://localhost:5173/explore?source=osm&destination_id=78),
[Sa Pa](http://localhost:5173/explore?source=osm&destination_id=66)
và [Phú Quốc](http://localhost:5173/explore?source=osm&destination_id=43).
Thông số URL là ID trong danh mục, giao diện tải danh sách từ API.

## Khởi chạy

Từ thư mục gốc, với stack lakehouse hiện tại, Trino và các bảng đã nạp.
Cấu hình dưới đây dùng các volume có sẵn của dự án. Chỉ build và khởi động
hai dịch vụ ứng dụng. Không cần materialize lại dữ liệu.

```bash
app=(docker compose --env-file .env
  -f infra/compose/compose.lakehouse.yaml
  -f infra/compose/compose.dagster.yaml
  -f infra/compose/compose.app.yaml
  -f infra/compose/compose.reuse-volumes.yaml
  -f infra/compose/compose.osm.yaml)
"${app[@]}" up -d --build --no-deps --wait api frontend
"${app[@]}" ps api frontend
```

Dùng hostname localhost đã cấu hình CORS. [Swagger](http://localhost:8000/docs#/OpenStreetMap)
có sáu endpoint GET. FastAPI đọc snapshot main của bảng liên kết và các ID
snapshot đầu vào trong `geo.inputs` để truy vấn đúng phiên bản đã gán.
Nếu metadata thiếu hoặc Trino không sẵn sàng, API trả 503.

## Thử với curl

```bash
base=http://localhost:8000/api/osm
curl -fsS "$base/destinations" | jq '.items[] | select(.name=="Đà Lạt")'
for id in 78 66 43; do
  curl -fsS "$base/destinations/$id/summary" | jq '{destination_id,total,categories,with_coordinates}'
done
curl -fsS "$base/destinations/78/boundary" | jq '{properties,type:.geometry.type}'
curl -fsS "$base/destinations/37/places" | jq '{total:length, markers:map(select(.latitude != null and .longitude != null))|length}'
curl -fsS "$base/destinations/78/places?category=attraction" | jq length
curl -fsS "$base/places?destination_id=78&category=attraction&limit=30&offset=0" | jq '{total,first:.items[0]}'
curl -fsS "$base/places?destination_id=43&category=accommodation&subcategory=hotel" | jq '.total'
curl -fsSG "$base/places" --data-urlencode 'destination_id=43' --data-urlencode 'search=Dinh Cậu' | jq
curl -fsS "$base/places/way/1491082316?include_geometry=true" | jq '{name,tags,type:.geometry.type}'
curl -i "$base/destinations/67/boundary"
```

- Danh sách chỉ tính `assigned` với ranh giới `approved`. Khi bỏ destination_id,
  API đếm mỗi cặp osm_type và osm_id một lần trên toàn quốc.
- `GET /api/osm/destinations/{destination_id}/places` trả một mảng đầy đủ cho
  một tỉnh hoặc điểm đến. Hỗ trợ category, subcategory và search. Mỗi dòng
  có thông tin thẻ và tọa độ, không kèm tags hay hình học chi tiết.
- Tìm kiếm chuỗi con theo ba trường tên, không phân biệt hoa thường, có dấu.
  Riêng `GET /api/osm/places` có limit mặc định 30, tối đa 100 và offset bắt đầu từ 0. Vượt trang cuối trả
  danh sách rỗng cùng tổng số dòng khớp.
- Chi tiết tra trực tiếp theo loại và ID trong Silver, kể cả đối tượng chưa gán.
  Chỉ thêm GeoJSON khi truyền `include_geometry=true`. Ranh giới chưa duyệt
  hoặc đối tượng không tồn tại trả 404. Tham số sai trả 422.

## Kiểm tra trên trình duyệt

1. Chọn vùng và điểm đến. So sánh các nút nhóm với [SQL đối chiếu](GEOGRAPHY.md).
   Số trên nút là tổng theo nhóm của cả điểm đến. Danh sách hiển thị tổng đã lọc.
2. Chọn Lưu trú, chọn hotel tại Phú Quốc, rồi bấm Đặt lại. Thử tìm Dinh Cậu.
3. Chọn Lâm Đồng. Bản đồ hiển thị mọi kết quả có tọa độ của tỉnh theo bộ lọc.
   Chuyển trang danh sách (30 thẻ mỗi trang) và kiểm tra số marker vẫn giữ nguyên.
   Bấm marker ngoài trang hiện tại để chuyển đến trang chứa thẻ tương ứng.
4. Chọn thẻ để đưa bản đồ tới điểm, hoặc chọn marker để xem thẻ. Bấm Xem chi tiết
   để xem tags và hình học nếu có. Dùng nút cộng, trừ, kéo và Vừa khung điểm đến.
5. Thử tên không tồn tại để xem trạng thái rỗng. Chọn Hạ Long hoặc Móng Cái
   để kiểm tra trạng thái chờ duyệt. Trong DevTools, chặn yêu cầu danh sách,
   sau đó bỏ chặn và bấm Thử lại để xem cách phục hồi khi lỗi.

Bản đồ SVG dùng nền 63 tỉnh năm 2020 của Government of Viet Nam / HDX qua
[geoBoundaries](https://www.geoboundaries.org/api/current/gbHumanitarian/VNM/ADM1/)
(CC BY 3.0 IGO), chưa có lớp đường phố. Dữ liệu địa điểm và ranh giới địa phương
© [OpenStreetMap contributors](https://www.openstreetmap.org/copyright),
trích xuất Geofabrik, ODbL 1.0.
