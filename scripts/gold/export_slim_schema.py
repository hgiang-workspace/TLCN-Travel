"""Export V4 schema documentation from executable contracts; no engine access."""

# Field-dictionary prose and diagram strings stay readable as whole lines.
# ruff: noqa: E501
import json
from pathlib import Path

from scripts.gold.build_conformed_slim import COUNTS
from travel_intelligence.gold.conformed_slim_contracts import (
    BUSINESS_GRAINS,
    KEYS,
    NAMESPACE,
    REFERENCES,
    TABLES,
    VERSION,
    definitions,
)

DOCUMENT = "docs/tasks/Gold_B2B_Inline_Identities_V4_2026-12-02.md"
REPORT = "artifacts/reports/gold_conformed_b2b_v4_model.json"


def entity(table):
    lines = [f"    {table.name} {{"]
    foreign = {local for child, local, _, _ in REFERENCES if child == table.name}
    for field, definition in definitions(table).items():
        dtype = definition.split()[1].replace("<", "_").replace(">", "")
        marker = ",".join(
            label
            for condition, label in (
                (field in KEYS[table.name], "PK"),
                (field in foreign, "FK"),
            )
            if condition
        )
        lines.append(f"        {dtype} {field}" + (" " + marker if marker else ""))
    return "\n".join([*lines, "    }"])


def diagram(selected):
    lines = ["erDiagram"]
    lines.extend(entity(t) for t in TABLES if t.name in selected)
    grouped = {}
    for child, local, parent, _ in REFERENCES:
        if child in selected and parent in selected:
            grouped.setdefault((child, parent), []).append(local)
    for (child, parent), locals_ in grouped.items():
        nullable = any(
            "NOT NULL" not in definitions(next(t for t in TABLES if t.name == child))[c]
            for c in locals_
        )
        cardinality = "o|" if nullable else "||"
        lines.append(
            f'    {parent} {cardinality}--o{{ {child} : "{", ".join(locals_)}"'
        )
    return "\n".join(lines) + "\n"


def main():
    root = Path(__file__).resolve().parents[2]
    table_map = {t.name: t for t in TABLES}
    fields = {t.name: definitions(t) for t in TABLES}
    # Validate the documentation's key endpoints against the actual descriptors.
    for name, key in KEYS.items():
        if not set(key) <= fields[name].keys():
            raise ValueError("Documented PK has missing fields: " + name)
    for child, local, parent, remote in REFERENCES:
        if local not in fields[child] or remote not in fields[parent]:
            raise ValueError("Documented FK has a missing endpoint")
    for name, grain in BUSINESS_GRAINS.items():
        if not set(grain) <= fields[name].keys():
            raise ValueError("Documented grain has missing fields: " + name)
    model = {
        "design_version": VERSION,
        "namespace": "travel." + NAMESPACE,
        "status": "SOURCE_PREPARED_RUNTIME_NOT_VERIFIED",
        "table_count": len(TABLES),
        "dimensions": 7,
        "facts": 8,
        "bridges": 2,
        "column_count": sum(len(v) for v in fields.values()),
        "reference_count": len(REFERENCES),
        "native_membership_checks": 4,
        "omitted_tables": ["dim_video", "dim_source_place"],
        "tables": {
            t.name: {
                "columns": fields[t.name],
                "primary_key": KEYS[t.name],
                "business_grain": BUSINESS_GRAINS.get(t.name, t.grain),
                "expected_rows_from_pinned_baseline": COUNTS[t.name],
                "foreign_keys": [
                    {"column": local, "table": parent, "target": remote}
                    for child, local, parent, remote in REFERENCES
                    if child == t.name
                ],
            }
            for t in TABLES
        },
    }
    (root / REPORT).parent.mkdir(parents=True, exist_ok=True)
    (root / REPORT).write_text(
        json.dumps(model, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    (root / "artifacts/reports/gold_conformed_b2b_v4_erd.mmd").write_text(
        diagram(set(table_map)), encoding="utf-8"
    )
    per_fact = root / "artifacts/reports/fact_schemas_v4"
    per_fact.mkdir(parents=True, exist_ok=True)
    text = [
        "# Gold V4 — bỏ Dim video và cơ sở nguồn",
        "",
        "Yêu cầu ngày 02/12/2026: bỏ `dim_video` và `dim_source_place`, giữ đúng grain nghiệp vụ. **17 bảng: 7 Dim, 8 Fact, 2 Bridge.**",
        "",
        "**Trạng thái: đã chuẩn bị mã và schema; chưa chạy pytest/Spark/Trino V4.** V3 đã nghiệm thu tiếp tục phục vụ API. V4 dùng namespace riêng `travel.gold_candidate_conformed_v4`; không sửa dữ liệu hay manifest đang phục vụ.",
        "",
        "## Thay đổi",
        "",
        "| Bỏ bảng | Thông tin được giữ ở đâu | Định danh dùng khi phân tích |",
        "|---|---|---|",
        "| dim_source_place | fact_place_observation, fact_review_corpus_snapshot, fact_review_aspect_snapshot: tên, loại, địa chỉ, tỉnh nguồn, tọa độ, URL | (source_sk, source_place_key) |",
        "| dim_video | fact_video_observation, fact_comment_occurrence: nền tảng, ID, mô tả, tác giả video, hashtags, URL, trạng thái ngày đăng | (source_sk, platform, source_video_id) |",
        "| FK video_sk trong bridge_video_keyword | Giữ nền tảng + ID video nguồn ngay trong Bridge | Cùng bộ định danh video ở trên |",
        "",
        "Không tạo Dim thay thế. Bảy Dim còn lại: **dim_date, dim_source, dim_geography, dim_keyword, dim_aspect, dim_operator, dim_event**. Các Fact dùng lại các Dim này tùy nghiệp vụ. Không tạo Fact riêng cho mỗi biểu đồ.",
        "",
        "Đổi lại, thuộc tính cơ sở/video lặp trong nhiều dòng Fact. Builder kiểm tra tính nhất quán theo định danh nguồn trong một release. Không coi `source_place_key` trùng giữa Foody và TripAdvisor là cùng cơ sở. `source_sk` vẫn tham chiếu nguồn dữ liệu, không phải mã cơ sở.",
        "",
        "`source_place_sk` và `video_sk` của Gold không còn trong schema V4. `source_video_sk` ở Fact bình luận vẫn là lineage của Silver, không phải FK đến Dim đã bỏ. `author_raw` là tác giả bình luận; `video_author_raw` là tác giả video. Ngày đăng bình luận thiếu vẫn thiếu; không lấy ngày video/crawl thay thế.",
        "",
        "`place_latitude/place_longitude/place_source_url` là context cơ sở từ Dim cũ; `latitude/longitude/source_url` vốn có ở Fact quan sát giữ nguyên vai trò quan sát. Không âm thầm ghi đè hai bộ thuộc tính.",
        "",
        "## Khóa, grain và đối chiếu",
        "",
        f"Schema có **{model['column_count']} cột, {len(REFERENCES)} tham chiếu FK và 4 kiểm tra membership định danh nguồn**. PK của các bảng theo release là `(release_id, row_sk)` như từ điển bên dưới; `dim_date` có PK toàn cục `date_sk`.",
        "",
        "V4 đọc 19 snapshot Gold V3 đã nghiệm thu, vẫn lưu manifest và 17 đầu vào Silver gốc trong build_inputs. Mã dòng được giữ trong phạm vi release V4; chỉ đổi metadata release/run/version/config/built_at và thay hai FK bằng context tương ứng. Không cào, phân tích NLP hay tính lại measures ở bước này. Các khóa date/source/geography/keyword/aspect/operator/event còn lại giữ nguyên.",
        "",
        "Không JOIN hai Fact atomic chỉ bằng mã video/cơ sở rồi SUM: đó có thể là quan hệ nhiều–nhiều. Chọn một observation mới nhất/video trước khi tổng hợp tương tác; dùng EXISTS hoặc tập video DISTINCT để lọc theo Bridge. Tỷ lệ khía cạnh dùng corpus_id và tổng hợp mẫu số riêng theo cơ sở/corpus, tránh nhân số review qua nhiều aspect.",
        "",
        "Bốn kiểm tra membership: Bridge video → tập định danh video; bình luận → tập định danh video; corpus → tập cơ sở; aspect → tập (cơ sở, corpus). Đây là kiểm tra sự tồn tại qua tập khóa DISTINCT, không khai báo FK giả đến một Fact có nhiều observation.",
        "",
        "## Chạy một lần trên máy owner",
        "",
        "Docker Desktop và các dịch vụ Spark/Trino phải đang chạy. Đứng tại thư mục gốc dự án:",
        "",
        "```powershell",
        "& .\\scripts\\smoke\\rebuild_slim_gold.ps1",
        "```",
        "",
        "Lệnh chạy tests → PLAN → WRITE namespace V4 → Trino count/key/FK/membership/query grain → rerun → kiểm tra receipt. Kết quả cuối ở `artifacts/gold-b2b-v4-smoke.json`. Không đổi API, frontend hoặc Gold serving. Chưa chạy lệnh thì chưa thể coi V4 đã nghiệm thu.",
        "",
        "## Grain và số dòng dự kiến",
        "",
        "| Fact | Khóa grain nghiệp vụ trong một release | Dòng baseline |",
        "|---|---|---:|",
    ]
    for name, grain in BUSINESS_GRAINS.items():
        text.append(f"| {name} | {', '.join(grain)} | {COUNTS[name]} |")
    text += [
        "",
        "## Schema riêng từng Fact",
        "",
        "Mỗi sơ đồ gồm đầy đủ trường của Fact và các Dim có FK trực tiếp. Nhãn cạnh ghi tên FK. Chú ý PK/FK trong sơ đồ là ràng buộc logic được pipeline kiểm chứng, không phải ràng buộc giao dịch do Iceberg tự cưỡng chế.",
        "",
    ]
    for name in BUSINESS_GRAINS:
        selected = {name} | {
            parent for child, _, parent, _ in REFERENCES if child == name
        }
        mmd = diagram(selected)
        (per_fact / (name + ".mmd")).write_text(mmd, encoding="utf-8")
        text += [f"### {name}", "", "```mermaid", mmd.rstrip(), "```", ""]
    text += [
        "## Từ điển đầy đủ 17 bảng",
        "",
        "NULL được giữ nguyên; không thay số thiếu bằng 0.",
        "",
    ]
    for table in TABLES:
        name = table.name
        foreign = {
            local: f"{parent}.{remote}"
            for child, local, parent, remote in REFERENCES
            if child == name
        }
        text += [
            f"### {name}",
            "",
            f"PK: `{', '.join(KEYS[name])}`. Số dòng baseline: **{COUNTS[name]}**.",
            "",
            "| Trường | Kiểu | Cho phép NULL | Khóa / tham chiếu |",
            "|---|---|---|---|",
        ]
        for field, definition in fields[name].items():
            role = ("PK " if field in KEYS[name] else "") + foreign.get(field, "")
            text.append(
                f"| {field} | {definition.split()[1]} | {'Không' if 'NOT NULL' in definition else 'Có'} | {role} |"
            )
        text.append("")
    (root / DOCUMENT).write_text("\n".join(text) + "\n", encoding="utf-8")
    print(
        json.dumps(
            {
                "status": model["status"],
                "tables": len(TABLES),
                "columns": model["column_count"],
                "foreign_keys": len(REFERENCES),
                "document": DOCUMENT,
            },
            ensure_ascii=True,
        )
    )


if __name__ == "__main__":
    main()
