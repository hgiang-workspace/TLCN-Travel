"""Export the V5 field dictionary and per-Fact schemas; no engine access."""

# Complete dictionary rows and documentation prose remain on one source line.
# ruff: noqa: E501
import json
from pathlib import Path

from scripts.gold.build_conformed_simple import COUNTS, prepare
from scripts.gold.publish_business_analytics import read_csv, read_json
from scripts.gold.publish_simple_analytics import (
    HEADER,
    candidate,
    verify_reconciliation,
)
from scripts.gold.verify_simple_evidence import verify
from travel_intelligence.gold.conformed_simple_contracts import (
    BUSINESS_GRAINS,
    KEYS,
    NAMESPACE,
    REFERENCES,
    TABLES,
    VERSION,
    definitions,
)

DOCUMENT = "docs/tasks/Gold_B2B_Simple_V5_2026-12-02.md"


def accepted_runtime(root):
    """Validate owner receipts and current recipe; never call an engine."""
    if not (root / "artifacts/gold-b2b-v5-smoke.json").exists():
        return None
    inputs, _ = prepare(root, "artifacts/gold-b2b-v4-write.json")
    evidence = verify(
        read_json(root / "artifacts/gold-b2b-v5-write.json"),
        read_json(root / "artifacts/gold-b2b-v5-rerun.json"),
        read_csv(
            root / "artifacts/gold-b2b-v5-counts.csv",
            ["table_name", "records", "unique_keys"],
        ),
        read_csv(
            root / "artifacts/gold-b2b-v5-fk.csv", ["reference_name", "orphan_keys"]
        ),
        read_csv(
            root / "artifacts/gold-b2b-v5-native.csv", ["reference_name", "orphan_keys"]
        ),
        read_csv(root / "artifacts/gold-b2b-v5-queries.csv", ["query_name", "records"]),
        inputs,
    )
    if read_json(root / "artifacts/gold-b2b-v5-smoke.json") != evidence:
        raise ValueError("Owner V5 acceptance differs from current recipe/evidence")
    return evidence


def accepted_serving(root, gold):
    """Cross-check owner API receipt, active pins and prior projection evidence."""
    path = root / "artifacts/api-v5-cutover-smoke.json"
    if gold is None or not path.exists():
        return None
    evidence = read_json(path)
    active = read_json(root / "configs/serving/business_analytics.json")
    expected = {
        "status": "PASS",
        "gold_release_id": gold["gold_release_id"],
        "serving_backend": "conformed_v5",
        "serving_table_count": 6,
        "gold_model_table_count": 16,
        "all_projected_values_reconciled": True,
        "api_values_reconciled": True,
        "weather_points": 63,
        "search_groups": 64,
        "mapped_events": 57,
        "selected_months": 82,
        "api_cutover_performed": True,
        "scope": "search_events_weather_only_other_apis_unchanged",
    }
    if active != candidate(root) or any(
        evidence.get(k) != v for k, v in expected.items()
    ):
        raise ValueError("Owner API V5 receipt differs from active pins")
    backup = Path(evidence["rollback_manifest"]).resolve()
    if not backup.is_relative_to(root):
        raise ValueError("Rollback manifest is outside the workspace")
    previous = read_json(backup)
    if previous["release_id"] != evidence["previous_release_id"]:
        raise ValueError("Previous API release receipt differs")
    projection = verify_reconciliation(
        read_csv(root / "artifacts/api-v5-projections.csv", HEADER), previous, active
    )
    if read_json(root / "artifacts/api-v5-reconcile-smoke.json") != projection:
        raise ValueError("Owner API projection receipt differs")
    return evidence


def diagram(selected, *, fact_centered=False):
    # A per-Fact view shows that Fact's own FK edges. The full warehouse view
    # and field dictionary continue to describe the acknowledged V5 contract.
    shown_references = tuple(
        r for r in REFERENCES if not fact_centered or r[0].startswith("fact_")
    )
    lines = ["erDiagram"]
    for table in TABLES:
        if table.name not in selected:
            continue
        lines.append(f"    {table.name} {{")
        foreign = {
            local for child, local, _, _ in shown_references if child == table.name
        }
        for name, ddl in definitions(table).items():
            dtype = ddl.split()[1].replace("<", "_").replace(">", "")
            if dtype.startswith("DECIMAL"):
                dtype = "DECIMAL"
            roles = [
                role
                for condition, role in (
                    (name in KEYS[table.name], "PK"),
                    (name in foreign, "FK"),
                )
                if condition
            ]
            lines.append(
                f"        {dtype} {name}" + (" " + ",".join(roles) if roles else "")
            )
        lines.append("    }")
    fields = {t.name: definitions(t) for t in TABLES}
    for child, local, parent, _ in shown_references:
        if child in selected and parent in selected:
            cardinality = "||" if "NOT NULL" in fields[child][local] else "o|"
            lines.append(f'    {parent} {cardinality}--o{{ {child} : "{local}"')
    return "\n".join(lines) + "\n"


def main():
    root = Path(__file__).resolve().parents[2]
    acceptance = accepted_runtime(root)
    serving = accepted_serving(root, acceptance)
    fields = {t.name: definitions(t) for t in TABLES}
    for name, keys in KEYS.items():
        if not set(keys) <= fields[name].keys():
            raise ValueError("Missing schema primary-key field")
    for name, grain in BUSINESS_GRAINS.items():
        if not set(grain) <= fields[name].keys():
            raise ValueError("Missing schema grain field")
    for child, local, parent, remote in REFERENCES:
        if local not in fields[child] or remote not in fields[parent]:
            raise ValueError("Missing schema foreign-key endpoint")
    model = {
        "version": VERSION,
        "namespace": "travel." + NAMESPACE,
        "status": "OWNER_VERIFIED_GOLD_AND_SEARCH_EVENTS_WEATHER_PASS"
        if serving
        else (
            "OWNER_VERIFIED_GOLD_MODEL_PASS"
            if acceptance
            else "SOURCE_PREPARED_RUNTIME_NOT_VERIFIED"
        ),
        "owner_acceptance": acceptance,
        "owner_api_acceptance": serving,
        "dimensions": 6,
        "facts": 8,
        "bridges": 2,
        "table_count": len(TABLES),
        "column_count": sum(len(f) for f in fields.values()),
        "foreign_keys": len(REFERENCES),
        "tables": {
            t.name: {
                "columns": fields[t.name],
                "primary_key": KEYS[t.name],
                "grain": BUSINESS_GRAINS.get(t.name, t.grain),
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
    reports = root / "artifacts/reports"
    reports.mkdir(parents=True, exist_ok=True)
    (reports / "gold_conformed_b2b_v5_model.json").write_text(
        json.dumps(model, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    (reports / "gold_conformed_b2b_v5_erd.mmd").write_text(
        diagram(set(fields)), encoding="utf-8"
    )
    individual = reports / "fact_schemas_v5"
    individual.mkdir(parents=True, exist_ok=True)
    text = [
        "# Gold V5 — khía cạnh trong Fact, danh mục hãng vận chuyển dùng chung",
        "",
        "Yêu cầu được owner chấp thuận ngày 02/12/2026: bỏ dim_aspect; giữ danh mục hãng và đổi tên thành dim_transport_operator.",
        "",
        "**16 bảng: 6 Dim, 8 Fact, 2 Bridge. PASS Gold model và chuyển nhóm API Search–Events–Weather sang V5 theo artifacts owner chạy ngày 02/12/2026. Browser visual acceptance chưa kiểm chứng; các API nguồn khác giữ nguyên.**"
        if serving
        else (
            "**16 bảng: 6 Dim, 8 Fact, 2 Bridge. Trạng thái V5: PASS nghiệm thu Gold model theo artifacts owner chạy ngày 02/12/2026; API/UI chưa chuyển sang V5.**"
            if acceptance
            else "**16 bảng: 6 Dim, 8 Fact, 2 Bridge. Trạng thái V5: mã và schema đã chuẩn bị; pytest/Spark/Trino chưa chạy.**"
        ),
        "",
        "## Phạm vi và nguồn vào",
        "",
        "Đọc 17 snapshot V4 đã có receipt WRITE/rerun/count/FK/native/query. V5 kiểm tra các receipt và hash recipe V4 trước khi đọc. Chỉ ghi namespace riêng travel.gold_candidate_conformed_v5; không đổi schema V3/V4 hay serving manifest, không deploy API/frontend. Các bảng cũ được giữ để rollback/đối chiếu.",
        "",
        "PRD và Architecture ở hai đường dẫn gốc AGENTS.md chỉ định hiện chưa có trong workspace. Phạm vi thay đổi dựa trên yêu cầu rõ ràng của owner và contracts V4 đã được kiểm chứng qua artifacts; không thay ADR, công nghệ hay dependency.",
        "",
        "## Hai thay đổi",
        "",
        "| Thành phần | V5 |",
        "|---|---|",
        "| dim_aspect | Bỏ bảng và FK aspect_sk khỏi Fact review aspect |",
        "| fact_review_aspect_snapshot | Thêm aspect_code, aspect_name, taxonomy_version, taxonomy_mapping_fingerprint |",
        "| dim_operator | Đổi tên thành dim_transport_operator; giữ nguyên operator_sk, tên, nguồn, identity_basis |",
        "| fact_transport_offer_snapshot | operator_sk trỏ bảng mới; giá, thời lượng và grain giữ nguyên |",
        "",
        "Sáu Dim: **dim_date, dim_source, dim_geography, dim_keyword, dim_transport_operator, dim_event**. Hai Bridge vẫn là bridge_geography_alias và bridge_video_keyword. Không tái tạo dim_video hay dim_source_place.",
        "",
        "Bốn trường khía cạnh lặp trong Fact thay cho JOIN danh mục. Định danh khía cạnh gồm code + taxonomy version + mapping fingerprint, tránh gộp hai bộ phân loại khác nhau chỉ vì cùng tên/code. Kiểm tra context nhất quán và không bỏ thành viên khía cạnh chưa được biểu diễn trong Fact.",
        "",
        "## Grain và khóa",
        "",
        "PK theo release gồm release_id và mã dòng; riêng dim_date có date_sk toàn cục. Row IDs, source_release_id, lineage, trạng thái chất lượng và các giá trị NULL được giữ. Chỉ cập nhật metadata release/run/version/config/built_at. Không tính lại NLP hoặc measures. FK là ràng buộc logic được pipeline kiểm tra; Iceberg không tự cưỡng chế chúng như cơ sở dữ liệu giao dịch.",
        "",
        "| Fact | Grain trong một release | Dòng dự kiến |",
        "|---|---|---:|",
    ]
    for name, grain in BUSINESS_GRAINS.items():
        text.append(f"| {name} | {', '.join(grain)} | {COUNTS[name]} |")
    if acceptance:
        text += [
            "",
            "## Bằng chứng nghiệm thu owner",
            "",
            f"Release: `{acceptance['gold_release_id']}`.",
            "",
            "Đã đối chiếu WRITE, rerun, 16 count/key, 41 FK không có orphan, 4 kiểm tra định danh nguồn và 10 query grain. Rerun giữ nguyên snapshot; hash recipe hiện tại khớp release. Không cần dựng lại release này nếu đầu vào và code không đổi.",
            "",
            "Receipt: artifacts/gold-b2b-v5-smoke.json; các CSV counts/fk/native/queries và JSON write/rerun cùng tiền tố gold-b2b-v5. Đây là bằng chứng owner thực thi; exporter chỉ đọc và đối chiếu artifacts, không tự chạy Spark/Trino hay gọi API.",
        ]
    if serving:
        text += [
            "",
            "## Nghiệm thu API owner",
            "",
            "Ngày 02/12/2026 lúc 23:09:17 Việt Nam (16:09:17 UTC), owner đã chuyển Search–Events–Weather sang conformed_v5. 73 tests passed; đối chiếu toàn bộ 5.166 weather, 5.248 search và 57 mapped events không đổi giá trị/grain; các API sau deploy trả đúng release, namespace và 6 snapshot pins V5. Kiểm tra danh sách, chuỗi chọn 82 tháng và hai cửa sổ sự kiện đạt.",
            "",
            "Đã đọc đối chiếu artifacts/api-v5-cutover-smoke.json, manifest đang phục vụ và manifest rollback. Không cần chạy lại Gold/cutover nếu đầu vào/code không đổi. Model có 16 bảng; nhóm API này chỉ cần 6 bảng. Không suy ra các API Foody/TripAdvisor/Vexere/TikTok hoặc semantic đã chuyển nguồn. Frontend contract giữ nguyên; trình duyệt chưa kiểm chứng trực quan.",
        ]
    text += [
        "",
        "## Nghiệm thu",
        "",
        "Chạy tại thư mục gốc khi Docker Desktop và Spark/Trino đang hoạt động:",
        "",
        "```powershell",
        "& .\\scripts\\smoke\\rebuild_simple_gold.ps1",
        "```",
        "",
        "Script chạy tests → PLAN → WRITE → 16 count/key, 41 FK, 4 membership, 10 query grain → rerun → receipt gate. Kết quả artifacts/gold-b2b-v5-smoke.json. Đây là lệnh dựng và nghiệm thu Gold model; chuyển API được thực hiện riêng bằng cutover_analytics_v5.ps1.",
        "",
        "## Schema riêng từng Fact",
        "",
        "Mỗi sơ đồ chứa toàn bộ trường Fact và các Dim mà Fact tham chiếu trực tiếp. Chỉ vẽ cạnh FK xuất phát từ Fact, không vẽ thêm cạnh giữa các Dim trong góc nhìn này. Ký hiệu FK trên hình cũng giới hạn ở các FK của Fact; từ điển đầy đủ bên dưới vẫn mô tả contract V5 đã nghiệm thu. Dim cùng tên ở các sơ đồ là cùng một bảng. DECIMAL ở sơ đồ có kiểu DDL đầy đủ trong từ điển bên dưới.",
        "",
    ]
    for name in BUSINESS_GRAINS:
        selected = {name} | {
            parent for child, _, parent, _ in REFERENCES if child == name
        }
        mmd = diagram(selected, fact_centered=True)
        (individual / (name + ".mmd")).write_text(mmd, encoding="utf-8")
        text += [f"### {name}", "", "```mermaid", mmd.rstrip(), "```", ""]
    text += ["## Từ điển đầy đủ 16 bảng", ""]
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
            f"PK: `{', '.join(KEYS[name])}`. Dòng baseline: {COUNTS[name]}.",
            "",
            "| Trường | Kiểu | NULL | Khóa / tham chiếu |",
            "|---|---|---|---|",
        ]
        for field, ddl in fields[name].items():
            roles = ("PK " if field in KEYS[name] else "") + foreign.get(field, "")
            text.append(
                f"| {field} | {ddl.split()[1]} | {'Không' if 'NOT NULL' in ddl else 'Có'} | {roles} |"
            )
        text.append("")
    (root / DOCUMENT).write_text("\n".join(text) + "\n", encoding="utf-8")
    print(
        json.dumps(
            {
                "tables": len(TABLES),
                "dimensions": 6,
                "facts": 8,
                "columns": model["column_count"],
                "foreign_keys": len(REFERENCES),
                "status": model["status"],
                "document": DOCUMENT,
            }
        )
    )


if __name__ == "__main__":
    main()
