"""Export the current business-process model and field dictionary; no engine IO."""

# Documentation prose is intentionally kept as whole template strings.
# ruff: noqa: E501

import argparse
import hashlib
import json
import re
from datetime import datetime, timezone
from pathlib import Path

from scripts.gold.publish_business_analytics import read_csv, read_json, verify_evidence
from travel_intelligence.common.analytics_release import COUNTS
from travel_intelligence.gold.conformed_compact_contracts import (
    BUSINESS_GRAINS,
    KEYS,
    NAMESPACE,
    REFERENCES,
    TABLES,
    VERSION,
    definitions,
)

USES = {
    "fact_search_interest_monthly": (
        "Nhu cầu tìm kiếm",
        "Xu hướng, mùa vụ, tìm kiếm quanh sự kiện, đối chiếu thời tiết",
        "interest_score: không cộng qua tháng hoặc normalization group; không chuẩn hóa lại theo bộ lọc",
    ),
    "fact_weather_monthly": (
        "Bối cảnh thời tiết",
        "Thời tiết theo tháng, đối chiếu Search, bối cảnh sự kiện",
        "rain_sum_mm: tổng trong một tháng tại một điểm; temperature_mean_c: dùng tổng nhiệt/ngày hợp lệ khi gộp thời gian, không AVG các trung bình; không coi là trung bình diện tích tỉnh",
    ),
    "fact_place_observation": (
        "Quan sát cơ sở theo nguồn",
        "Bản đồ Foody, khoảng giá, rating, phân bố cơ sở",
        "Giá/rating là thuộc tính đo tại quan sát; không SUM giá/rating, không trộn thang rating. Khi đếm cơ sở phải DISTINCT source_place_sk trong scope nguồn",
    ),
    "fact_review_corpus_snapshot": (
        "Độ phủ corpus review",
        "Số review đủ điều kiện, cơ sở có review, mẫu số tỷ lệ khía cạnh",
        "eligible_review_count: cộng một lần/cơ sở/corpus; không cộng nhiều phiên bản corpus hoặc nhân qua aspect",
    ),
    "fact_review_aspect_snapshot": (
        "Khía cạnh được nhắc đến",
        "Số review/mentions theo aspect; so sánh địa phương; tỷ lệ đề cập",
        "aspect_review_count và mention_count là hai cách đếm; một review có thể ở nhiều aspect. Mẫu số lấy từ corpus aggregate riêng, không SUM mẫu số lặp trên các aspect",
    ),
    "fact_transport_offer_snapshot": (
        "Offer vận chuyển",
        "Giá vé, thời lượng, hãng, phương tiện, điểm đến",
        "MIN(price_vnd) và MIN(duration_min) có thể thuộc hai offer khác nhau; không coi danh sách đã screening là toàn bộ thị trường",
    ),
    "fact_video_observation": (
        "Quan sát tương tác video",
        "Video mới nhất, phân bố tương tác, mức tập trung, cohort từ khóa/tỉnh",
        "Counter tích lũy: chọn đúng một observation/video trước aggregate; không cộng các snapshots hoặc JOIN bridge làm nhân counter; keyword target không phải vị trí video",
    ),
    "fact_comment_occurrence": (
        "Bình luận đã khử trùng theo nguồn",
        "Độ phủ bình luận, bằng chứng, đầu vào tần suất từ/cohort/wordcloud",
        "COUNT DISTINCT comment_occurrence_sk/video_sk sau lọc membership; không SUM các tỉnh chồng lấn thành tổng toàn quốc; không có ngày đăng nên không vẽ monthly comments",
    ),
}

DIMENSIONS = {
    "dim_date": "Một ngày lịch dùng chung; tháng trỏ YYYYMM01; có nhiều vai trò ngày nhưng chỉ một bảng lịch.",
    "dim_source": "Nguồn dữ liệu được quản trị; không đồng nghĩa cơ sở hoặc provider của một event.",
    "dim_geography": "Đơn vị địa lý có level/version/basis. Không ép travel area và tỉnh lịch sử thành cùng một khóa khi chưa có mapping.",
    "dim_keyword": "Từ khóa truy vấn theo chính sách chuẩn hóa literal; dùng chung Search và video keyword Bridge.",
    "dim_source_place": "Cơ sở theo nguồn; dùng chung ba Facts cơ sở/corpus/aspect. Không khẳng định đã hợp nhất cơ sở xuyên nguồn.",
    "dim_aspect": "Khía cạnh và taxonomy/mapping version; không phải nhãn hài lòng.",
    "dim_operator": "Hãng/đoàn tàu được nhận diện trong phạm vi nguồn; dùng cho cả giá và thời lượng.",
    "dim_event": "Mỗi lần tổ chức sự kiện: tên, loại, địa phương, khoảng ngày và nguồn. Cùng source_event_id có thể có nhiều occurrence rows.",
    "dim_video": "Định danh và mô tả video dùng chung cho lịch sử tương tác, bình luận và Bridge từ khóa.",
}


def model():
    tables = {}
    for table in TABLES:
        columns = []
        for name, definition in definitions(table).items():
            columns.append(
                {
                    "name": name,
                    "type": definition.split()[1],
                    "nullable": "NOT NULL" not in definition,
                }
            )
        references = [
            {"column": local, "table": parent, "target": remote}
            for child, local, parent, remote in REFERENCES
            if child == table.name
        ]
        tables[table.name] = {
            "kind": "fact"
            if table.name.startswith("fact_")
            else "bridge"
            if table.name.startswith("bridge_")
            else "dimension",
            "grain": table.grain,
            "expected_rows_from_pinned_baseline": COUNTS[table.name],
            "columns": columns,
            "primary_key": list(KEYS[table.name]),
            "unique_keys": [list(BUSINESS_GRAINS[table.name])]
            if table.name in BUSINESS_GRAINS
            else [["source_sk", "source_occurrence_id"]]
            if table.name == "dim_event"
            else [],
            "foreign_keys": references,
        }
    return {
        "design_version": VERSION,
        "namespace": "travel." + NAMESPACE,
        "status": "SOURCE_PREPARED_RUNTIME_NOT_VERIFIED",
        "design_basis": "business_process_grain_and_conformed_dimensions_not_chart",
        "table_count": len(tables),
        "column_count": sum(len(t["columns"]) for t in tables.values()),
        "reference_count": len(REFERENCES),
        "tables": tables,
    }


def accepted_runtime():
    """Read owner evidence only; never query engines or execute the workflow."""
    smoke_path = Path("artifacts/business-analytics-smoke.json")
    if not smoke_path.exists():
        return None
    smoke = read_json(smoke_path)
    if smoke.get("status") != "PASS":
        return None
    write = read_json("artifacts/gold-b2b-v3-write.json")
    manifest = verify_evidence(
        write,
        read_json("artifacts/gold-b2b-v3-rerun.json"),
        read_csv(
            "artifacts/gold-b2b-v3-counts.csv", ["table_name", "records", "unique_keys"]
        ),
        read_csv("artifacts/gold-b2b-v3-fk.csv", ["reference_name", "orphan_keys"]),
        read_csv("artifacts/gold-b2b-v3-queries.csv", ["query_name", "records"]),
    )
    if (
        smoke.get("gold_release_id") != manifest["release_id"]
        or smoke.get("serving_backend") != "conformed_v3"
        or read_json("configs/serving/business_analytics.json") != manifest
        or any(
            hashlib.sha256(Path(p).read_bytes()).hexdigest() != value
            for p, value in write["build_inputs"]["code_sha256"].items()
        )
    ):
        raise ValueError(
            "Owner acceptance does not match current recipe and serving pins"
        )
    return smoke


def entity(table, *, complete=True):
    fields = definitions(table)
    if not complete:
        selected = set(KEYS[table.name]) | {
            "calendar_date",
            "source_id",
            "source_name",
            "geo_id",
            "geo_name",
            "geography_version",
            "keyword_text",
            "place_name_raw",
            "aspect_name",
            "operator_display_name",
            "source_video_id",
            "content_url",
        }
        fields = {k: v for k, v in fields.items() if k in selected}
    lines = [f"    {table.name} {{"]
    for name, definition in fields.items():
        kind = re.sub(r"[^a-zA-Z0-9_]", "_", definition.split()[1])
        keys = ["PK"] if name in KEYS[table.name] else []
        if any(
            child == table.name and local == name for child, local, _, _ in REFERENCES
        ):
            keys.append("FK")
        key = " " + ", ".join(keys) if keys else ""
        lines.append(f"        {kind} {name}{key}")
    return "\n".join([*lines, "    }"])


def fact_erd(name):
    """One Fact with complete fields and its real shared dependencies."""
    by_name = {t.name: t for t in TABLES}
    if name not in BUSINESS_GRAINS:
        raise ValueError("Expected a business Fact")
    visible = {name, *(parent for child, _, parent, _ in REFERENCES if child == name)}
    if name == "fact_search_interest_monthly":
        visible.add("dim_event")
    if name in {"fact_video_observation", "fact_comment_occurrence"}:
        visible.update({"bridge_video_keyword", "dim_keyword", "dim_geography"})
    rows = ["erDiagram", entity(by_name[name])]
    rows.extend(entity(t) for t in TABLES if t.name in visible and t.name != name)
    for child, local, parent, _ in REFERENCES:
        if child in visible and parent in visible:
            link = (
                "||..o{"
                if "NOT NULL" in definitions(by_name[child])[local]
                else "o|..o{"
            )
            rows.append(f'    {parent} {link} {child} : "{local}"')
    if name == "fact_search_interest_monthly":
        rows.append(
            '    dim_event }o..o{ fact_search_interest_monthly : "geography and interval context - not FK"'
        )
    return "\n".join(rows) + "\n"


def erd():
    rows = ["erDiagram", *(entity(t) for t in TABLES)]
    lookup = {t.name: t for t in TABLES}
    for child, local, parent, _ in REFERENCES:
        link = "||..o{" if "NOT NULL" in definitions(lookup[child])[local] else "o|..o{"
        rows.append(f'    {parent} {link} {child} : "{local}"')
    rows.append(
        '    dim_event }o..o{ fact_search_interest_monthly : "reported geography and interval context"'
    )
    rows.append(
        '    dim_event }o..o{ fact_weather_monthly : "reported interval and selected point context"'
    )
    return "\n".join(rows) + "\n"


def document(data):
    accepted = data.get("owner_runtime_acceptance")
    lines = [
        "# Gold theo nghiệp vụ — Fact và Dimension dùng chung",
        "<!-- BUSINESS-PROCESS-GOLD-V3: generated from executable contracts -->",
        "",
        "Ngày 02/12/2026. Owner yêu cầu xây lại toàn bộ Fact–Dim theo nghiệp vụ.",
        (
            "**Trạng thái: PASS cho toàn bộ Gold Fact–Dim và chuyển nhóm API Search–Events–Weather, theo bằng chứng owner chạy. Browser visual acceptance chưa kiểm chứng; các API nguồn khác giữ nguyên.**"
            if accepted
            else "**Trạng thái: code/schema đã chuẩn bị; Spark/Trino và chuyển serving chưa kiểm chứng.**"
        ),
        "",
        f"Mô hình hiện tại: **{data['table_count']} bảng, 9 Dim, 8 Fact, 2 Bridge; {data['column_count']} cột, {data['reference_count']} quan hệ FK**.",
        "Số bảng vẫn là 19 nhưng cấu trúc đã đổi: bỏ Fact sự kiện riêng, đưa occurrence context vào dim_event; bổ sung Fact bình luận atomic thay vì chỉ giữ các aggregate theo biểu đồ.",
        "dim_weather_point và dim_trends_request đã bỏ; các thuộc tính context vẫn được bảo toàn trong Fact tháng. Không có dim_month/entity/domain/transport_mode riêng.",
        "",
        "## 1. Mô hình phục vụ nghiệp vụ",
        "",
        "| Nghiệp vụ | Fact | Nhiều phân tích dùng chung |",
        "|---|---|---|",
    ]
    for name, (label, uses, _) in USES.items():
        lines.append(f"| {label} | {name} | {uses} |")
    lines.extend(
        [
            "",
            "## 2. Search kết hợp Event và Weather",
            "",
            "```mermaid",
            "flowchart LR",
            "  DD[dim_date] --> FS[fact_search_interest_monthly]",
            "  DG[dim_geography] --> FS",
            "  DK[dim_keyword] --> FS",
            "  DS[dim_source] --> FS",
            "  DE[dim_event: một lần tổ chức] -. cùng địa phương và khoảng ngày .-> FS",
            "  DD --> FW[fact_weather_monthly]",
            "  DS --> FW",
            "  FW -. cùng tháng và điểm nguồn được chọn .-> FS",
            "```",
            "",
            "Đường nét đứt là liên hệ phân tích, không phải FK một-một. Backend giữ một dòng Search/group/tháng và kèm danh sách event. Không gán một event_sk tùy ý vào Search; không JOIN event raw rồi SUM interest_score.",
            "Mỗi sự kiện có một row dim_event ở grain source occurrence. Nếu cùng sự kiện tổ chức lại, có thêm row; không ghi đè edition cũ. Ngày/địa lý/precision unverified giữ nguyên. Nếu sau này có chi phí, doanh thu hoặc attendance, mới thiết kế Fact đo lường sự kiện ở grain đã xác định.",
            "",
            "## 3. Dimension và vai trò",
            "",
            "| Dim | Ý nghĩa và tái sử dụng |",
            "|---|---|",
        ]
    )
    lines.extend(f"| {name} | {meaning} |" for name, meaning in DIMENSIONS.items())
    lines.extend(
        [
            "",
            "Hai Bridge giữ quan hệ có căn cứ: bridge_geography_alias (nhãn/role/version → geography), bridge_video_keyword (video ↔ từ khóa thu thập và target địa lý). Không tạo Bridge Search–Event vật lý khi chưa cần; quan hệ thời gian tính ở query.",
            "",
            "## 4. Grain và cách cộng số đo",
            "",
        ]
    )
    for name, (label, _, measures) in USES.items():
        lines.extend(
            [
                f"### {label}",
                "",
                f"`{name}` — một dòng theo: `{' × '.join(BUSINESS_GRAINS[name])}` trong một release.",
                "",
                measures,
                "",
            ]
        )
    lines.extend(
        [
            "## 5. Vì sao corpus và aspect vẫn riêng",
            "",
            "Corpus là một mẫu số theo cơ sở/corpus; aspect còn có khía cạnh và generation. Một corpus có nhiều aspect rows, nên JOIN rồi SUM eligible_review_count sẽ nhân mẫu số. Khi tính tỷ lệ, aggregate corpus và aspect riêng về cùng địa lý/corpus scope rồi mới ghép. Việc giữ hai grain không có nghĩa mỗi biểu đồ có một Fact.",
            "",
            "Quan sát giá/rating cũng không phải corpus review. Không gộp chỉ vì dữ liệu hiện tại có thể tình cờ gần một-một; nhiều lần quan sát hoặc corpus tương lai phải được phân biệt.",
            "",
            "## 6. TikTok và các bảng phục vụ wordcloud",
            "",
            "fact_comment_occurrence giữ toàn bộ 13.241 bình luận đã dedup của snapshot nguồn, kể cả emoji-only, theo video có bằng chứng. Không có ngày đăng trong nguồn, không gán ngày crawl làm ngày đăng. dim_video dùng chung cho Fact bình luận, Fact tương tác và Bridge thu thập.",
            "Wordcloud/tần suất là kết quả batch NLP dẫn xuất từ corpus bình luận: giữ phủ định, đếm DISTINCT comment/video và xem bằng chứng. Các bảng tần suất theo cohort là serving marts, không phải mô hình Fact gốc cho từng biểu đồ. Chưa thay model NLP hoặc tự chuyển các API wordcloud cũ; chúng tiếp tục dùng mart đã pin đến khi nghiệm thu serving tương ứng.",
            "",
            "## 7. Schema từng Fact và Dim dùng chung",
            "",
            "Mỗi sơ đồ có đầy đủ cột của Fact và các Dim/Bridge xuất hiện, ký hiệu PK/FK và vai trò khóa. Dim dùng chung có cùng bộ trường ở mọi sơ đồ; không tạo bản sao vật lý. Event–Search là liên hệ phân tích, không phải FK. Khi JOIN các bảng có scope release, release_id phải khớp. Video/comment nối target địa lý qua Bridge, không có FK geography trực tiếp trên hai Facts này.",
            "",
        ]
    )
    for name in USES:
        lines.extend(
            [
                f"### {name}",
                "",
                f"[Mở sơ đồ Mermaid riêng](../../artifacts/reports/fact_schemas/{name}.mmd)",
                "",
                "```mermaid",
                fact_erd(name).rstrip(),
            ]
        )
        lines.extend(["```", ""])
    lines.extend(["## 8. Từ điển đầy đủ các bảng", ""])
    for name, table in data["tables"].items():
        lines.extend(
            [
                f"### {name}",
                "",
                f"Grain: {table['grain']}.",
                (
                    f"Số dòng đã đối chiếu Spark/Trino: {table['expected_rows_from_pinned_baseline']} (release được nghiệm thu ở mục 9)."
                    if accepted
                    else f"Baseline dự kiến từ input pins: {table['expected_rows_from_pinned_baseline']} dòng; chưa phải kết quả runtime v3."
                ),
                "",
                "| Trường | Kiểu | Cho phép NULL | Khóa/vai trò |",
                "|---|---|---|---|",
            ]
        )
        foreign = {
            r["column"]: f"FK → {r['table']}.{r['target']}"
            for r in table["foreign_keys"]
        }
        for col in table["columns"]:
            roles = (["PK"] if col["name"] in table["primary_key"] else []) + (
                [foreign[col["name"]]] if col["name"] in foreign else []
            )
            lines.append(
                f"| {col['name']} | {col['type']} | {'Có' if col['nullable'] else 'Không'} | {'; '.join(roles)} |"
            )
        lines.append("")
    lines.extend(
        [
            "## 9. Thực hiện và kiểm chứng",
            "",
            (
                "Builder scripts.gold.build_conformed_compact đã dựng mô hình từ 17 input Silver snapshots đã pin; bằng chứng WRITE/Trino/rerun và serving tại mục 10. V1/v2 không bị DROP/ALTER."
                if accepted
                else "Builder scripts.gold.build_conformed_compact dựng toàn bộ mô hình từ 17 input Silver snapshots đã pin. V1/v2 và nguồn phục vụ hiện tại không bị DROP/ALTER. Chưa có báo cáo PLAN/WRITE v3 lúc chỉnh thiết kế này; sửa candidate chưa công bố thay vì xếp thêm một namespace cho cùng một ý tưởng."
            ),
            "Có 10 analytical query recipes dùng lại các Facts ở artifacts/reports/gold_conformed_b2b_v3_model.json và WRITE report: search, event context, weather, place observations, corpus, aspect, transport, video history/latest và comments. Không tạo bảng vật lý cho mỗi recipe. Query count checks phải giữ đúng grain.",
            "",
            (
                "Lệnh dựng lại mô hình để tham khảo; không cần chạy lại release đã nghiệm thu nếu chưa có thay đổi code/input:"
                if accepted
                else "Owner chạy một lệnh tại repository root khi stack hiện tại hoạt động:"
            ),
            "",
            "```powershell",
            "& .\\scripts\\smoke\\rebuild_business_analytics.ps1 -BuildGold -GoldOnly",
            "```",
            "",
            "Lệnh này chỉ xây và kiểm chứng toàn bộ Fact–Dim: targeted tests, Spark PLAN/WRITE/readback, Trino 19 count/key checks + 50 FK checks + 10 business query checks và rerun không đổi snapshot. Không dựng frontend hay chuyển API. Khi cần kiểm chuyển Search–Event–Weather, chạy lại với -Deploy thay -GoldOnly. Các API Foody/TripAdvisor/transport/social chưa tự chuyển nguồn trong bước xây model. Semantic/Qdrant giữ nguyên.",
            "Nếu một schema v3 cũ đã tồn tại khác candidate này, builder dừng trước WRITE; không tự ALTER hoặc xóa để vượt lỗi. PRD/Architecture target paths vẫn thiếu; scope dựa theo yêu cầu owner và contracts/pins hiện có.",
            "",
            "Task: GOLD-BUSINESS-MODEL. Status: PARTIAL — code/schema/static audit; runtime NOT VERIFIED.",
            "Changed files: compact contracts/projector/builder, query recipes, manifest/publisher, tests, schema exports và tài liệu này.",
            "Architecture/contract impact: dim_event chuyển sang occurrence grain; thêm comment Fact; không thay engine/dependency hoặc dữ liệu cũ.",
            "Risks: date precision, source-label geography, review posted dates và TikTok collection targets vẫn giữ giới hạn nguồn.",
            "Next proposed task: owner chạy một lệnh kiểm chứng ở trên; không coi ghi file là pipeline đã chạy.",
            "",
        ]
    )
    if accepted:
        lines.extend(
            [
                "## 10. Bằng chứng nghiệm thu thực tế",
                "",
                f"Owner smoke PASS lúc {accepted['checked_at_utc']} (UTC); release `{accepted['gold_release_id']}`.",
                "Đã đọc và đối chiếu các file WRITE/rerun, count/FK/query CSV và manifest hiện tại. Cả 19 bảng có count/unique key đúng; 50 FK bằng 0; 10 query recipes giữ grain. Rerun cùng release, tất cả already_present và không đổi row count/snapshot. Hash recipe hiện tại khớp WRITE.",
                "API live: conformed_v3; 63 điểm thời tiết, 64 chuỗi tìm kiếm, 57 mapped event occurrences; chuỗi được chọn có 82 tháng. API values reconciliation và frontend build đạt. dim_event giữ toàn bộ 58 occurrences, bao gồm một unresolved; Fact comment giữ 13.241 rows.",
                "Phạm vi đã chuyển phục vụ: Search–Events–Weather. API Foody/TripAdvisor/Vexere/TikTok/wordcloud và semantic chưa đổi nguồn. browser_visual_verified=false, không coi container Started là nghiệm thu hình ảnh.",
                "Bằng chứng: artifacts/business-analytics-smoke.json; artifacts/gold-b2b-v3-write.json; artifacts/gold-b2b-v3-rerun.json; artifacts/gold-b2b-v3-{counts,fk,queries}.csv.",
                "",
                "Task: GOLD-BUSINESS-MODEL-ACCEPTANCE. Status: PASS cho Gold model và scoped serving; visual acceptance NOT VERIFIED.",
                "Changed files: schema metadata/tài liệu được cập nhật trạng thái; không sửa recipe đã nghiệm thu hoặc ghi dữ liệu.",
                "Verification: exporter chỉ đọc owner evidence và chạy verify_evidence; không chạy lại tests/Spark/Trino/HTTP. Owner trước đó báo 81 tests passed.",
                "Architecture/contract impact: none ở bước nghiệm thu; giữ nguyên release đã PASS.",
                "Risks and blockers: browser chưa kiểm; các serving khác chưa chuyển nguồn.",
                "Next proposed task: kiểm trực quan ba biểu đồ đã chuyển trước khi mở increment serving nguồn khác.",
                "",
            ]
        )
        lines = [
            line.replace(
                "Task: GOLD-BUSINESS-MODEL. Status: PARTIAL — code/schema/static audit; runtime NOT VERIFIED.",
                "Task: GOLD-BUSINESS-MODEL. Status: PASS cho model; bằng chứng nghiệm thu tại mục 10.",
            ).replace(
                "Next proposed task: owner chạy một lệnh kiểm chứng ở trên; không coi ghi file là pipeline đã chạy.",
                "Next proposed task: kiểm giao diện của nhóm đã chuyển; không cần dựng lại Gold release đã nghiệm thu.",
            )
            for line in lines
        ]
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--design-path",
        type=Path,
        default=Path("docs/tasks/Gold_Conformed_Redesign_2026-12-01.md"),
    )
    args = parser.parse_args()
    data = model()
    acceptance = accepted_runtime()
    if acceptance:
        data["status"] = "OWNER_GOLD_AND_SCOPED_SERVING_VERIFIED"
        data["owner_runtime_acceptance"] = acceptance
    output = Path("artifacts/reports")
    output.mkdir(parents=True, exist_ok=True)
    if (
        args.design_path.exists()
        and "BUSINESS-PROCESS-GOLD-V3"
        not in args.design_path.read_text(encoding="utf-8-sig")
    ):
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        (output / f"gold-design-before-business-{stamp}.md").write_bytes(
            args.design_path.read_bytes()
        )
    (output / "gold_conformed_b2b_v3_model.json").write_text(
        json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    (output / "gold_conformed_b2b_v3_erd.mmd").write_text(erd(), encoding="utf-8")
    fact_output = output / "fact_schemas"
    fact_output.mkdir(parents=True, exist_ok=True)
    for name in BUSINESS_GRAINS:
        (fact_output / f"{name}.mmd").write_text(fact_erd(name), encoding="utf-8")
    args.design_path.parent.mkdir(parents=True, exist_ok=True)
    args.design_path.write_text(document(data), encoding="utf-8")
    print(
        json.dumps(
            {
                "tables": data["table_count"],
                "columns": data["column_count"],
                "references": data["reference_count"],
                "engine_queries_executed": 0,
            }
        )
    )


if __name__ == "__main__":
    main()
