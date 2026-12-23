from pathlib import Path

import yaml

from travel_intelligence.gold.blog_entity_resolution import Resolver


def resolver():
    return Resolver(
        yaml.safe_load(Path("configs/matching/blog_entity_resolution.yaml").read_text())
    )


def test_offsets_scope_and_aliases():
    r = resolver()
    recovered = r.recover("Chùa Cổ Lâm", "Cổ Lâm", 5, 11)
    assert recovered == "Chùa Cổ Lâm"
    assert r.recover("Chùa Cổ Lâm", "Cổ Lâm", 0, 6) == "Cổ Lâm"
    for _ in range(2):
        r.add(("a", 1), "x", "e", "article", "Cổ Lâm", recovered, recovered, {})
    for destination in [1, 2]:
        r.add(
            ("a", destination),
            "y",
            "f",
            "other",
            "Cổ Lâm Tự",
            "Cổ Lâm Tự",
            "",
            {"id": "Chùa Cổ Lâm"} if destination == 1 else {},
        )
    a, b, c = r.rows()
    assert a[2] == b[2] != c[2]
    assert a[7] == "id" and c[7] is None and a[-1] == "expanded"
    assert r.key("KDL Suối Mơ") == r.key("Khu du lịch Suối Mơ")


def test_no_generic_or_conflicting_maps():
    r = resolver()
    for n in (
        "Chùa",
        "Bãi biển",
        "Vườn trái cây",
        "Khu du lịch sinh thái vườn trái cây",
    ):
        r.add(("a", 1), n, n, "a", n, n, n, {"id": n})
    for n in ("Cổ Lâm Tự", "Chùa Cổ Lâm"):
        r.add(("a", 1), n, n, "a", n, n, n, {n: n})
    rows = list(r.rows())
    assert all(row[7] is None and not row[8] for row in rows)
    assert [row[-1] for row in rows] == ["generic"] * 4 + ["ambiguous"] * 2


def test_typo_requires_heading_and_unique_local_anchor():
    r = resolver()
    for n in ("Chùa Thiên Đường", "Chùa Thiên Đưòng", "Chùa Thiên Đườnn"):
        r.add(
            ("a", 1),
            n,
            n,
            "a",
            n,
            n,
            n if not n.endswith("n") else "",
            {"id": n} if n.endswith("ường") else {},
        )
    a, b, c = r.rows()
    assert b[-1] == "fuzzy" and a[2] == b[2] != c[2]


def test_prefix_alone_is_not_evidence():
    r = resolver()
    r.add(("a", 1), "c", "e", "a", "thờ", "đền thờ", "", {})
    r.add(("a", 1), "d", "e", "a", "M", "M", "", {})
    assert all(row[-1] == "generic" for row in r.rows())
