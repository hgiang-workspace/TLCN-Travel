from travel_intelligence.silver import blog, blog_ner
from collections import Counter, defaultdict
import difflib, re, logging, json, sys

logging.disable(logging.WARNING)
from travel_intelligence.api.database import TrinoDatabase
from travel_intelligence.api.config import ApiSettings

db = TrinoDatabase(ApiSettings.from_env())
new = {
    r["chunk_id"]: r
    for r in db.fetch_all(
        "select article_id,chunk_index,chunk_id,section_title,content,title from travel.silver_v2.blog_articles_chunk"
    )
}
assert len(new) == 3025

old = {
    r["chunk_id"]: r
    for r in map(
        json.loads, open("/opt/dagster/ner/annotated/blog_articles_chunk_all.jsonl")
    )
}
src, _ = blog_ner.validate([json.dumps(r) for r in old.values()], old)
fields = (
    "chunk_id",
    "entity_type",
    "entity_text",
    "source",
    "start_offset",
    "end_offset",
)


def key(e):
    return tuple(e[k] for k in fields)


assert Counter(map(key, src)) == Counter(
    map(
        key,
        db.fetch_all(
            "select " + ",".join(fields) + " from travel.silver_v2.blog_chunk_entities"
        ),
    )
)
by = defaultdict(list)
for e in src:
    by[e["chunk_id"]].append(e)


def grouped(d):
    out = defaultdict(list)
    for r in sorted(d.values(), key=lambda r: r["chunk_index"]):
        out[r["article_id"]].append(r)
    return out


before, after = grouped(old), grouped(new)
st = Counter()
dest = defaultdict(list)
bad = []


def joined(rows):
    text = ""
    offsets = {}
    for r in rows:
        offsets[r["chunk_id"]] = len(text)
        text += r["content"] + "\n\n"
    return text, offsets


def align(a, b):
    ta, oa = joined(a)
    tb, ob = joined(b)

    def split(text):
        return [
            (m.start(), l)
            for m in re.finditer(r"[^\n]+", text)
            if (l := blog.clean_lines(m[0], Counter()))
        ]

    aa = split(ta)
    bb = split(tb)
    mapping = {}
    for x, y, n in difflib.SequenceMatcher(
        None, [m[1] for m in aa], [m[1] for m in bb], autojunk=False
    ).get_matching_blocks():
        for j in range(n):
            i, l = aa[x + j]
            z = bb[y + j][0]
            mapping.update(zip(range(i, i + len(l)), range(z, z + len(l))))
    return mapping, oa, ob


for aid, a in before.items():
    b = after[aid]
    mp, oa, ob = align(a, b)
    for r in a:
        k = r["chunk_id"]
        for e in by[k]:
            field = e["source"]
            start = e["start_offset"]
            end = e["end_offset"]
            target = None
            if field == "section_title":
                if (
                    k in new
                    and new[k][field] == r[field]
                    and new[k]["content"] == r["content"]
                ):
                    target = k
                else:
                    candidates = [t for t in b if t[field] == r[field]]
                    if candidates:
                        startpos = oa[k]
                        weights = Counter()
                        for t in candidates:
                            tk = t["chunk_id"]
                            weights[tk] = sum(
                                1
                                for i in range(
                                    startpos, startpos + len(r["content"]), 8
                                )
                                if ob[tk] <= mp.get(i, -1) < ob[tk] + len(t["content"])
                            )
                        if max(weights.values()):
                            target = weights.most_common(1)[0][0]
            else:
                i = oa[k] + start
                j = oa[k] + end
                if k in new and new[k][field] == r[field]:
                    target = k
                elif i in mp and mp.get(j - 1) == mp[i] + j - i - 1:
                    for t in b:
                        tk = t["chunk_id"]
                        pos = mp[i] - ob[tk]
                        if (
                            pos >= 0
                            and t[field][pos : pos + end - start] == e["entity_text"]
                        ):
                            target = tk
                            start = pos
                            end = pos + len(e["entity_text"])
                            break
            if not target:
                text = r[field]
                needle = e["entity_text"]
                if field == "content":
                    line = text[text.rfind("\n", 0, start) + 1 :].split("\n")[0]
                    pos = start - text.rfind("\n", 0, start) - 1
                    if pos >= len(blog.clean_lines(line, Counter())):
                        assert blog.PHOTO_CREDIT.search(
                            line
                        ) or blog.PHOTO_HANDLE.fullmatch(line)
                        print("credit", needle, line[:110], file=sys.stderr)
                        st["removed_credit"] += 1
                        continue
                choices = []
                for t in b:
                    v = t[field] or ""
                    for m in re.finditer(re.escape(needle), v):
                        left, right = 0, 0
                        while (
                            left < min(90, start, m.start())
                            and text[start - left - 1] == v[m.start() - left - 1]
                        ):
                            left += 1
                        while (
                            right < min(90, len(text) - end, len(v) - m.end())
                            and text[end + right] == v[m.end() + right]
                        ):
                            right += 1
                        choices.append((left + right, t["chunk_id"], m.start()))
                choices.sort(reverse=True)
                if (
                    choices
                    and (len(choices) == 1 or choices[0][0] > choices[1][0])
                    and (choices[0][0] >= 10 or field == "section_title")
                ):
                    _, target, start = choices[0]
                    end = start + len(needle)
            if target:
                dest[target].append(
                    dict(e, chunk_id=target, start_offset=start, end_offset=end)
                )
                st[
                    "moved"
                    if target != k
                    else "shift"
                    if start != e["start_offset"]
                    else "same"
                ] += 1
            else:
                bad.append(e)

assert len(bad) == 10
for e in bad:
    r = old[e["chunk_id"]]
    needle = e["entity_text"]
    if e["source"] == "section_title":
        if needle == "Khách sạn Kiên Giang Rạch Giá":
            t = new[e["chunk_id"]]
            assert t["section_title"].endswith("Khách sạn Kiên Giang") and t[
                "content"
            ].startswith("Rạch Giá")
            st["split_heading"] += 1
        else:
            assert any(
                y["entity_text"] == needle
                and y["entity_type"] == e["entity_type"]
                and y["source"] == "section_title"
                for c in after[r["article_id"]]
                for y in dest[c["chunk_id"]]
            )
            st["existing_heading"] += 1
        continue
    assert r["section_title"] == "Đi từ TP HCM đến Dak Lak"
    candidates = [
        c
        for c in after[r["article_id"]]
        if c["section_title"] == r["section_title"] and c["chunk_index"] in (3, 4)
    ]
    if e["entity_type"] == "ADDRESS":
        needle = needle.removesuffix(" Giờ").removesuffix(" ĐT")
        candidates = [c for c in candidates if c["chunk_index"] == 3]
    if needle == "230.000 VND":
        last = e["start_offset"] > r["content"].index("Kumho Samco")
        candidates = [c for c in candidates if c["chunk_index"] == (4 if last else 3)]
    for t in candidates:
        pos = t["content"].rindex(needle)
        dest[t["chunk_id"]].append(
            dict(
                e,
                chunk_id=t["chunk_id"],
                entity_text=needle,
                start_offset=pos,
                end_offset=pos + len(needle),
            )
        )
        st["manual"] += 1


def credit(txt):
    return any(
        blog.PHOTO_CREDIT.search(l) or blog.PHOTO_HANDLE.fullmatch(l)
        for l in (txt or "").splitlines()
    )


out = []
for k, c in new.items():
    assert not credit(c["content"]) and not credit(c["section_title"])
    ents = []
    for e in sorted(
        {key(e): e for e in dest[k]}.values(),
        key=lambda e: (e["source"], e["start_offset"]),
    ):
        assert not credit(e["entity_text"])
        ents.append({f: e[f] for f in (*fields[1:], "confidence")})
    out.append(
        json.dumps(
            dict(
                chunk_id=k, label_source="annotation", model_version=None, entities=ents
            ),
            ensure_ascii=False,
        )
    )
rows, empty = blog_ner.validate(out, new)
print(st, len(rows), len(empty), file=sys.stderr)
assert len(rows) == 19367
for line in out:
    print(line)
