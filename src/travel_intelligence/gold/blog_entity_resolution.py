"""Resolve attraction mentions within a single province and destination."""

import re
from collections import defaultdict
from difflib import SequenceMatcher
from uuid import NAMESPACE_URL, uuid5

from travel_intelligence.gold.blog_search import normalized


class Resolver:
    def __init__(self, config):
        self.config = config
        self.prefixes = config["prefixes"]
        self.generic = set(config["generic"]) | self.prefixes.keys()
        pattern = "|".join(map(re.escape, sorted(self.prefixes, key=len, reverse=True)))
        self.prefix = re.compile(rf"\b({pattern})\s+$", re.I)
        self.groups = defaultdict(dict)

    def key(self, name):
        text = normalized(name).strip(" .,:;!?–-")
        if text in self.generic or not any(c.isalpha() for c in text):
            return ""
        if text.endswith(" tự") and len(text.split()) >= 3:
            text = "chùa " + text[:-3].removeprefix("chùa ")
        for prefix in sorted(self.prefixes, key=len, reverse=True):
            if text.startswith(prefix + " "):
                tail = text[len(prefix) + 1 :]
                if tail in self.generic:
                    return ""
                return self.prefixes[prefix] + " " + tail
        return text

    def recover(self, text, name, start, end):
        if not text or normalized(text[start:end]) != normalized(name):
            return name
        prefix = self.prefix.search(text[:start])
        if prefix and not any(
            normalized(name).startswith(p + " ") for p in self.prefixes
        ):
            start = prefix.start()
        suffix = re.match(r"\s+Tự\b", text[end:])
        if suffix and len(name.split()) >= 2:
            end += suffix.end()
        return text[start:end].strip()

    def add(self, geo, chunk, eid, article, name, candidate, heading, maps):
        key = self.key(candidate)
        if not key or (
            not self.key(name)
            and not normalized(candidate).startswith(normalized(name) + " ")
        ):
            key = ""
        exact = normalized((heading or "").split(">")[-1]) == normalized(candidate)
        if (
            candidate != name
            and maps
            and not any(self.key(n) == key for n in maps.values())
        ):
            # An adjacent prefix must not change the identity of a direct Maps link.
            candidate = name
            key = self.key(name)
            exact = normalized((heading or "").split(">")[-1]) == normalized(name)
        if " " not in key and not maps:
            key = ""
        records = self.groups[geo]
        identity = chunk, eid
        row = (
            key,
            candidate,
            exact,
            article,
            maps,
            "expanded" if candidate != name else "exact",
        )
        old = records.get(identity)
        if old and old[0] != key:
            row = ("", name, False, article, {}, "ambiguous")
        elif old:
            row = max(old, row, key=lambda r: (r[2], len(r[1]), r[1]))
        records[identity] = row

    def signatures(self, key):
        prefix, _, tail = key.partition(" ")
        if len(key.replace(" ", "")) < self.config["minimum_letters"] or not tail:
            return
        # Never relax geographic type, first word or numeric identifiers.
        fixed = prefix, tuple(re.findall(r"\d+", key))
        yield fixed, tail
        for i in range(len(tail)):
            yield fixed, tail[:i] + tail[i + 1 :]

    def rows(self):
        for geo, records in self.groups.items():
            supported = {
                key
                for key, _, heading, _, links, method in records.values()
                if method == "exact" or heading or links
            }
            for identity, (key, name, _, article, _, method) in records.items():
                if method == "expanded" and key and key not in supported:
                    records[identity] = ("", name, False, article, {}, "ambiguous")
            names = defaultdict(lambda: defaultdict(set))
            maps = defaultdict(dict)
            headings = defaultdict(set)
            for key, name, heading, article, links, _ in records.values():
                if key:
                    names[key][name].add(article)
                    maps[key].update(links)
                    if heading:
                        headings[key].add(name)
            anchors = defaultdict(set)
            canonical = {}
            for key, variants in names.items():
                canonical[key] = max(
                    variants,
                    key=lambda s: (s in headings[key], len(variants[s]), len(s), s),
                )
                if len(maps[key]) == 1:
                    for sig in self.signatures(key):
                        anchors[sig].add(key)
            targets = {}
            for key in names:
                if maps[key] or not headings[key]:
                    continue
                candidates = {
                    k for sig in self.signatures(key) for k in anchors.get(sig, ())
                }
                scores = {
                    k: SequenceMatcher(None, key, k, autojunk=False).ratio()
                    for k in candidates
                }
                matches = [
                    (k, s)
                    for k, s in scores.items()
                    if s >= self.config["minimum_similarity"]
                ]
                if len(matches) == 1:
                    targets[key] = matches[0]
                elif matches:
                    targets[key] = ("", 0.0)
            for (chunk, eid), (key, name, _, _, links, method) in records.items():
                target, score = targets.get(key, (key, 1.0))
                gid = None
                if not target or len(maps[target]) > 1:
                    if key or method == "ambiguous":
                        method = "ambiguous"
                    else:
                        method = "generic"
                    score = 0.0
                    token = ("unresolved", chunk, eid)
                else:
                    name = canonical[target]
                    token = ("name", target)
                    if maps[target]:
                        gid, display = next(iter(maps[target].items()))
                        name = display or name
                        token = ("maps", gid)
                    if target != key:
                        method = "fuzzy"
                    elif gid and gid in links:
                        method = "maps"
                    elif method != "expanded" and (gid or len(names[key]) > 1):
                        method = "alias"
                cid = str(uuid5(NAMESPACE_URL, repr(("blog", *geo, *token))))
                yield chunk, eid, cid, name, "ATTRACTION", *geo, gid, score, method
