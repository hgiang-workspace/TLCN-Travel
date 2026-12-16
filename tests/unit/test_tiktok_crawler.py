import importlib.util
import json
import sys
from datetime import datetime
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
PATH = ROOT / "ingestion/tiktok/crawler.py"
spec = importlib.util.spec_from_file_location("tiktok_crawler", PATH)
crawler = importlib.util.module_from_spec(spec)
spec.loader.exec_module(crawler)


@pytest.fixture
def keyword_file(tmp_path):
    path = tmp_path / "keywords.csv"
    path.write_text(
        "keyword_id,keyword,province\n"
        "1,Núi Ngũ Hành Sơn Da Nang,Đà Nẵng\n"
        "11,Hồ Hoàn Kiếm Ha Noi,Hà Nội\n"
        "293,Đà Lạt Lam Dong,Lâm Đồng\n",
        encoding="utf-8",
    )
    return path


@pytest.mark.parametrize(
    "raw,expected",
    [
        (None, None),
        ("", None),
        ("--", None),
        ("0", 0),
        ("6,305", 6305),
        ("1.234.567", 1234567),
        ("1 234", 1234),
        ("1.2M", 1200000),
        ("12,4K", 12400),
        ("12 likes", None),
        ("-5", None),
        ("1.23", None),
    ],
)
def test_counts_preserve_unknown(raw, expected):
    assert crawler.parse_count(raw) == expected


def test_keywords_retain_original_ids_and_explicit_province(keyword_file):
    rows = crawler.load_keywords(keyword_file)
    assert len(rows) == 3
    assert len({r["keyword_id"] for r in rows}) == 3
    assert rows[0] == {
        "keyword_id": "1",
        "keyword": "Núi Ngũ Hành Sơn Da Nang",
        "province": "Đà Nẵng",
        "province_id": "da-nang",
        "destination_id": 14,
    }
    assert rows[1]["province"] == "Hà Nội"
    assert rows[2]["province_id"] == "lam-dong"
    assert rows[2]["destination_id"] == 37
    assert rows[-1]["keyword_id"] == "293"


def test_duplicate_keyword_id_rejected(tmp_path):
    path = tmp_path / "keys.csv"
    path.write_text("keyword_id,keyword,province\n1,a,A\n1,b,B\n", encoding="utf-8")
    with pytest.raises(ValueError, match="duplicate"):
        crawler.load_keywords(path)


def test_one_observation_with_multiple_keywords_and_resume_idempotency(tmp_path):
    batch = {"observations": [], "associations": []}
    url = "https://www.tiktok.com/@example/video/123"
    observation = {
        "video_id": "123",
        "video_url": url,
        "observation_id": "old",
        "like_count": 10,
        "share_count": None,
    }
    first = {"keyword_id": "1", "keyword": "a", "province": "A"}
    second = {"keyword_id": "2", "keyword": "b", "province": "B"}
    crawler.add_result(batch, observation, first)
    path = tmp_path / "batch.json"
    crawler.save_batch(path, batch)
    resumed = json.loads(path.read_text(encoding="utf-8"))
    crawler.add_result(resumed, {**observation, "like_count": 20}, first)
    crawler.add_result(resumed, observation, second)
    assert len(resumed["observations"]) == 1
    assert len(resumed["associations"]) == 2
    assert resumed["observations"][0]["like_count"] == 10
    assert resumed["observations"][0]["share_count"] is None
    assert all(r["relevance_status"] == "unreviewed" for r in resumed["associations"])
    assert crawler.refresh_urls(resumed, "1", 10) == [url]
    assert not path.with_suffix(".json.tmp").exists()


def test_timestamp_is_timezone_aware():
    assert datetime.fromisoformat(crawler.utc_now()).utcoffset().total_seconds() == 0


@pytest.mark.parametrize(
    "url",
    [
        "http://www.tiktok.com/@a/video/123",
        "https://evil.example/@a/video/123",
        "https://tiktok.com.evil.example/@a/video/123",
    ],
)
def test_external_links_rejected(url):
    assert crawler.video_id(url) is None


def test_plan_is_offline_and_does_not_create_output(monkeypatch, capsys, keyword_file):
    monkeypatch.setattr(
        sys, "argv", [str(PATH), "--keywords", str(keyword_file), "--keyword-id", "1"]
    )
    crawler.main()
    report = json.loads(capsys.readouterr().out)
    assert report["mode"] == "PLAN"
    assert not Path(report["output"]).exists()
    assert report["config"]["keywords"][0]["province"] == "Đà Nẵng"


def test_access_challenge_stops_collection():
    class Visible:
        def is_displayed(self):
            return True

    class Driver:
        def find_element(self, by, selector):
            return type("Body", (), {"text": ""})()

        def find_elements(self, by, selector):
            return [Visible()]

    with pytest.raises(crawler.AccessRestricted):
        crawler.assert_access(Driver(), timeout=0)


def test_manual_verification_waits_then_continues(monkeypatch):
    states = iter(["manual_verification", "manual_verification", None])
    sleeps = []
    monkeypatch.setattr(crawler, "access_state", lambda driver: next(states))
    monkeypatch.setattr(crawler.time, "sleep", sleeps.append)
    crawler.assert_access(object(), timeout=30)
    assert len(sleeps) == 2


def test_manual_verification_timeout(monkeypatch):
    ticks = iter([0, 0, 5])
    monkeypatch.setattr(crawler.time, "monotonic", lambda: next(ticks))
    monkeypatch.setattr(crawler.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(crawler, "access_state", lambda driver: "manual_verification")
    with pytest.raises(crawler.AccessRestricted, match="timed out"):
        crawler.assert_access(object(), timeout=5)


def test_hard_restriction_does_not_wait(monkeypatch):
    monkeypatch.setattr(crawler, "access_state", lambda driver: "restricted")

    def no_sleep(seconds):
        raise AssertionError("Hard restrictions must not wait/retry")

    monkeypatch.setattr(crawler.time, "sleep", no_sleep)
    with pytest.raises(crawler.AccessRestricted, match="Access restricted"):
        crawler.assert_access(object(), timeout=300)


class CommentText:
    def __init__(self, text):
        self.text = text


class CommentCard:
    def find_elements(self, by, selector):
        if selector == '[data-e2e="comment-level-1"]':
            return [CommentText("Không tốt, đã đợi 30 phút ngày 18-11")]
        if selector == 'a[data-e2e*="comment-username"]':
            return [CommentText("visitor")]
        return []


def test_comments_allow_delayed_rendering_and_fallback_container(monkeypatch):
    class Driver:
        def __init__(self):
            self.round = 0

        def find_elements(self, by, selector):
            if selector == crawler.COMMENT_CONTAINERS[0]:
                self.round += 1
            if self.round >= 3 and selector == crawler.COMMENT_CONTAINERS[1]:
                return [CommentCard(), CommentCard()]
            return []

        def execute_script(self, *args):
            pass

    monkeypatch.setattr(crawler, "assert_access", lambda driver: None)
    sleeps = []
    monkeypatch.setattr(crawler.time, "sleep", sleeps.append)
    result = crawler.collect_comments(Driver(), 1, 5)
    assert result["status"] == "sample_limit_reached"
    assert result["matched_selector"] == crawler.COMMENT_CONTAINERS[1]
    assert result["items"][0]["text"] == "Không tốt, đã đợi 30 phút ngày 18-11"
    assert len(sleeps) == 2


def test_comments_empty_is_not_reported_as_no_source_comments(monkeypatch):
    class Driver:
        def find_elements(self, *args):
            return []

        def execute_script(self, *args):
            pass

    monkeypatch.setattr(crawler, "assert_access", lambda driver: None)
    monkeypatch.setattr(crawler.time, "sleep", lambda seconds: None)
    result = crawler.collect_comments(Driver(), 3, 5)
    assert result == {"items": [], "status": "not_collected", "matched_selector": None}


def test_comment_sample_deduplicates_same_card(monkeypatch):
    class Driver:
        def find_elements(self, by, selector):
            return (
                [CommentCard(), CommentCard()]
                if selector == crawler.COMMENT_CONTAINERS[0]
                else []
            )

        def execute_script(self, *args):
            pass

    monkeypatch.setattr(crawler, "assert_access", lambda driver: None)
    monkeypatch.setattr(crawler.time, "sleep", lambda seconds: None)
    result = crawler.collect_comments(Driver(), 3, 5)
    assert len(result["items"]) == 1
    assert result["status"] == "partial_sample"


def test_comments_disabled_does_not_touch_browser():
    assert crawler.collect_comments(None, 0, 5)["status"] == "disabled"


def test_cdn_error_is_restricted_before_parsing():
    class Driver:
        def find_element(self, by, selector):
            return CommentText("An error occurred while processing your request.")

        def find_elements(self, *args):
            raise AssertionError("Do not parse a CDN error page")

    assert crawler.access_state(Driver()) == "restricted"


def test_extend_resume_keeps_prior_scope_and_is_idempotent():
    first = {"keyword_id": "1", "keyword": "a", "province": "A"}
    second = {"keyword_id": "11", "keyword": "b", "province": "B"}
    original = {"keywords": [first], "max_videos": 10, "max_comments": 10, "delay": 5}
    requested = {**original, "keywords": [second]}
    result = crawler.extend_resume_config(original, requested)
    assert result["keywords"] == [first, second]
    assert original["keywords"] == [first]
    assert crawler.extend_resume_config(result, requested) == result


def test_extend_resume_rejects_mapping_and_limit_changes():
    original = {
        "keywords": [{"keyword_id": "1", "keyword": "a", "province": "A"}],
        "max_videos": 10,
    }
    with pytest.raises(ValueError, match="setting changed"):
        crawler.extend_resume_config(original, {**original, "max_videos": 20})
    with pytest.raises(ValueError, match="mapping changed"):
        crawler.extend_resume_config(
            original,
            {
                **original,
                "keywords": [{"keyword_id": "1", "keyword": "a", "province": "B"}],
            },
        )


def test_resume_extension_plan_never_rewrites_batch(
    tmp_path, monkeypatch, capsys, keyword_file
):
    keys = crawler.load_keywords(keyword_file)
    path = tmp_path / "batch.json"
    batch = {
        "run": {
            "config": {
                "keywords": [keys[0]],
                "max_videos": 10,
                "max_comments": 10,
                "delay": 5,
            }
        },
        "observations": [{"video_id": "123"}],
        "associations": [],
        "completed_keyword_ids": ["1"],
    }
    crawler.save_batch(path, batch)
    before = path.read_bytes()
    monkeypatch.setattr(
        sys,
        "argv",
        [
            str(PATH),
            "--keywords",
            str(keyword_file),
            "--resume",
            str(path),
            "--keyword-id",
            "11",
        ],
    )
    crawler.main()
    result = json.loads(capsys.readouterr().out)
    assert [r["keyword_id"] for r in result["config"]["keywords"]] == ["1", "11"]
    assert path.read_bytes() == before
    assert result["output"] == str(path.resolve())


def test_resume_adds_ids_without_changing_collected_data():
    geography = crawler.load_geography()
    keyword = {"keyword_id": "1", "keyword": "a", "province": "Đà Nẵng"}
    batch = {
        "run": {"config": {"keywords": [keyword.copy()]}, "status": "partial"},
        "associations": [{**keyword, "video_id": "123", "observation_id": "o1"}],
        "observations": [{"video_id": "123", "like_count": None}],
        "completed_keyword_ids": ["1"],
        "errors": [{"error": "saved"}],
    }
    original = json.loads(json.dumps(batch))
    crawler.enrich_checkpoint(batch, geography)
    assert batch["associations"][0]["destination_id"] == 14
    assert batch["run"]["config"]["keywords"][0]["province_id"] == "da-nang"
    for name in ("observations", "completed_keyword_ids", "errors"):
        assert batch[name] == original[name]
    assert batch["run"]["status"] == "partial"
    first = json.dumps(batch, sort_keys=True)
    crawler.enrich_checkpoint(batch, geography)
    assert json.dumps(batch, sort_keys=True) == first
    batch["associations"][0]["destination_id"] = 78
    with pytest.raises(ValueError, match="Conflicting"):
        crawler.enrich_checkpoint(batch, geography)
