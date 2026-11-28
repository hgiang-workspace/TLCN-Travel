import json
from datetime import date
from types import SimpleNamespace
from uuid import UUID

from travel_intelligence.ingestion import weather_producer as producer

CITY = {"city_id": "example", "latitude": 21.0, "longitude": 105.0}
DAY = date(2026, 11, 28)


def forecasts(fetched_at="2026-11-28T02:00:00Z", temperature=22.4):
    return {
        "hourly": [
            {
                "city_id": "example",
                "forecast_time": "2026-11-28T03:00:00Z",
                "fetched_at": fetched_at,
                "temperature_2m": temperature,
                "rain": None,
            }
        ],
        "daily": [
            {
                "city_id": "example",
                "forecast_date": "2026-11-29",
                "fetched_at": fetched_at,
                "temperature_2m_max": 25.0,
                "temperature_2m_min": 19.0,
                "rain_sum": 1.2,
                "wind_speed_10m_max": 12.0,
            }
        ],
    }


def prior_state():
    return {
        item["record_key"]: item["metrics"]
        for item in producer.forecast_events(forecasts())
    }


def test_new_fetched_at_does_not_trigger_publish(monkeypatch):
    writes = []

    def sql(statement, **variables):
        if statement == producer.READ_STATE:
            return json.dumps(prior_state())
        writes.append(variables)

    def no_send(*args, **kwargs):
        raise AssertionError("An unchanged forecast must not be sent")

    monkeypatch.setattr(producer, "run_weather_sql", sql)
    monkeypatch.setattr(
        producer, "fetch_forecasts", lambda *args: forecasts("2026-11-28T03:00:00Z")
    )
    result = producer.run_city(SimpleNamespace(send=no_send), CITY, DAY)
    assert result["status"] == "unchanged"
    assert json.loads(writes[0]["acknowledged"]) == []
    assert writes[0]["success_at"]


def test_one_changed_metric_only_sends_one_message():
    sent = []

    def send(topic, *, key, value):
        sent.append((topic, key.decode(), json.loads(value)))
        return SimpleNamespace(get=lambda timeout: None)

    changed = producer.forecast_events(forecasts(temperature=23.5))
    acknowledged, error = producer.publish_changed(
        SimpleNamespace(send=send), changed, prior_state()
    )

    assert error is None
    assert len(sent) == len(acknowledged) == 1
    topic, key, message = sent[0]
    assert topic == "weather.raw.hourly"
    assert key == "example|2026-11-28T03:00:00Z"
    assert message.pop("event_type") == "weather_forecast"
    assert message.pop("schema_version") == 1
    assert UUID(message.pop("event_id")).version == 4
    assert message == forecasts(temperature=23.5)["hourly"][0]
    assert acknowledged[0]["record_key"] == f"hourly|{key}"
    assert acknowledged[0]["last_payload"] == {"temperature_2m": 23.5, "rain": None}


def test_partial_ack_only_persists_confirmed_messages(monkeypatch):
    sent = []
    writes = []

    def sql(statement, **variables):
        if statement == producer.READ_STATE:
            return "{}"
        assert statement == producer.SAVE_RESULT
        writes.append(variables)

    def send(topic, *, key, value):
        sent.append((topic, key.decode()))

        def wait_for_ack(timeout):
            if topic == "weather.raw.daily":
                raise TimeoutError("broker did not acknowledge")

        return SimpleNamespace(get=wait_for_ack)

    monkeypatch.setattr(producer, "run_weather_sql", sql)
    monkeypatch.setattr(producer, "fetch_forecasts", lambda *args: forecasts())
    result = producer.run_city(SimpleNamespace(send=send), CITY, DAY)

    assert result["status"] == "error"
    assert result["published"] == 1
    assert sent == [
        ("weather.raw.hourly", "example|2026-11-28T03:00:00Z"),
        ("weather.raw.daily", "example|2026-11-29"),
    ]
    acknowledged = json.loads(writes[0]["acknowledged"])
    assert [item["dataset_type"] for item in acknowledged] == ["hourly"]
    assert writes[0]["success_at"]
    assert "broker did not acknowledge" in writes[0]["error"]


def test_api_failure_saves_error_without_advancing_success(monkeypatch):
    writes = []

    def fetch(*args):
        raise RuntimeError("forecast unavailable")

    def sql(statement, **variables):
        assert statement == producer.SAVE_RESULT
        writes.append(variables)

    monkeypatch.setattr(producer, "fetch_forecasts", fetch)
    monkeypatch.setattr(producer, "run_weather_sql", sql)
    result = producer.run_city(SimpleNamespace(), CITY, DAY)
    assert result["status"] == "error"
    assert result["published"] == 0
    assert writes[0]["checked_at"]
    assert writes[0]["success_at"] == ""
    assert writes[0]["acknowledged"] == "[]"
