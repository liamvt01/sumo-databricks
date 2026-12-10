import json

import httpx
import pytest

from sumo_analytics.ingest import API_BASE_URL, _is_retryable, _parse_optional_int, ingest_all_rikishi


def test_parse_optional_int():
    assert _parse_optional_int(None) is None
    assert _parse_optional_int("") is None
    assert _parse_optional_int("   ") is None
    assert _parse_optional_int("200") == 200


def test_is_retryable_status_codes():
    req = httpx.Request("GET", f"{API_BASE_URL}/rikishis")

    def _err(status: int) -> httpx.HTTPStatusError:
        return httpx.HTTPStatusError("err", request=req, response=httpx.Response(status, request=req))

    assert _is_retryable(_err(500)) is True
    assert _is_retryable(_err(503)) is True
    assert _is_retryable(_err(429)) is True
    assert _is_retryable(_err(400)) is False
    assert _is_retryable(_err(404)) is False
    assert _is_retryable(httpx.ReadTimeout("timeout", request=req)) is True


def test_ingest_all_rikishi_paginates_dedups_and_promotes_jsonl(tmp_path):
    pages = {
        0: {
            "limit": 2,
            "skip": 0,
            "total": 3,
            "records": [
                {"id": 1, "shikonaEn": "Takakeisho"},
                {"id": 2, "shikonaEn": "Asanoyama", "shikonaJp": "朝乃山"},
            ],
        },
        2: {
            "limit": 2,
            "skip": 2,
            "total": 3,
            "records": [
                {"id": 3, "shikonaEn": "Onosato"},
            ],
        },
    }

    def handler(request: httpx.Request) -> httpx.Response:
        skip = int(request.url.params["skip"])
        return httpx.Response(200, json=pages[skip])

    with httpx.Client(base_url=API_BASE_URL, transport=httpx.MockTransport(handler)) as client:
        output_file = ingest_all_rikishi(
            catalog="sumo_dev",
            base_path=tmp_path,
            delay_seconds=0,
            client=client,
        )

    assert output_file.parent == tmp_path / "landing"
    assert output_file.name.startswith("rikishi_") and output_file.name.endswith(".jsonl")
    lines = [json.loads(line) for line in output_file.read_text(encoding="utf-8").splitlines()]
    assert [r["id"] for r in lines] == [1, 2, 3]
    # Staging directory should be cleaned up after atomic promotion
    assert list((tmp_path / "_staging").iterdir()) == []


def test_ingest_all_rikishi_respects_max_records(tmp_path):
    def handler(request: httpx.Request) -> httpx.Response:
        limit = int(request.url.params["limit"])
        return httpx.Response(
            200,
            json={
                "limit": limit,
                "skip": 0,
                "total": 9136,
                "records": [{"id": i, "shikonaEn": f"R{i}"} for i in range(1, limit + 1)],
            },
        )

    with httpx.Client(base_url=API_BASE_URL, transport=httpx.MockTransport(handler)) as client:
        output_file = ingest_all_rikishi(
            catalog="sumo_dev",
            max_records=5,
            base_path=tmp_path,
            delay_seconds=0,
            client=client,
        )

    lines = [json.loads(line) for line in output_file.read_text(encoding="utf-8").splitlines()]
    assert len(lines) == 5


def test_ingest_all_rikishi_aborts_on_zero_total(tmp_path):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"limit": 100, "skip": 0, "total": 0, "records": None})

    with httpx.Client(base_url=API_BASE_URL, transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(AssertionError, match="API reported 0 rikishi"):
            ingest_all_rikishi(
                catalog="sumo_dev",
                base_path=tmp_path,
                delay_seconds=0,
                client=client,
            )
