"""Resilient paginated ingestion of rikishi snapshots from sumo-api.com to UC Volumes."""

import argparse
import json
import math
import time
from datetime import UTC, datetime
from pathlib import Path

import httpx
from pydantic import BaseModel, ValidationError
from tenacity import (
    RetryCallState,
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
    wait_random,
)

API_BASE_URL = "https://www.sumo-api.com/api"
MAX_RETRY_ATTEMPTS = 5


class RikishiRecord(BaseModel):
    id: int
    shikonaEn: str | None = None
    model_config = {"extra": "allow"}


def _is_retryable(exc: BaseException) -> bool:
    if isinstance(exc, httpx.RequestError):
        return True
    if isinstance(exc, httpx.HTTPStatusError):
        return exc.response.status_code == 429 or exc.response.status_code >= 500
    return False


def _log_retry(retry_state: RetryCallState) -> None:
    exc = retry_state.outcome.exception() if retry_state.outcome else None
    skip = retry_state.kwargs.get("skip", "?")
    sleep_s = retry_state.next_action.sleep if retry_state.next_action else 0.0
    print(
        f"[Retry {retry_state.attempt_number}/{MAX_RETRY_ATTEMPTS}] skip={skip} failed ({exc}) — "
        f"retrying in {sleep_s:.1f}s...",
        flush=True,
    )


@retry(
    stop=stop_after_attempt(MAX_RETRY_ATTEMPTS),
    wait=wait_exponential(multiplier=2, max=30) + wait_random(0, 1),
    retry=retry_if_exception(_is_retryable),
    before_sleep=_log_retry,
    reraise=True,
)
def fetch_page(
    client: httpx.Client,
    *,
    skip: int,
    limit: int,
    include_shikonas: bool = True,
    include_ranks: bool = False,
) -> dict:
    params: dict[str, str | int] = {"skip": skip, "limit": limit, "intai": "true"}
    if include_shikonas:
        params["shikonas"] = "true"
    if include_ranks:
        params["ranks"] = "true"

    response = client.get("/rikishis", params=params)
    response.raise_for_status()
    return response.json()


def ingest_all_rikishi(
    *,
    catalog: str,
    schema: str = "raw",
    volume: str = "sumo_api",
    max_records: int | None = None,
    include_shikonas: bool = True,
    include_ranks: bool = False,
    delay_seconds: float = 0.5,
    base_path: Path | None = None,
    client: httpx.Client | None = None,
) -> Path:
    """Fetch all rikishi pages from sumo-api.com and atomically land one JSONL snapshot."""
    # Server silently caps at 100 when shikonas=true or ranks=true, else 1000.
    page_limit = 100 if (include_shikonas or include_ranks) else 1000
    root_path = base_path or Path(f"/Volumes/{catalog}/{schema}/{volume}/rikishi")
    landing_path = root_path / "landing"

    run_ts = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    staging_dir = root_path / "_staging" / run_ts
    staging_dir.mkdir(parents=True, exist_ok=True)
    landing_path.mkdir(parents=True, exist_ok=True)

    skip = 0
    page_num = 0
    total_expected: int | None = None
    target_total = 0
    est_pages = 0
    records_by_id: dict[int, dict] = {}
    invalid_count = 0
    start_time = time.monotonic()

    owns_client = client is None
    active_client = client or httpx.Client(
        base_url=API_BASE_URL,
        headers={"User-Agent": "sumo-analytics-ingest/1.0"},
        timeout=httpx.Timeout(20.0, connect=5.0),
    )

    try:
        while True:
            remaining = (max_records - len(records_by_id)) if max_records is not None else page_limit
            batch_limit = min(page_limit, remaining)
            if batch_limit <= 0:
                break

            page_num += 1
            req_start = time.monotonic()
            payload = fetch_page(
                active_client,
                skip=skip,
                limit=batch_limit,
                include_shikonas=include_shikonas,
                include_ranks=include_ranks,
            )
            req_elapsed = time.monotonic() - req_start

            if total_expected is None:
                total_expected = payload.get("total") or 0
                target_total = min(total_expected, max_records) if max_records is not None else total_expected
                est_pages = math.ceil(target_total / page_limit) if target_total else 0
                print(
                    f"Starting pull into {landing_path}: {target_total:,} records "
                    f"(~{est_pages} pages, limit={page_limit})",
                    flush=True,
                )

            records = payload.get("records") or []
            if not records:
                break

            for raw_record in records:
                try:
                    valid_record = RikishiRecord.model_validate(raw_record)
                except ValidationError as e:
                    invalid_count += 1
                    print(f"Skipping invalid record: {e}", flush=True)
                    continue

                records_by_id[valid_record.id] = valid_record.model_dump(exclude_unset=True)

            skip += len(records)
            elapsed = time.monotonic() - start_time
            pct = (len(records_by_id) / target_total * 100) if target_total else 0.0
            rate = len(records_by_id) / elapsed if elapsed > 0 else 0.0
            eta = max(0.0, (target_total - len(records_by_id)) / rate) if rate > 0 else 0.0

            print(
                f"[Page {page_num}/{est_pages}] {len(records_by_id):,}/{target_total:,} ({pct:5.1f}%) | "
                f"req={req_elapsed:.2f}s | elapsed={elapsed:.1f}s | ETA={eta:.0f}s",
                flush=True,
            )

            if skip >= total_expected:
                break

            if delay_seconds > 0:
                time.sleep(delay_seconds)
    finally:
        if owns_client:
            active_client.close()

    assert total_expected and total_expected > 0, "API reported 0 rikishi; aborting promotion."
    expected = min(total_expected, max_records) if max_records is not None else total_expected
    assert len(records_by_id) == expected and invalid_count == 0, (
        f"Count mismatch! Expected {expected}, valid unique {len(records_by_id)}, invalid {invalid_count}"
    )

    file_name = f"rikishi_{run_ts}.jsonl"
    staged_file = staging_dir / file_name
    with staged_file.open("w", encoding="utf-8") as f:
        for record in records_by_id.values():
            f.write(json.dumps(record, ensure_ascii=False) + "\n")

    target_file = landing_path / file_name
    staged_file.replace(target_file)
    staging_dir.rmdir()

    size_mb = target_file.stat().st_size / (1024 * 1024)
    total_elapsed = time.monotonic() - start_time
    print(
        f"Done: promoted {len(records_by_id):,} records ({size_mb:.2f} MB) "
        f"to {target_file} in {total_elapsed:.1f}s",
        flush=True,
    )
    return target_file


def _parse_optional_int(value: str | None) -> int | None:
    if value is None or value.strip() == "":
        return None
    return int(value)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Ingest rikishi snapshots from sumo-api.com")
    parser.add_argument("--catalog", required=True, help="Target Unity Catalog name")
    parser.add_argument("--schema", default="raw", help="Target schema containing the landing volume")
    parser.add_argument("--volume", default="sumo_api", help="Target UC volume name")
    parser.add_argument(
        "--max-records",
        default="",
        help="Optional cap on records fetched (empty string or omitted for full historical pull)",
    )
    parser.add_argument(
        "--no-shikonas",
        action="store_true",
        help="Omit shikonas=true query param for lighter 1000-row pages",
    )
    parser.add_argument(
        "--include-ranks",
        action="store_true",
        help="Include ranks=true query param for full rankHistory backfill",
    )
    args = parser.parse_args(argv)

    ingest_all_rikishi(
        catalog=args.catalog,
        schema=args.schema,
        volume=args.volume,
        max_records=_parse_optional_int(args.max_records),
        include_shikonas=not args.no_shikonas,
        include_ranks=args.include_ranks,
    )


if __name__ == "__main__":
    main()
