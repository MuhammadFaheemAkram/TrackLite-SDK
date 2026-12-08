"""
Phase 8: OpenTelemetry tracing (app/core/tracing.py), with an in-memory
exporter instead of Jaeger: the spans a batch and a cron job produce, the
numbers put on a batch's span, and what a span must never contain (the
write key, the events, a person's id in the query string, SQL values).
"""

import pytest
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind, StatusCode
from opentelemetry.util.http import parse_excluded_urls
from sqlalchemy import text

from app.core import tracing
from app.core.config import settings
from app.main import app
from tests.batches import make_batch, make_event
from tests.conftest import API, SDK, TestSessionLocal, create_project, sdk_client, test_engine


@pytest.fixture
def spans():
    exporter = InMemorySpanExporter()
    tracing.setup_tracing("tracklite-test", [test_engine.sync_engine], exporter=exporter)
    tracing.instrument_app(app)
    yield exporter
    FastAPIInstrumentor.uninstrument_app(app)
    tracing.shutdown_tracing()


def trace_of(exporter, trace_id: int) -> list:
    return [span for span in exporter.get_finished_spans() if span.context.trace_id == trace_id]


def everything_recorded(exporter) -> str:
    """Every name and attribute value of every span, as one string to search in."""
    parts = []
    for span in exporter.get_finished_spans():
        parts.append(span.name)
        parts.extend(str(value) for value in (span.attributes or {}).values())
        for event in span.events:
            parts.extend(str(value) for value in (event.attributes or {}).values())
    return "\n".join(parts)


async def hello_job(ctx: dict, name: str) -> str:
    async with TestSessionLocal() as db:
        await db.execute(text("SELECT 1"))
    return f"hello {name}"


async def failing_job(ctx: dict) -> None:
    raise RuntimeError("boom")


async def test_a_batch_is_one_trace_with_its_sql_and_its_numbers(user_client, spans):
    project, key = await create_project(user_client)
    events = [make_event("app_opened"), make_event("purchase")]
    async with sdk_client(key) as sdk:
        first = await sdk.post(f"{SDK}/batch", json=make_batch(events))
        assert first.json()["accepted"] == 2
        response = await sdk.post(f"{SDK}/batch", json=make_batch(events + [make_event("bad name!")]))
    assert response.status_code == 200
    trace_id = int(response.headers["X-Trace-Id"], 16)

    found = trace_of(spans, trace_id)
    [server] = [span for span in found if span.kind == SpanKind.SERVER]
    assert server.name == "POST /v1/batch"
    assert server.attributes["http.status_code"] == 200
    # The numbers an operator searches by in Jaeger ("batches with rejected > 0").
    assert server.attributes["tracklite.batch.events"] == 3
    assert server.attributes["tracklite.batch.accepted"] == 0
    assert server.attributes["tracklite.batch.duplicates"] == 2
    assert server.attributes["tracklite.batch.rejected"] == 1
    assert server.attributes["tracklite.project_id"] == project["id"]
    assert server.attributes["tracklite.sdk"] == "tracklite-android/1.0.0"

    # The first batch stored its events: its trace has the INSERT. (The
    # second found every id already stored, so it never got that far.)
    first_trace = trace_of(spans, int(first.headers["X-Trace-Id"], 16))
    assert any("INSERT INTO events" in span.attributes.get("db.statement", "") for span in first_trace)
    statements = [span for span in found if "db.statement" in (span.attributes or {})]
    assert statements
    redis_calls = [span for span in found if span.attributes.get("db.system") == "redis"]
    assert redis_calls  # the token bucket, the counters
    by_id = {span.context.span_id: span for span in found}
    for child in statements + redis_calls:
        # Walk up the parents: every SQL and Redis span hangs under the request's span.
        node = child
        while node.parent is not None and node.parent.span_id in by_id:
            node = by_id[node.parent.span_id]
        assert node is server


async def test_no_span_holds_the_write_key_the_events_or_sql_values(user_client, spans):
    """Traces go to another system (Jaeger), read by other people: nothing secret or personal."""
    _, key = await create_project(user_client)
    event = make_event("signed_up", anonymous_id="install-secret-77", userId="sara@example.com", properties={"plan": "gold-secret"})
    async with sdk_client(key) as sdk:
        response = await sdk.post(f"{SDK}/batch", json=make_batch([event]))
    assert response.json()["accepted"] == 1
    recorded = everything_recorded(spans)
    assert "INSERT INTO events" in recorded  # the statements are there...
    for secret in (key, key[8:], "install-secret-77", "sara@example.com", "gold-secret", event["id"]):
        assert secret not in recorded  # ...but no value that went into them


async def test_the_query_string_is_not_in_the_trace(user_client, spans):
    """?userId= names a person: the logs never had it, and the traces mustn't either."""
    project, _ = await create_project(user_client)
    response = await user_client.get(f"{API}/projects/{project['id']}/people", params={"userId": "sara@example.com"})
    assert response.status_code == 200
    [server] = [span for span in spans.get_finished_spans() if span.kind == SpanKind.SERVER and "people" in span.name]
    assert server.attributes["http.url"].endswith(f"/projects/{project['id']}/people")
    assert "sara" not in everything_recorded(spans)


async def test_health_checks_are_not_traced(client, spans):
    response = await client.get("/health")
    assert response.status_code == 200
    assert "X-Trace-Id" not in response.headers
    assert [span for span in spans.get_finished_spans() if span.kind == SpanKind.SERVER] == []


def test_the_live_stream_is_not_traced_but_its_neighbours_are():
    """One span lasting as long as somebody watches would hide the useful ones."""
    excluded = parse_excluded_urls(tracing.NOT_TRACED_URLS)
    project = "7e1a1c4e-5b0d-4c1e-9a3f-2d6b8c0e4f17"
    assert excluded.url_disabled(f"http://api:8012/api/v1/projects/{project}/events/live")
    assert excluded.url_disabled("http://api:8012/ready")
    assert not excluded.url_disabled(f"http://api:8012/api/v1/projects/{project}/insights/events")
    assert not excluded.url_disabled("http://api:8012/v1/batch")


async def test_a_cron_job_is_its_own_trace_with_its_sql(spans):
    result = await tracing.traced_job(hello_job)({"job_id": "cron:hello:1", "job_try": 1}, "sara")
    assert result == "hello sara"
    finished = spans.get_finished_spans()
    [job] = [span for span in finished if span.name == "job hello_job"]
    assert job.kind == SpanKind.CONSUMER
    assert job.parent is None  # a cron starts its own trace
    assert job.attributes["messaging.message.id"] == "cron:hello:1"
    assert job.attributes["arq.result"] == "hello sara"
    [query] = [span for span in finished if "db.statement" in (span.attributes or {})]
    assert query.parent.span_id == job.context.span_id


async def test_a_failing_job_is_an_error_span(spans):
    with pytest.raises(RuntimeError):
        await tracing.traced_job(failing_job)({"job_id": "fail:1"})
    [job] = spans.get_finished_spans()
    assert job.status.status_code == StatusCode.ERROR
    assert job.events[0].name == "exception"


async def test_lonely_database_calls_are_not_traced(spans):
    """A query outside any request or job (a pool ping, a poll) would be a one-span trace: dropped."""
    async with test_engine.connect() as connection:
        await connection.execute(text("SELECT 1"))
    assert spans.get_finished_spans() == ()

    with tracing._provider.get_tracer("test").start_as_current_span("job something", kind=SpanKind.CONSUMER):
        async with test_engine.connect() as connection:
            await connection.execute(text("SELECT 1"))
    names = sorted(span.name for span in spans.get_finished_spans())
    # "connect" when the pool had to open a new connection for it.
    assert names in (["SELECT", "job something"], ["SELECT", "connect", "job something"])


async def test_an_unsampled_request_keeps_no_span_at_all(user_client, monkeypatch):
    """Ratio 0: the root says no, and every child follows it (never half a trace)."""
    monkeypatch.setattr(settings, "otel_sample_ratio", 0.0)
    exporter = InMemorySpanExporter()
    tracing.setup_tracing("tracklite-test", [test_engine.sync_engine], exporter=exporter)
    tracing.instrument_app(app)
    try:
        _, key = await create_project(user_client)
        async with sdk_client(key) as sdk:
            response = await sdk.post(f"{SDK}/batch", json=make_batch([make_event()]))
        assert response.json()["accepted"] == 1
        assert exporter.get_finished_spans() == ()
        # Its id exists inside the process, but Jaeger will never have it:
        # no X-Trace-Id that would lead nowhere.
        assert "X-Trace-Id" not in response.headers
    finally:
        FastAPIInstrumentor.uninstrument_app(app)
        tracing.shutdown_tracing()


async def test_tracing_off_changes_nothing(user_client):
    assert tracing._provider is None
    assert await tracing.traced_job(hello_job)({}, "omar") == "hello omar"
    _, key = await create_project(user_client)
    async with sdk_client(key) as sdk:
        response = await sdk.post(f"{SDK}/batch", json=make_batch([make_event()]))
    assert response.json()["accepted"] == 1
    assert "X-Trace-Id" not in response.headers


async def test_a_log_line_inside_a_trace_carries_its_id(spans):
    """The way from a log line to its trace in Jaeger (LOG_JSON=true in Compose)."""
    import json
    import logging

    from app.core.logging import JsonFormatter, RequestIdFilter

    record = logging.LogRecord("app.test", logging.INFO, __file__, 1, "inside", None, None)
    with tracing._provider.get_tracer("test").start_as_current_span("job something", kind=SpanKind.CONSUMER) as span:
        RequestIdFilter().filter(record)
    line = json.loads(JsonFormatter().format(record))
    assert line["trace_id"] == format(span.get_span_context().trace_id, "032x")

    outside = logging.LogRecord("app.test", logging.INFO, __file__, 1, "outside", None, None)
    RequestIdFilter().filter(outside)
    assert "trace_id" not in json.loads(JsonFormatter().format(outside))


def test_every_cron_job_is_traced():
    """A new cron added without traced_job would run invisible to Jaeger."""
    from app.jobs.worker import WorkerSettings

    for job in WorkerSettings.cron_jobs:
        assert hasattr(job.coroutine, "__wrapped__"), job.name
        assert job.coroutine.__name__ == job.coroutine.__wrapped__.__name__  # arq finds jobs by name
