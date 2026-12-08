"""
TRACING (Phase 8, from RoamReady, via DevJourney): OpenTelemetry, from a
request to its SQL and Redis calls, in one picture (Jaeger).

    OTEL_ENABLED=true                                  (off by default; on in Docker Compose)
    OTEL_EXPORTER_ENDPOINT=http://localhost:4318       where the spans go (OTLP over HTTP)
    OTEL_SAMPLE_RATIO=0.1                              keep one trace in ten (1.0 = every one)

WHAT A TRACE IS
A TRACE is one unit of work, e.g. one POST /v1/batch. It's a tree of SPANS:
each span is one timed step with a name and attributes.

    POST /v1/batch                                   14 ms   (FastAPI, SERVER)
      │   tracklite.batch.events=100 accepted=97 duplicates=3 rejected=0
      ├─ EVALSHA (the token bucket)                  0.3 ms  (Redis, CLIENT)
      ├─ SELECT ... FROM events (neighbour days)     1.1 ms  (SQLAlchemy, CLIENT)
      ├─ INSERT INTO events ... RETURNING id         6.2 ms
      ├─ COMMIT                                      2.0 ms
      └─ HINCRBY / PFADD / PUBLISH (stats, uniques, live)

"Ingestion got slow" becomes "the INSERT waits on a lock" or "COMMIT takes
5 ms: the disk is slow", instead of a guess.

    job build_rollups                                 0.9 s  (the worker, CONSUMER)
      ├─ SELECT pg_try_advisory_xact_lock(7303)
      └─ INSERT INTO rollup_hourly ... (one per 60-minute window)

Android analogy: Firebase Performance traces (a custom trace with metrics
on it), but on the server and down to each SQL statement.

TRACKLITE vs ROAMREADY
- No job here is queued BY A REQUEST (every worker job is a cron), so the
  `trace_context` hand-over RoamReady needed is left out: each cron run
  starts its own trace (`traced_job`).
- No outgoing HTTP calls (no third party): no httpx instrumentation.
- The live stream (/events/live) is not traced: one span that lasts as long
  as somebody watches (minutes, hours) only hides the useful ones.
- What a span must NEVER contain: the write key (the Authorization header,
  which the instrumentation doesn't record), the events themselves (the
  body is never recorded either), the query string (`?userId=`,
  `?anonymousId=` name a person: dropped, see drop_query_string), and SQL
  parameters (the SQLAlchemy instrumentation records the statement with
  its $1 placeholders, never the values). tests/test_tracing.py checks all four.

SAMPLING: an analytics backend is busy all the time. At 1,000 batches a
second, every trace kept is 1,000 traces a second to send and store. Compose
keeps one in ten (COMPOSE_OTEL_SAMPLE_RATIO); the decision is made once, at
the root, and every child follows it (ParentBased), so a trace is never
half-kept. The ingestion load test measured what tracing costs
(docs/PHASE_8_SUMMARY.md).

NOISE CONTROL: arq polls Redis twice a second; the pool pings the database.
Those calls happen outside any request or job, so they'd each become a
one-span trace, thousands per hour. The sampler drops any CLIENT span that
has no parent (`SkipOrphanClientSpans`): a Redis or SQL call only shows up
as part of the work that made it.
"""

import functools
import logging
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SimpleSpanProcessor, SpanExporter
from opentelemetry.sdk.trace.sampling import Decision, ParentBased, Sampler, SamplingResult, TraceIdRatioBased
from opentelemetry.trace import SpanKind
from sqlalchemy.engine import Engine

from app.core.config import settings

logger = logging.getLogger(__name__)

# Set by setup_tracing(); None = tracing is off and everything here is a no-op.
_provider: TracerProvider | None = None

# Not traced at all (a regex per entry, matched against the URL):
#   /health, /ready     load balancers and Docker call them every few seconds
#   .../events/live     an SSE stream: one span as long as the viewer stays
NOT_TRACED_URLS = "/health,/ready,/api/v1/projects/[^/]+/events/live"


class SkipOrphanClientSpans(Sampler):
    """
    Decides for ROOT spans only (ParentBased below handles children: they
    follow their parent's decision, so a trace is never half-kept).
    """

    def __init__(self, ratio: float):
        self._ratio = TraceIdRatioBased(ratio)

    def should_sample(self, parent_context, trace_id, name, kind=None, attributes=None, links=None, trace_state=None):
        if kind == SpanKind.CLIENT:
            # A database or Redis call with nobody above it: arq's polling, pool pings.
            return SamplingResult(Decision.DROP)
        return self._ratio.should_sample(parent_context, trace_id, name, kind, attributes, links, trace_state)

    def get_description(self) -> str:
        return f"SkipOrphanClientSpans({self._ratio.get_description()})"


def setup_tracing(service_name: str, engines: Sequence[Engine], exporter: SpanExporter | None = None) -> TracerProvider | None:
    """
    Turns tracing on for this process (API or worker), if OTEL_ENABLED or an
    exporter is given (the tests pass an in-memory one). Instruments the
    given SQLAlchemy engines (their .sync_engine) and every Redis client.
    """
    global _provider
    if exporter is None and not settings.otel_enabled:
        return None
    from opentelemetry.instrumentation.redis import RedisInstrumentor
    from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor

    provider = TracerProvider(
        resource=Resource.create({"service.name": service_name, "service.version": settings.app_version}),
        sampler=ParentBased(root=SkipOrphanClientSpans(settings.otel_sample_ratio)),
    )
    if exporter is None:
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

        # BATCH: spans are collected and sent every few seconds by a
        # background thread; a request never waits for Jaeger. When Jaeger is
        # down, the queue (2,048 spans) fills and new spans are DROPPED: the
        # API keeps answering, it only loses traces.
        endpoint = settings.otel_exporter_endpoint.rstrip("/") + "/v1/traces"
        provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint)))
        logger.info("Tracing on: %s -> %s (sample ratio %s)", service_name, endpoint, settings.otel_sample_ratio)
    else:
        provider.add_span_processor(SimpleSpanProcessor(exporter))

    for engine in engines:
        # skip_dep_check: the instrumentation declares "sqlalchemy < 2.1" (not
        # yet certified for 2.1) and, without this, instruments NOTHING (one
        # log line, easy to miss: RoamReady's finding). It only uses the
        # engine events before/after_cursor_execute and handle_error,
        # unchanged in 2.1; tests/test_tracing.py checks the SQL spans really
        # appear, so an upgrade that breaks it fails there, not silently.
        SQLAlchemyInstrumentor().instrument(engine=engine, tracer_provider=provider, skip_dep_check=True)
    RedisInstrumentor().instrument(tracer_provider=provider)
    _provider = provider
    return provider


def drop_query_string(span, scope: dict) -> None:
    """
    The instrumentation records the full URL, query string included, in
    `http.url`. TrackLite's query strings can name a PERSON
    (GET /projects/{id}/people?userId=sara@example.com, ?anonymousId=...):
    personal data that the request log already leaves out (middleware.py),
    and the traces must too. Called as the server span starts.
    """
    if span is None or not span.is_recording():
        return
    host = dict(scope.get("headers") or []).get(b"host", b"").decode("latin1")
    span.set_attribute("http.url", f"{scope.get('scheme', 'http')}://{host}{scope.get('path', '')}")


def instrument_app(app) -> None:
    """
    A SERVER span per request (not for NOT_TRACED_URLS), with no query
    string (drop_query_string) and without the 2-3 "http send" child spans
    the ASGI layer adds to every response (noise: they only time handing
    bytes to Uvicorn).
    """
    if _provider is None:
        return
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

    FastAPIInstrumentor.instrument_app(
        app,
        tracer_provider=_provider,
        excluded_urls=NOT_TRACED_URLS,
        server_request_hook=drop_query_string,
        exclude_spans=["send", "receive"],
    )
    # Starlette builds its middleware stack on the first request; an app
    # that already served requests (the tests) must rebuild it.
    app.middleware_stack = None


def shutdown_tracing() -> None:
    """At process exit: send the spans still waiting in the batch, then stop. Also undoes the instrumentation."""
    global _provider
    if _provider is None:
        return
    from opentelemetry.instrumentation.redis import RedisInstrumentor
    from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor

    SQLAlchemyInstrumentor().uninstrument()
    RedisInstrumentor().uninstrument()
    _provider.shutdown()
    _provider = None


def current_trace_id() -> str | None:
    """
    The 32-hex-digit trace id, for logs and the X-Trace-Id header. None
    without a span, AND for a trace the sampler didn't keep: its id exists
    (it travels on, so its children follow the "no"), but Jaeger never
    receives it. Found in the first Compose run: at 1 in 10, every response
    had an X-Trace-Id and 9 in 10 led nowhere.
    """
    context = trace.get_current_span().get_span_context()
    if not context.is_valid or not context.trace_flags.sampled:
        return None
    return format(context.trace_id, "032x")


def add_span_attributes(attributes: dict[str, Any]) -> None:
    """
    Puts numbers on the span running now (the request's): Jaeger can then
    search for "batches with rejected > 0". A no-op when tracing is off or
    this trace wasn't sampled (the span isn't recording).
    """
    span = trace.get_current_span()
    if span.is_recording():
        span.set_attributes(attributes)


def traced_job(function: Callable[..., Awaitable[Any]]) -> Callable[..., Awaitable[Any]]:
    """
    Wraps an arq job function: one CONSUMER span per run, the root of its
    own trace. functools.wraps keeps the name: arq registers jobs by it.
    """

    @functools.wraps(function)
    async def run(ctx: dict, *args: Any, **kwargs: Any) -> Any:
        if _provider is None:
            return await function(ctx, *args, **kwargs)
        tracer = _provider.get_tracer("tracklite.jobs")
        attributes = {
            "messaging.system": "arq",
            "messaging.operation.type": "process",
            "messaging.message.id": str(ctx.get("job_id", "-")),
            "arq.job_try": int(ctx.get("job_try") or 1),
        }
        # start_as_current_span records an exception and marks the span as an
        # ERROR by itself (and re-raises it: arq still sees the failure).
        with tracer.start_as_current_span(f"job {function.__name__}", kind=SpanKind.CONSUMER, attributes=attributes) as span:
            result = await function(ctx, *args, **kwargs)
            if result is not None:
                span.set_attribute("arq.result", str(result)[:200])
            return result

    return run
