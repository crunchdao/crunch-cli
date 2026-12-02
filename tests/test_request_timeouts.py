import logging
import time
from threading import Event
from unittest import mock

import pytest
import requests

from crunch.api._endpoint import EndpointClient
from crunch.constants import DEFAULT_HTTP_TIMEOUT
from crunch.runner.tracing import GpuPresence, RunnerRunMetric, RunnerRunSpan, RunnerTracer, TraceExporter


def _sent_timeout(client: EndpointClient | None = None, **arguments: object) -> object:
    client = client or EndpointClient("https://api.example.com/", auth=None)

    with mock.patch.object(requests.Session, "request", return_value=None) as request:
        client.request("GET", "/v1/anything", **arguments)  # pyright: ignore[reportArgumentType]

    return request.call_args.kwargs["timeout"]


def test_api_requests_have_a_timeout_by_default():
    assert _sent_timeout() == DEFAULT_HTTP_TIMEOUT


def test_api_requests_use_the_client_timeout():
    assert _sent_timeout(EndpointClient("https://api.example.com/", auth=None, timeout=60)) == 60


def test_api_requests_keep_their_own_timeout():
    assert _sent_timeout(timeout=5) == 5


class _NeverAnsweringExporter(TraceExporter):

    def __init__(self):
        self.pushing = Event()
        self.released = Event()

    def push(self, spans: list[RunnerRunSpan], metrics: list[RunnerRunMetric]):
        self.pushing.set()
        self.released.wait()


def test_tracer_stops_even_when_the_api_never_answers(caplog: pytest.LogCaptureFixture):
    exporter = _NeverAnsweringExporter()
    logger = logging.getLogger("test-tracer")
    tracer = RunnerTracer(exporter, logger=logger, gpu_presence=GpuPresence.UNAVAILABLE, batch_delay=0, stop_timeout=0.5)

    try:
        tracer.start()
        with tracer.span("stuck"):
            pass

        assert exporter.pushing.wait(5), "the worker sends the span"

        start = time.monotonic()
        with caplog.at_level(logging.ERROR, logger="test-tracer"):
            tracer.stop()

        assert time.monotonic() - start < 3
        assert "gave up sending the last spans and metrics after 0.5 seconds" in caplog.text
    finally:
        exporter.released.set()
