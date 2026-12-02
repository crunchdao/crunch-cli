import logging
from abc import ABC, abstractmethod
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from queue import Empty as QueueEmpty
from queue import Queue
from threading import Event, Thread
from typing import Any, Callable, Iterator, TypeAlias

from retry import retry

from crunch.api import RunnerRun
from crunch.api._domain.runner import EndedRunnerRunSpan, RunnerRunMetric, RunnerRunSpan, RunnerRunSpanStatus, StartedRunnerRunSpan
from crunch.runner.types import KwargsLike


class TraceExporter(ABC):

    @abstractmethod
    def push(self, spans: list[RunnerRunSpan], metrics: list[RunnerRunMetric]):
        ...


class VoidTraceExporter(TraceExporter):

    def push(self, spans: list[RunnerRunSpan], metrics: list[RunnerRunMetric]):
        pass


class LocalTraceExporter(TraceExporter):

    def __init__(self):
        self.span_by_id: dict[int, LocalSpan] = {}
        self.metrics: list[RunnerRunMetric] = []

    def reset(self):
        self.span_by_id.clear()
        self.metrics.clear()

    def push(self, spans: list[RunnerRunSpan], metrics: list[RunnerRunMetric]):
        for span in spans:
            if isinstance(span, StartedRunnerRunSpan):
                self.span_by_id[span.id] = LocalSpan(
                    id=span.id,
                    parent_id=span.parent_id,
                    description=span.description,
                    status=span.status,
                    attributes=span.attributes,
                    started_at=span.started_at,
                    ended_at=None,
                    error=None,
                )
            elif isinstance(span, EndedRunnerRunSpan):
                local_span = self.span_by_id[span.id]
                assert local_span is not None, f"ended span {span.id} has no matching started span?"

                local_span.ended_at = span.ended_at
                local_span.status = span.status
                local_span.error = span.error

        self.metrics.extend(metrics)


@dataclass
class LocalSpan:

    id: int
    parent_id: int | None
    description: str
    status: RunnerRunSpanStatus
    attributes: dict[str, Any] | None
    started_at: datetime
    ended_at: datetime | None
    error: str | None


class RemoteTraceExporter(TraceExporter):

    def __init__(self, run: RunnerRun):
        self.run = run

    @retry(tries=3, delay=10, backoff=5, jitter=(1, 5), logger=None)
    def push(self, spans: list[RunnerRunSpan], metrics: list[RunnerRunMetric]):
        self.run.report_traces(
            spans=spans,
            metrics=metrics
        )


class GpuPresence(Enum):
    AVAILABLE = "AVAILABLE"
    UNAVAILABLE = "UNAVAILABLE"
    AUTO_DETECT = "AUTO_DETECT"


Attributes: TypeAlias = dict[str, Any]


def _now_utc() -> datetime:
    return datetime.now(tz=timezone.utc).replace(tzinfo=None)


GpuUsage: TypeAlias = tuple[int | None, int | None]
"""The GPU utilization (%) and the VRAM used (bytes)."""


def _no_gpu_usage() -> GpuUsage:
    return None, None


@contextmanager
def _open_gpu_usage_reader(gpu_presence: GpuPresence, logger: logging.Logger) -> Iterator[Callable[[], GpuUsage]]:
    """
    Gives a function that reads the usage of the first GPU, and never raises.
    After its first failure (the GPU fell off the bus, ...), it only gives `None`s: the other metrics keep being sent.
    """

    if gpu_presence == GpuPresence.UNAVAILABLE:
        yield _no_gpu_usage
        return

    import pynvml  # pyright: ignore[reportMissingTypeStubs]

    nvml_initialized = False

    try:
        pynvml.nvmlInit()
        nvml_initialized = True

        gpu_handle = pynvml.nvmlDeviceGetHandleByIndex(0)  # pyright: ignore[reportUnknownMemberType]
    except pynvml.NVMLError as error:
        if gpu_presence == GpuPresence.AVAILABLE:
            logger.error(f"[pynvml] failed to initialize: {error}")

        gpu_handle = None

    def read() -> GpuUsage:
        nonlocal gpu_handle

        if gpu_handle is None:
            return _no_gpu_usage()

        try:
            return (  # pyright: ignore[reportReturnType]
                pynvml.nvmlDeviceGetUtilizationRates(gpu_handle).gpu,  # pyright: ignore[reportUnknownMemberType]
                pynvml.nvmlDeviceGetMemoryInfo(gpu_handle).used,  # pyright: ignore[reportUnknownMemberType]
            )
        except pynvml.NVMLError as error:
            logger.error(f"[pynvml] failed to read the gpu usage, no longer reading it: {error}")

            gpu_handle = None
            return _no_gpu_usage()

    try:
        yield read
    finally:
        if nvml_initialized:
            try:
                pynvml.nvmlShutdown()
            except pynvml.NVMLError as error:
                logger.error(f"[pynvml] failed to shut down: {error}")


class RunnerTracer:

    def __init__(
        self,
        exporter: TraceExporter,
        *,
        logger: logging.Logger,
        gpu_presence: GpuPresence = GpuPresence.AUTO_DETECT,
        batch_delay: int = 5,
        metrics_delay: int = 10,
        stop_timeout: float = 30,
    ):
        self.exporter = exporter
        self.logger = logger
        self.gpu_presence = gpu_presence
        self.batch_delay = batch_delay
        self.metrics_delay = metrics_delay
        self.stop_timeout = stop_timeout

        self._span_counter = 0
        self._current_parent_id: int | None = None

        self._queue: Queue[RunnerRunSpan | RunnerRunMetric] = Queue()
        self._stop_event = Event()

        self._worker_thread = Thread(target=self._worker_loop, daemon=True)
        self._metrics_thread = Thread(target=self._metrics_loop, daemon=True)

    def next_span_id(self) -> int:
        self._span_counter += 1
        return self._span_counter

    def emit(self, item: RunnerRunSpan | RunnerRunMetric):
        if not self._stop_event.is_set():
            self._queue.put(item)

    def _get_batch(self) -> list[RunnerRunSpan | RunnerRunMetric] | None:
        try:
            item = self._queue.get(timeout=0.5)
        except QueueEmpty:
            return None

        batch: list[RunnerRunSpan | RunnerRunMetric] = [item]

        while True:
            try:
                batch.append(self._queue.get_nowait())
            except QueueEmpty:
                break

        return batch

    def _worker_loop(self):
        while not self._stop_event.wait(self.batch_delay) or not self._queue.empty():
            batch = self._get_batch()
            if batch is None:
                continue

            spans = [item for item in batch if isinstance(item, RunnerRunSpan)]
            metrics = [item for item in batch if isinstance(item, RunnerRunMetric)]

            try:
                self.exporter.push(spans=spans, metrics=metrics)
            except Exception as exception:
                self.logger.error(f"dropped {len(spans)} spans and {len(metrics)} metrics: {exception.__class__.__name__}({exception})")
            finally:
                for _ in range(len(batch)):
                    self._queue.task_done()

    def _metrics_loop(self):
        import psutil

        with _open_gpu_usage_reader(self.gpu_presence, self.logger) as read_gpu_usage:
            while not self._stop_event.wait(self.metrics_delay):
                gpu, vram = read_gpu_usage()

                self.emit(RunnerRunMetric(
                    timestamp=_now_utc(),
                    cpu=psutil.cpu_percent(interval=None),
                    ram=psutil.virtual_memory().used,
                    disk=psutil.disk_usage('/').used,
                    gpu=gpu,
                    vram=vram,
                ))

    def start(self):
        if self._worker_thread.is_alive():
            raise RuntimeError("tracer is already running")

        self._worker_thread.start()
        self._metrics_thread.start()

    def stop(self):
        self._stop_event.set()
        self._metrics_thread.join(timeout=2)

        self._worker_thread.join(timeout=self.stop_timeout)
        if self._worker_thread.is_alive():
            self.logger.error(f"gave up sending the last spans and metrics after {self.stop_timeout} seconds ({self._queue.qsize()} still queued)")

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):  # pyright: ignore[reportMissingParameterType, reportUnknownParameterType]
        self.stop()

    @contextmanager
    def span(
        self,
        description: str,
        attributes: Attributes | None = None,
        skip: bool = False,
    ):
        if skip:
            yield
            return

        previous_parent_id = self._current_parent_id

        span_id = self.next_span_id()
        self._current_parent_id = span_id
        started_at = _now_utc()

        self.emit(StartedRunnerRunSpan(
            id=span_id,
            parent_id=previous_parent_id,
            description=description,
            started_at=started_at,
            attributes=attributes,
        ))

        end_status = RunnerRunSpanStatus.ENDED
        end_error = None

        try:
            yield
        except BaseException as exception:
            end_status = RunnerRunSpanStatus.FAILED
            end_error = f"{exception.__class__.__name__}({str(exception)})"
            raise
        finally:
            self._current_parent_id = previous_parent_id

            self.emit(EndedRunnerRunSpan(
                id=span_id,
                parent_id=previous_parent_id,
                description=description,
                status=end_status,
                started_at=started_at,
                ended_at=_now_utc(),
                error=end_error,
                attributes=attributes,
            ))


def to_execute_span_attributes(
    command: str,
    parameters: KwargsLike | None,
    span_hidden_parameters: list[str] | None = None,
    span_attributes: KwargsLike | None = None,
) -> dict[str, Any]:
    attributes: dict[str, Any] = {
        "command": command,
    }

    if parameters is not None:
        hidden_parameters = set(span_hidden_parameters or [])

        parameters = {
            key: value
            for key, value in parameters.items()
            if not key.endswith("_path") and key not in hidden_parameters
        }

        if len(parameters) > 0:
            attributes["parameters"] = parameters

    if span_attributes is not None:
        attributes.update(span_attributes)

    return attributes
