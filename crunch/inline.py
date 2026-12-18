import json
import logging
import os
import sys
from functools import cached_property
from textwrap import dedent
from types import ModuleType
from typing import TYPE_CHECKING, Any

import click

from crunch.__version__ import __version__
from crunch.api import ApiException, Competition, CompetitionFormat, CompetitionMode, CrunchNotFoundException, MissingPhaseDataException, RoundIdentifierType, WebUrlFormatter
from crunch.constants import DEFAULT_MAIN_FILE_PATH, DEFAULT_MODEL_DIRECTORY
from crunch.download import NotEnoughSpaceError
from crunch.notebook import IPyNbNotAvailableError, NotebookEnvironment, NotebookSecretNotAccessibleError
from crunch.repository import Repository
from crunch.runner import is_inside
from crunch.runner.types import KwargsLike
from crunch.unstructured import RunnerModule, SubmissionModule, deduce_code_loader
from crunch.utils import is_running_inside_notebook

if TYPE_CHECKING:
    import pandas

    from crunch.api._domain.runner import RunnerRunMetric
    from crunch.runner.tracing import LocalSpan


class _Inline:

    def __init__(
        self,
        *,
        user_module: ModuleType,
        model_directory_path: str,
        logger: logging.Logger,
        has_gpu: bool = False,
    ):
        import psutil

        from crunch.runner.tracing import LocalTraceExporter

        self.user_module = user_module
        self.model_directory_path = model_directory_path
        self.logger = logger
        self.has_gpu = has_gpu

        if is_inside:
            raise RuntimeError("doing `crunch.load_notebook()` in the cloud environment is not supported, see: https://crnch.me/cloud-load-notebook")

        self._trace_exporter = LocalTraceExporter()
        self._notebook_environment = NotebookEnvironment.detect()

        print(f"loaded crunch tools for module: {user_module}")

        if not is_running_inside_notebook():
            print(f"[warning] doing `crunch.load_notebook()` outside a notebook is not the intended usage, see: https://crnch.me/python-load-notebook", file=sys.stderr)

        print()

        version = __version__
        print(f"cli version: {version}")

        available_ram = psutil.virtual_memory().total / (1024 ** 3)
        print(f"available ram: {available_ram:.2f} gb")

        cpu_count = psutil.cpu_count()
        print(f"available cpu: {cpu_count} core")

        try:
            competition = self._competition
            print(f"competition: {competition.name}")
        except NotebookSecretNotAccessibleError as error:
            print(f"[warning] could not authenticate with the notebook secret: {error}", file=sys.stderr)
            raise click.Abort()
        except Exception as error:
            print(f"[warning] could not load the competition: {error}", file=sys.stderr)
            raise click.Abort() from error

        print(f"----")

    @cached_property
    def _repository(self) -> Repository:
        return Repository.open()

    @cached_property
    def _competition(self) -> Competition:
        _, project = self._repository.create_client()
        competition = project.competition.reload()

        return competition

    def load_data(
        self,
        round_number: RoundIdentifierType = "@current",
        force: bool = False,
        verbose: bool = False,
        **kwargs: KwargsLike,
    ) -> tuple["pandas.DataFrame | None", "pandas.DataFrame | None", "pandas.DataFrame | None"]:
        from crunch.command.download import download, download_no_data_available, download_not_enough_space

        try:
            (
                data_directory_path,
                _,
            ) = download(
                self._repository,
                round_number=round_number,
                force=force,
                logger=self.logger,
                verbose=verbose,
            )
        except (CrunchNotFoundException, MissingPhaseDataException):
            download_no_data_available()
            raise click.Abort()
        except NotEnoughSpaceError as error:
            download_not_enough_space(error, next_step="try again")
            raise click.Abort()

        competition_format = self._competition.format
        if competition_format == CompetitionFormat.UNSTRUCTURED:
            module = self._runner_module
            if module is None or module.get_load_data_function(ensure=False) is None:
                self.logger.info("Please follow the competition instructions to load the data.")
                return None, None, None

            return module.load_data(
                data_directory_path=data_directory_path,
                logger=self.logger,
            )

        else:
            raise NotImplementedError(f"{competition_format.name} competition format is not supported anymore")

    def test(
        self,
        force_first_train: bool = True,
        train_frequency: int = 1,
        raise_abort: bool = False,
        round_number: RoundIdentifierType = "@current",
        no_determinism_check: bool | None = None,
        skip_whitelisted_library_scan: bool = False,
    ):
        from . import library, tester

        competition = self._competition

        self._trace_exporter.reset()

        try:
            if not skip_whitelisted_library_scan:
                library.scan(
                    module=self.user_module,
                    logger=self.logger,
                )
                self.logger.warning("")

            tester.run(
                self._repository,
                self.user_module,
                self._runner_module,
                self.model_directory_path,
                force_first_train,
                train_frequency,
                round_number,
                competition,
                self.has_gpu,
                no_determinism_check,
                self._trace_exporter,
            )
        except KeyboardInterrupt:
            self.logger.error(f"Cancelled!")
        except click.Abort as abort:
            self.logger.error(f"Aborted!")

            if raise_abort:
                raise abort

    def _detect_plotly(self) -> bool:
        try:
            import plotly  # pyright: ignore[reportMissingTypeStubs, reportUnusedImport]
            return True
        except ImportError:
            self.logger.error(f"`plotly` is not installed, please install it to show usage metrics")
            return False

    def show_usage(self):
        metric_objects = self._trace_exporter.metrics
        if not len(metric_objects):
            self.logger.warning("No usage metrics collected, make sure to call this method after calling `.test()`")
            return

        if self._detect_plotly():
            return _create_usage_figure(metric_objects)

    def show_timings(self):
        span_objects = list(self._trace_exporter.span_by_id.values())
        if not len(span_objects):
            self.logger.warning("No spans collected, make sure to call this method after calling `.test()`")
            return

        if self._detect_plotly():
            return _create_timeline_figure(span_objects)

    def submit(
        self,
        message: str | None = None,
        model_directory_relative_path: str = "",
        include_installed_packages_version: bool = False,
        notebook_file_name: str = "notebook.ipynb",
        main_file_name: str = DEFAULT_MAIN_FILE_PATH,
        print_convert_logs: bool = False,
        verbose: bool = False,
    ):
        if message is None:
            message = input("Message: ")

        if not model_directory_relative_path or os.path.realpath(model_directory_relative_path) == os.path.realpath("."):
            model_directory_relative_path = DEFAULT_MODEL_DIRECTORY

        try:
            from IPython.display import Markdown, display  # type: ignore
        except ImportError as error:
            print(f"submit: could not import ipython, are you running in a notebook?", file=sys.stderr)
            print(f"submit: catched error: {error}", file=sys.stderr)
            return

        try:
            ipynb = self._notebook_environment.extract_ipynb()
        except IPyNbNotAvailableError as error:
            web_url_formatter = WebUrlFormatter.from_env()
            nice_url = web_url_formatter.submit_notebook(self._competition.name)
            real_url = web_url_formatter.submit_notebook(
                self._competition.name,
                project_name=self._repository.get_project().project_name,
                message=message,
            )

            platform_name, gif_file_name = self._notebook_environment.display_name_and_gif(have_runs=self._does_create_run)

            display(Markdown(dedent(f"""
                ---

                Your work could not be submitted automatically, please do so manually:
                1. Download your Notebook from {platform_name}
                2. Upload it to the Crunch platform
                3. Create a run to validate it

                ### >> [{nice_url}]({real_url})

                <img alt="Download and Submit Notebook" src="https://raw.githubusercontent.com/crunchdao/competitions/refs/heads/master/documentation/animations/{gif_file_name}" height="600px" />

                <br />
                <small>Error preventing submit: <code>{error}</code> for {self._notebook_environment.__class__.__name__}</small>
            """)))
            return

        files_before = set(os.listdir("."))

        try:
            return self._do_submit(
                ipynb=ipynb,
                message=message,
                model_directory_relative_path=model_directory_relative_path,
                include_installed_packages_version=include_installed_packages_version,
                notebook_file_name=notebook_file_name,
                main_file_name=main_file_name,
                print_convert_logs=print_convert_logs,
                verbose=verbose,
            )
        except click.Abort:
            print("aborted", file=sys.stderr)
        finally:
            files_after = set(os.listdir("."))
            new_files = files_after - files_before

            for file in new_files:
                try:
                    os.unlink(file)
                except FileNotFoundError:
                    pass

    def _do_submit(
        self,
        ipynb: Any,
        message: str,
        model_directory_relative_path: str,
        include_installed_packages_version: bool,
        notebook_file_name: str,
        main_file_name: str,
        print_convert_logs: bool,
        verbose: bool,
    ):
        from IPython.display import Markdown, display  # type: ignore

        from crunch.command.convert import convert
        from crunch.command.push import push

        with open(notebook_file_name, "w") as fd:
            json.dump(ipynb, fd)

        try:
            convert(
                notebook_file_path=notebook_file_name,
                python_file_path=main_file_name,
                write_requirements=True,
                write_embedded_files=True,
                no_freeze=True,  # will be frozen on push
                overwrite=True,
                verbose=print_convert_logs,
            )
        except SystemExit as error:
            if error.code != 0:
                print("conversion failed", file=sys.stderr)
                return

        try:
            submission = push(
                repository=self._repository,
                message=message,
                main_file_path=main_file_name,
                model_directory_relative_path=model_directory_relative_path,
                include_installed_packages_version=include_installed_packages_version,
                no_afterword=True,
                dry=False,
                fallback_submitter_imprint=self._submitter_imprint,
                freeze_opt_out_hint="`include_installed_packages_version=False`",
                load_submission_module=lambda: self._submission_module,
                verbose=verbose,
            )
        except ApiException as error:
            print("\n---")
            error.print_helper()
            return

        _, project = self._repository.create_client()
        web_url_formatter = WebUrlFormatter.from_env()

        if self._does_create_run:
            gif_file_name = "create-run.gif"
            run_url = web_url_formatter.create_run(
                self._competition.name,
                user_login=project.user.login,
                project_name=project.name,
                submission_number=submission.number,
            )
        else:
            gif_file_name = "create-deployment.gif"
            run_url = web_url_formatter.deploy_submission(
                self._competition.name,
                user_login=project.user.login,
                project_name=project.name,
                submission_number=submission.number,
                submission_id=submission.id,
            )

        display(Markdown(dedent(f"""
            ---

            Next step is to run your submission in the cloud:

            ### >> {run_url}

            <img alt="Run in the Cloud" src="https://raw.githubusercontent.com/crunchdao/competitions/refs/heads/master/documentation/animations/{gif_file_name}" height="600px" />
        """)))

    def push_prediction(
        self,
        message: str | None = None,
        prediction_directory_path: str | None = None,
        verbose: bool = False,
    ):
        from crunch.command.push import push_prediction

        if message is None:
            message = input("Message: ")

        try:
            push_prediction(
                repository=self._repository,
                message=message,
                prediction_directory_path=prediction_directory_path or self._repository.prediction_directory_path,
                dry=False,
                fallback_submitter_imprint=self._submitter_imprint,
                load_submission_module=lambda: self._submission_module,
                verbose=verbose,
            )
        except ApiException as error:
            print("\n---")
            error.print_helper()
        except click.Abort:
            print("aborted", file=sys.stderr)

    @property
    def _does_create_run(self) -> bool:
        return self._competition.mode == CompetitionMode.OFFLINE

    @property
    def _submitter_imprint(self) -> str:
        return f"human/notebook/{self._notebook_environment.name}"

    @property
    def is_inside_runner(self):
        return is_inside

    @cached_property
    def _runner_module(self):
        loader = deduce_code_loader(
            competition_name=self._competition.name,
            file_name="runner",
        )

        return RunnerModule.load(loader)

    @cached_property
    def _submission_module(self):
        loader = deduce_code_loader(
            competition_name=self._competition.name,
            file_name="submission",
        )

        return SubmissionModule.load(loader)

    def __getattr__(self, key: str):
        import crunch

        return getattr(crunch, key)


def load(
    module_name_or_module: ModuleType | str = "__main__",
    model_directory_path: str = DEFAULT_MODEL_DIRECTORY,
):
    import crunch.tester as tester

    if isinstance(module_name_or_module, str):
        module = sys.modules[module_name_or_module]
    else:
        module = module_name_or_module

    logger = tester.install_logger()
    return _Inline(
        user_module=module,
        model_directory_path=model_directory_path,
        logger=logger,
    )


def _create_usage_figure(metric_objects: list["RunnerRunMetric"]):
    import pandas
    import plotly.graph_objects as go

    has_gpu = metric_objects[0].gpu is not None
    metrics = pandas.DataFrame([
        {
            "timestamp": metric.timestamp,
            "cpu": metric.cpu,
            "ram": metric.ram,
            "disk": metric.disk,
            "gpu": metric.gpu,
            "vram": metric.vram,
        }
        for metric in metric_objects
    ])

    LINE_COLORS = {
        "cpu": "#38bdf8",
        "ram": "#a855f7",
        "disk": "#f43f5e",
        "gpu": "#10b981",
        "vram": "#f59e0b",
    }

    for column in ["ram", "disk", "vram"]:
        metrics[f"{column}_gb"] = metrics[column] / 1024 ** 3

    figure = go.Figure()

    figure.add_trace(go.Scatter(  # pyright: ignore[reportUnknownMemberType]
        x=metrics["timestamp"],
        y=metrics["cpu"],
        name="CPU",
        line=dict(color=LINE_COLORS["cpu"], width=2),
        mode="lines",
        hovertemplate="CPU: %{y:.2f}%<extra></extra>",
        yaxis="y",
    ))

    figure.add_trace(go.Scatter(  # pyright: ignore[reportUnknownMemberType]
        x=metrics["timestamp"],
        y=metrics["ram_gb"],
        name="RAM",
        line=dict(color=LINE_COLORS["ram"], width=2),
        mode="lines",
        hovertemplate="RAM: %{y:.2f} GB<extra></extra>",
        yaxis="y2",
    ))

    figure.add_trace(go.Scatter(  # pyright: ignore[reportUnknownMemberType]
        x=metrics["timestamp"],
        y=metrics["disk_gb"],
        name="Disk",
        line=dict(color=LINE_COLORS["disk"], width=2),
        mode="lines",
        hovertemplate="Disk: %{y:.2f} GB<extra></extra>",
        yaxis="y3",
    ))

    if has_gpu:
        figure.add_trace(go.Scatter(  # pyright: ignore[reportUnknownMemberType]
            x=metrics["timestamp"],
            y=metrics["gpu"],
            name="GPU",
            line=dict(color=LINE_COLORS["gpu"], width=2),
            mode="lines",
            hovertemplate="GPU: %{y:.2f}%<extra></extra>",
            yaxis="y",
        ))

        figure.add_trace(go.Scatter(  # pyright: ignore[reportUnknownMemberType]
            x=metrics["timestamp"],
            y=metrics["vram_gb"],
            name="VRAM",
            line=dict(color=LINE_COLORS["vram"], width=2),
            mode="lines",
            hovertemplate="VRAM: %{y:.2f} GB<extra></extra>",
            yaxis="y4",
        ))

    def axis_color_style(title: str, color: str) -> dict:  # pyright: ignore[reportUnknownParameterType, reportMissingTypeArgument]
        return dict(
            linecolor=color,
            tickcolor=color,
            tickfont=dict(color=color),
            title=dict(text=title, font=dict(color=color)),
        )

    figure.update_layout(  # pyright: ignore[reportUnknownMemberType]
        height=400,
        legend=dict(
            orientation="h",
            yanchor="bottom",
            y=1.02,
            xanchor="left",
            x=0,
        ),
        hoversubplots="axis",
        hovermode="x unified",
        hoverdistance=-1,
        spikedistance=-1,
        margin=dict(t=0, l=80, r=0, b=40),

        xaxis=dict(
            tickformat="%H:%M:%S",
        ),

        # CPU / GPU (%)
        yaxis=dict(
            range=[0, 100],
            ticksuffix="%",
            side="left",
            **axis_color_style("Usage (%)", "#000"),  # pyright: ignore[reportUnknownArgumentType]
        ),

        # RAM (GB)
        yaxis2=dict(
            ticksuffix=" GB",
            overlaying="y",
            side="right",
            **axis_color_style("RAM (GB)", LINE_COLORS["ram"]),  # pyright: ignore[reportUnknownArgumentType]
        ),

        # Disk (GB)
        yaxis3=dict(
            ticksuffix=" GB",
            overlaying="y",
            anchor="free",
            side="right",
            autoshift=True,
            **axis_color_style("Disk (GB)", LINE_COLORS["disk"]),  # pyright: ignore[reportUnknownArgumentType]
        ),

        # VRAM (GB)
        yaxis4=(
            dict(
                ticksuffix=" GB",
                overlaying="y",
                anchor="free",
                side="right",
                autoshift=True,
                **axis_color_style("VRAM (GB)", LINE_COLORS["vram"]),  # pyright: ignore[reportUnknownArgumentType]
            )
            if has_gpu else {}
        ),
    )

    return figure


def _create_timeline_figure(span_objects: list["LocalSpan"]):
    import plotly.graph_objects as go

    from crunch.api._domain.runner import RunnerRunSpanStatus

    STATUS_COLOR = {
        RunnerRunSpanStatus.STARTED: "#dde843",
        RunnerRunSpanStatus.ENDED: "#0da54f",
        RunnerRunSpanStatus.FAILED: "#ef4343",
    }

    first_started_at = min((span.started_at for span in span_objects), default=None)

    span_dicts: list[dict[str, Any]] = []
    for span in span_objects:
        description = span.description
        attributes = span.attributes

        if attributes is not None:
            if description == "execute" and span.attributes is not None and span.attributes.get("command") is not None:
                description = f"{description} [{span.attributes['command']}]"

            attributes = json.dumps(attributes)

        span_dicts.append({
            "id": str(span.id),
            "parent_id": str(span.parent_id) if span.parent_id is not None else "",
            "description": description,
            "duration": (span.ended_at - span.started_at).total_seconds() if span.ended_at is not None else float("nan"),
            "offset": (span.started_at - first_started_at).total_seconds() if first_started_at is not None else 0.0,
            "status": span.status,
            "attributes": attributes,
            "error": span.error,
        })

    figure = go.Figure()

    for row in span_dicts:
        hovertemplate = (
            "%{customdata[0]}<br>"
            "Duration: %{customdata[1]}<br>"
        )

        duration = row["duration"]
        duration_str = f"{duration:.2f} seconds"

        attributes = row["attributes"]
        if attributes:
            hovertemplate += "Attributes: %{customdata[2]}<br>"

        error = row["error"]
        if error:
            hovertemplate += "Error: %{customdata[3]}<br>"

        figure.add_trace(go.Bar(  # pyright: ignore[reportUnknownMemberType]
            orientation="h",
            x=[row["duration"]],
            y=[row["description"]],
            base=[row["offset"]],
            marker_color=STATUS_COLOR.get(row["status"], "#fff"),
            customdata=[[row["description"], duration_str, attributes, error]],
            hovertemplate=hovertemplate + "<extra></extra>",
            showlegend=False,
        ))

    figure.update_layout(  # pyright: ignore[reportUnknownMemberType]
        height=max(300, len(span_dicts) * 40),
        barmode="overlay",
        xaxis=dict(
            tickformat="%H:%M:%S",
        ),
        yaxis=dict(
            autorange="reversed",
            categoryorder="array",
            categoryarray=[row["description"] for row in span_dicts],
        ),
        margin=dict(t=20, l=150, r=20, b=0),
        hoverlabel=dict(
            bgcolor="white",
            font=dict(color="black"),
        ),
    )

    return figure
