import logging
from abc import ABC, abstractmethod
from datetime import datetime, timedelta
from types import ModuleType
from typing import Any, Callable, Literal, TypeAlias

from crunch.runner.types import KwargsLike
from crunch.utils import Missing

DEFAULT_LOG_LIMITS: tuple[int, int] = (1000, 500)

InstallDataFuse: TypeAlias = bool | Literal["dangerously-keep-data-readable"]
"""
- `True`: the user's code can read the data until the fuse is tripped, which hides it.
- `False`: the user's code can never read the data.
- `"dangerously-keep-data-readable"`: the user's code can always read all of the data, nothing ever hides it. Required to use the data cache, which is read-only: its files cannot be hidden.
"""


class NotEnoughTimeError(Exception):
    """
    Raised by the competition's runner, outside of the user code, when the time left is not enough to finish the run.

    The run is stopped early, and reported as such instead of a crash or a timeout.
    """


class RunnerContext(ABC):

    @property
    @abstractmethod
    def started_at(self) -> datetime:
        pass  # pragma: no cover

    @property
    @abstractmethod
    def timeout(self) -> timedelta | None:
        pass  # pragma: no cover

    @property
    def remaining_duration_before_timeout(self) -> timedelta | None:
        timeout = self.timeout
        if timeout is None:
            return None

        elapsed_time = datetime.now() - self.started_at
        return timeout - elapsed_time

    @property
    @abstractmethod
    def train_frequency(self) -> int:
        pass  # pragma: no cover

    @property
    @abstractmethod
    def force_first_train(self) -> bool:
        pass  # pragma: no cover

    @property
    @abstractmethod
    def is_local(self) -> bool:
        """
        Whether the runner is running in a local (or Colab) environment.
        """

    @property
    @abstractmethod
    def is_submission_phase(self) -> bool:
        """
        Whether the runner is running for the Submission Phase.
        """

    @property
    def is_first_time(self) -> bool:
        if self.is_submission_phase:
            return True

        # 1 is for the submission phase
        return self.chain_height <= 2

    @property
    @abstractmethod
    def chain_height(self) -> int:
        """
        How many consecutive runs are there with the same parameters?
        """

    @property
    @abstractmethod
    def has_model(self) -> bool:
        """
        Whether this submission originally had a model.
        """

    @property
    @abstractmethod
    def is_determinism_check_enabled(self) -> bool:
        pass  # pragma: no cover

    @abstractmethod
    def report_determinism(self, deterministic: bool) -> None:
        pass  # pragma: no cover

    @property
    @abstractmethod
    def logger(self) -> logging.Logger:
        """
        Logger of the runner, to use instead of `log`.
        """

    def log(
        self,
        message: str,
        *,
        important: bool = False,
        error: bool = False,
    ) -> Literal[True]:
        """
        Kept for the existing competitions: new ones must use `logger` instead.
        """

        if error:
            self.logger.error(message)
        elif important:
            self.logger.warning(message)
        else:
            self.logger.info(message)

        return True

    @abstractmethod
    def execute(
        self,
        *,
        command: str,
        parameters: KwargsLike | None = None,
        trace: bool = True,
        span_hidden_parameters: list[str] | None = None,
        span_attributes: KwargsLike | None = None,
        install_data_fuse: InstallDataFuse = True,
        log_limits: tuple[int, int] = DEFAULT_LOG_LIMITS,
    ) -> None:
        """
        Execute a command.

        Parameters:
            command (str): The command to be executed (e.g., "train", "predict", etc.).
            parameters (Optional[KwargsLike]): The parameters of the command.
            trace (bool): Whether to trace the command execution in a span automatically.
            span_hidden_parameters (Optional[List[str]]): The parameters to hide from the span (e.g., contain useless information).
            span_attributes (Optional[KwargsLike]): Additional attributes to merge with the span's attributes.
            install_data_fuse (InstallDataFuse): Whether to temporarily allow data access, which is only restricted after the data fuse is tripped. If disabled, no data access is ever permitted and triggering the fuse has no effect. With `"dangerously-keep-data-readable"`, data access is always permitted and triggering the fuse has no effect.
            log_limits (Tuple[int, int]): The logging output limits are as follows: the first limit is the number of lines as the head and the second limit is the number of lines as the tail. Everything in between will be lost. This is only used in a cloud environment.

        Returns:
            None: This function does not return anything.

        Raises:
            ValueError: If the command fails, the user's code error is re-raised.
        """


class RunnerExecutorContext(ABC):

    @property
    @abstractmethod
    def is_local(self) -> bool:
        pass  # pragma: no cover

    @abstractmethod
    def trip_data_fuse(self) -> None:
        pass  # pragma: no cover


class UserModule(ABC):

    def get_function(
        self,
        name: str,
    ) -> Callable[..., Any]:
        function = getattr(self.module, name, None)

        if not callable(function):
            raise ValueError(f"no `{name}` function found")

        return function

    def get_value(
        self,
        name: str,
        *,
        default: Any = Missing,
    ) -> Any:
        value = getattr(self.module, name, default)

        if value is Missing:
            raise ValueError(f"no `{name}` value found")

        return value

    @property
    @abstractmethod
    def module(self) -> ModuleType:
        pass  # pragma: no cover
