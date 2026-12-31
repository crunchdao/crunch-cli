import json
import sys
from dataclasses import dataclass
from typing import Any

from crunch.api._domain.phase import PhaseType
from crunch.api._domain.project import ProjectTokenType
from crunch.api._serialization import JsonDataClassMixin
from crunch.api._web_url_formatter import WebUrlFormatter
from crunch.external.humanfriendly import format_size
from crunch.external.inflection import camelize, underscore
from crunch.utils import smart_call


def _try_get_competition_name() -> str | None:
    from crunch.repository import Repository

    repository = Repository.try_open()
    if repository is None:
        return None

    return repository.get_project().competition_name


def _print_contact(
    and_: str | None = None
):
    message = "If you think that is an error"
    if and_:
        message += " and " + and_
    message += ", please contact an administrator."

    print()
    print(message)


class ApiException(Exception):

    def __init__(self, message: str):
        self.message = message  # because python does not keep a reference himself...
        super().__init__(message)

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print(f"A problem occured: {self.message}")

        _print_contact()


class InternalServerException(ApiException):

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print(f"An internal error occured: {self.message}")

        print(f"\nPlease contact an administrator.")


# microservice-related: failed to establish communication between services
RetryableException = InternalServerException
AnnotatedConnectException = InternalServerException

# java related
NullPointerException = InternalServerException


class AuthorizationDeniedException(ApiException):

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print(f"You do not have permission to access this resource: {self.message}")
        print(f"Make sure the credentials you are using is correct.")

        _print_contact()


UnauthorizedException = AuthorizationDeniedException
AccessDeniedException = AuthorizationDeniedException
InsufficientAuthenticationException = AuthorizationDeniedException


class ValidationFailedException(ApiException):

    def __init__(
        self,
        message: str,
        field_errors: list[Any],
    ):
        super().__init__(message)

        self.field_errors = field_errors

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print(f"A validation error occured: {self.message}")

        print(json.dumps(self.field_errors, indent=4))

        _print_contact()


##
# domain
##

class CheckException(ApiException):

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print(f"Checks failed with error: {self.message}")


class CompetitionNameNotFoundException(ApiException):

    def __init__(
        self,
        message: str,
        competition_name: str
    ):
        super().__init__(message)

        self.competition_name = competition_name

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print(f"Competition `{self.competition_name}` not found.")

        _print_contact()


class CrunchNotFoundException(ApiException):

    def __init__(
        self,
        message: str,
        phase_type: str | PhaseType | None,
        round_number: int,
        competition_name: str
    ):
        super().__init__(message)

        if isinstance(phase_type, str):
            phase_type = PhaseType[phase_type]

        self.phase_type = phase_type
        self.round_number = round_number
        self.competition_name = competition_name

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print("Crunch not found.")
        print()
        print("The competition may be over or the server is not correctly configured.")

        _print_contact()


class CrunchNotPublishedException(ApiException):

    def __init__(
        self,
        message: str,
        crunch_number: int,
    ):
        super().__init__(message)

        self.crunch_number = crunch_number

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print("Crunch not published.")
        print()
        print("The leaderboard should be published soon.")

        _print_contact()


class CurrentPhaseNotFoundException(ApiException):

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print("Current phase not found.")
        print()
        print("The competition may be over or the server is not correctly configured.")

        _print_contact()


class DailySubmissionLimitExceededException(ApiException):

    def __init__(
        self,
        message: str,
        limit: int
    ):
        super().__init__(message)

        self.limit = limit

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print("Daily submission limit exceeded.")

        print(f"\nCurrent limit: {self.limit}")

        _print_contact("you should get more")


class SuccessfulSubmissionLimitExceededException(ApiException):

    def __init__(
        self,
        message: str,
        limit: int,
        resets_at: str,
    ):
        super().__init__(message)

        self.limit = limit
        self.resets_at = resets_at

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print("Weekly limit of successful submissions reached.")

        print(f"\nCurrent limit: {self.limit}")
        print(f"Resets at: {self.resets_at.replace('T', ' ')} UTC")

        _print_contact("you should get more")


@dataclass
class ForbiddenRequirement(JsonDataClassMixin):
    name: str
    language: str


class ForbiddenLibraryException(ApiException):

    def __init__(
        self,
        message: str,
        requirements: list[dict[str, Any]]
    ):
        super().__init__(message)

        self.requirements = [
            ForbiddenRequirement.from_dict(item)
            for item in requirements
        ]

    def print_helper(
        self,
        competition_name: str | None = None,
        **kwargs: Any,
    ) -> None:
        from crunch_convert import RequirementLanguage

        print("Forbidden packages has been found and the server is unable to accept your work.")

        if competition_name is None:
            competition_name = _try_get_competition_name()

        web_url_formatter = WebUrlFormatter.from_env()

        print("\nProblematic packages:")
        for requirement in self.requirements:
            print(f"- {requirement.name}")

            if competition_name is not None:
                request_language = RequirementLanguage.__members__.get(requirement.language)

                url = web_url_formatter.whitelisted_libraries(competition_name, request_name=requirement.name, request_language=request_language)
                print(f"  >> Request to whitelist: {url}")

        _print_contact("the package should be allowed")


class RequirementParseError(ApiException):

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print("There was an error while trying to parse your requirements file:")

        for line in str(self.message).splitlines():
            print(f"  {line}")


class InvalidProjectTokenException(ApiException):

    def __init__(
        self,
        message: str,
        token_type: ProjectTokenType,
    ):
        super().__init__(message)

        self.token_type = token_type

    def print_helper(
        self,
        competition_name: str | None = None,
        **kwargs: Any,
    ) -> None:
        print("Your token seems to have expired or is invalid.")

        if competition_name is None:
            competition_name = _try_get_competition_name()

        web_url_formatter = WebUrlFormatter.from_env()

        if competition_name is not None:
            print("\nPlease follow this link to copy and paste your new setup command:")
            print(web_url_formatter.submit(competition_name))
        else:
            print("\nPlease go on the competition page and get a new setup command:")
            print(web_url_formatter.home())

        _print_contact()


class LeaderboardNotFoundException(ApiException):

    def __init__(
        self,
        message: str,
        leaderboard_name: str,
        competition_name: str,
    ):
        super().__init__(message)

        self.leaderboard_name = leaderboard_name
        self.competition_name = competition_name


class MissingPhaseDataException(ApiException):

    def __init__(
        self,
        message: str,
        phase_id: int,
        phase_type: str | PhaseType,
    ):
        super().__init__(message)

        if isinstance(phase_type, str):
            phase_type = PhaseType[phase_type]

        self.phase_id = phase_id
        self.phase_type = phase_type

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print("No data is available for local download.")


class ModelTooBigException(ApiException):

    def __init__(
        self,
        message: str,
        size: int | None,
        maximum_size: int,
    ):
        super().__init__(message)

        self.size = size
        self.maximum_size = maximum_size

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        size = format_size(self.size) if self.size is not None else None
        maximum_size = format_size(self.maximum_size)

        sizes = f"{size}/{maximum_size}" if size is not None else f"max. {maximum_size}"
        print(f"The resources directory is too big. ({sizes})")


class NeverSubmittedException(ApiException):

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        raise NotImplementedError()


class PendingRuntimeAccessRequestException(ApiException):

    def __init__(
        self,
        message: str,
        runtime_definition_name: str,
    ):
        super().__init__(message)

        self.runtime_definition_name = runtime_definition_name

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print(f"A request for the runtime `{self.runtime_definition_name}` is already pending review.")


class PredictionAlreadySubmittedException(ApiException):

    def __init__(
        self,
        message: str,
        run_id: int,
    ):
        super().__init__(message)

        self.run_id = run_id

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print(f"The run #{self.run_id} already has a prediction.")


class PredictionSubmissionNotAllowedException(ApiException):

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print("Prediction submission are not allowed for this competition.")


class PredictionTooBigException(ApiException):

    def __init__(
        self,
        message: str,
        size: int,
        maximum_size: int,
    ):
        super().__init__(message)

        self.size = size
        self.maximum_size = maximum_size

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print(f"Prediction is too big. ({format_size(self.size)}/{format_size(self.maximum_size)})")


class ProjectDisabledException(ApiException):

    def __init__(
        self,
        message: str,
        project_id: int,
        disabled_reason: str | None,
    ):
        super().__init__(message)

        self.project_id = project_id
        self.disabled_reason = disabled_reason

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print("Your model has been disabled by an administrator.")

        if self.disabled_reason:
            print(f"Reason: {self.disabled_reason}")

        print()
        print("It can no longer be submitted, run or selected.")
        print("Please contact an administrator to enable it again.")


class ProjectNotFoundException(ApiException):

    def __init__(
        self,
        message: str,
        competition_id: int,
        user_id: int,
    ):
        super().__init__(message)

        self.competition_id = competition_id
        self.user_id = user_id

    def print_helper(
        self,
        competition_name: str | None = None,
        **kwargs: Any,
    ) -> None:
        print("Project not found.")

        if competition_name is None:
            competition_name = _try_get_competition_name()

        web_url_formatter = WebUrlFormatter.from_env()

        if competition_name is not None:
            print("\nPlease follow this link to copy and paste your new setup command:")
            print(web_url_formatter.submit(competition_name))
        else:
            print("\nPlease go on the competition page and get a new setup command:")
            print(web_url_formatter.home())

        _print_contact()


class RunNotFoundException(ApiException):

    def __init__(
        self,
        message: str,
        run_id: int | None,
    ):
        super().__init__(message)

        self.run_id = run_id

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print("Run not found.")
        print()
        print("The run may have been removed or the project is not the owner.")

        _print_contact()


class RunNotSuccessfulException(ApiException):

    def __init__(
        self,
        message: str,
        id: int,
    ):
        super().__init__(message)

        self.run_id = id

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print(f"The run #{self.run_id} did not complete successfully.")
        print()
        print("Only successful runs can be selected.")


class RuntimeDefinitionNotFoundException(ApiException):

    def __init__(
        self,
        message: str,
        runtime_definition_name: str,
    ):
        super().__init__(message)

        self.runtime_definition_name = runtime_definition_name

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print(f"The runtime `{self.runtime_definition_name}` does not exists.")


class RestrictedPhaseActionException(ApiException):

    def __init__(
        self,
        message: str,
        phase_type: str,
    ):
        super().__init__(message)

        self.phase_type = PhaseType[phase_type]

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print(f"This action cannot be done during the {self.phase_type.pretty()} phase.")

        _print_contact()


class RoundNotFoundException(ApiException):

    def __init__(
        self,
        message: str,
        round_number: int | None,
    ):
        super().__init__(message)

        self.round_number = round_number

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print("Round not found.")
        print()
        print("The competition may be over or the server is not correctly configured.")

        _print_contact()


class PhaseNotFoundException(ApiException):

    def __init__(
        self,
        message: str,
        competition_name: str,
        round_number: int,
        phase_type: str | PhaseType,
    ):
        super().__init__(message)

        if isinstance(phase_type, str):
            phase_type = PhaseType[phase_type]

        self.competition_name = competition_name
        self.round_number = round_number
        self.phase_type = phase_type


class SubmissionCustomCheckFailedException(ApiException):

    def __init__(
        self,
        message: str,
        check_message: str,
    ):
        super().__init__(message)

        self.check_message = check_message

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print("Competition specific checks did not pass.")
        print()
        print(f"Reason: {self.check_message}")

        _print_contact()


class SubmissionNotFoundException(ApiException):

    def __init__(
        self,
        message: str,
        submission_number: int,
    ):
        super().__init__(message)

        self.submission_number = submission_number

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print(f"The submission #{self.submission_number} does not exists.")


class SubmissionTooBigException(ApiException):

    def __init__(
        self,
        message: str,
        size: int,
        maximum_size: int,
    ):
        super().__init__(message)

        self.size = size
        self.maximum_size = maximum_size

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print(f"Submission is too big. ({format_size(self.size)}/{format_size(self.maximum_size)})")


class CannotParticipateException(ApiException):

    def __init__(
        self,
        message: str,
        has_problem: bool,
        is_restricted: bool,
        rule_accepted: bool,
        has_accepted_legal: bool,
        is_valid_country: bool,
    ):
        super().__init__(message)

        self.has_problem = has_problem
        self.is_restricted = is_restricted
        self.rule_accepted = rule_accepted
        self.has_accepted_legal = has_accepted_legal
        self.is_valid_country = is_valid_country

    def print_helper(
        self,
        competition_name: str | None = None,
        **kwargs: Any,
    ) -> None:
        print(f"You cannot participate in the competition yet for the following reason(s):")

        if self.has_problem:
            print("- Your account has a pending manual verification (check your email)")

        if self.is_restricted:
            print("- Your account is currently restricted")

        if not self.rule_accepted:
            print("- You have not accepted the rules of the competition")

            if competition_name is None:
                competition_name = _try_get_competition_name()

            if competition_name is not None:
                self._show_url("Accept the rules", WebUrlFormatter.from_env().competition(competition_name))

        if not self.has_accepted_legal:
            print("- You have not accepted the new Terms of Use and Privacy Policy.")
            self._show_url("Accept them (you should see a dialog)", WebUrlFormatter.from_env().account())

        if not self.is_valid_country:
            print("- There seems to be an issue with the country in your profile.")
            self._show_url("Update it", WebUrlFormatter.from_env().account_settings())

        if not any([self.has_problem, self.is_restricted, not self.rule_accepted, not self.has_accepted_legal, not self.is_valid_country]):
            print("- Unknown reason")

        _print_contact()

    def _show_url(self, action_text: str, url: str):
        print(f"  >> {action_text}: {url}")


class MissingMainFileException(ApiException):

    def __init__(
        self,
        message: str,
        main_file_path: str,
    ):
        super().__init__(message)

        self.main_file_path = main_file_path

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print(f"The main file `{self.main_file_path}` is missing in the submission.")


class InvalidMainFileException(ApiException):

    def __init__(
        self,
        message: str,
        main_file_path: str,
        main_file_media_type: str,
    ):
        super().__init__(message)

        self.main_file_path = main_file_path
        self.main_file_media_type = main_file_media_type

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print(f"The file `{self.main_file_path}` is invalid in the submission: {self.message} (detected as {self.main_file_media_type}).")


class ConflictingModelDirectoryException(ApiException):

    def __init__(
        self,
        message: str,
        model_directory_path: str,
        conflicting_file_path: str,
    ):
        super().__init__(message)

        self.model_directory_path = model_directory_path
        self.conflicting_file_path = conflicting_file_path

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print(f"The file `{self.conflicting_file_path}` is conflicting with the model directory `{self.model_directory_path}` in the submission.")


# TODO Only use one class like crunch
CurrentRoundNotFoundException = RoundNotFoundException
LatestRoundNotFoundException = RoundNotFoundException
NextRoundNotFoundException = RoundNotFoundException


class QuickstarterNotFoundException(ApiException):

    def __init__(
        self,
        message: str,
        quickstarter_name: str,
    ):
        super().__init__(message)

        self.quickstarter_name = quickstarter_name

    def print_helper(
        self,
        **kwargs: Any,
    ) -> None:
        print(f"The quickstarter `{self.quickstarter_name}` was not found.")


class InvalidRunTokenException(ApiException):

    def __init__(
        self,
        message: str,
        run_id: int,
    ):
        super().__init__(message)

        self.run_id = run_id


def convert_error(
    response: dict[str, Any]
):
    code = response.pop("code", "")
    message = response.pop("message", "")

    props = {
        underscore(key): value
        for key, value in response.items()
    }

    error_class = find_error_class(code)
    if error_class == ApiException:
        message = f"{code}: {message}"

    return smart_call(
        error_class,
        props,
        {
            "message": message
        },
        log=False
    )


def find_error_class(
    code: str
):
    module = sys.modules[__name__]

    if code:
        base_class_name = camelize(code.lower())

        for suffix in ["Exception", "Error"]:
            class_name = base_class_name + suffix

            clazz = getattr(module, class_name, None)
            if clazz is not None:
                return clazz

    return ApiException
