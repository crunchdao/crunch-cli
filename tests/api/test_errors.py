import unittest

import crunch.api as api


class ErrorsTest(unittest.TestCase):

    def test_find_error_class(self):
        self.assertEqual(
            api.CrunchNotFoundException,
            api.find_error_class("CRUNCH_NOT_FOUND")
        )

        self.assertEqual(
            api.ApiException,
            api.find_error_class("UNKNOWN_ERROR_THAT_HASNT_BEEN_DEFINED")
        )

    def test_convert_error(self):
        error = api.convert_error({
            "code": "CRUNCH_NOT_FOUND",
            "phaseType": "SUBMISSION",
            "roundNumber": 1,
            "competitionName": "datacrunch"
        })

        self.assertEqual(
            api.CrunchNotFoundException,
            type(error)
        )
        assert isinstance(error, api.CrunchNotFoundException)

        self.assertEqual(
            api.PhaseType.SUBMISSION,
            error.phase_type
        )

        self.assertEqual(
            1,
            error.round_number
        )

        self.assertEqual(
            "datacrunch",
            error.competition_name
        )

    def test_convert_successful_submission_limit_error(self):
        error = api.convert_error({
            "code": "SUCCESSFUL_SUBMISSION_LIMIT_EXCEEDED",
            "message": "too many successful submissions",
            "limit": 10,
            "resetsAt": "2027-01-03T17:00:00",
        })

        assert isinstance(error, api.SuccessfulSubmissionLimitExceededException)
        self.assertEqual(10, error.limit)
        self.assertEqual("2027-01-03T17:00:00", error.resets_at)

    def test_convert_project_disabled_error(self):
        error = api.convert_error({
            "code": "PROJECT_DISABLED",
            "message": "project is disabled, contact an administrator to enable it again",
            "projectId": 42,
            "disabledReason": "copied another model",
        })

        assert isinstance(error, api.ProjectDisabledException)
        self.assertEqual(42, error.project_id)
        self.assertEqual("copied another model", error.disabled_reason)

    def test_convert_project_disabled_error_without_reason(self):
        error = api.convert_error({
            "code": "PROJECT_DISABLED",
            "message": "project is disabled, contact an administrator to enable it again",
            "projectId": 42,
        })

        assert isinstance(error, api.ProjectDisabledException)
        self.assertIsNone(error.disabled_reason)
