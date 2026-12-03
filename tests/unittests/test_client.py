import base64
import unittest
from unittest import mock
from urllib.parse import parse_qsl

from parameterized import parameterized

from tap_mixpanel import client


class MockResponse:
    """Mocked standard HTTPResponse to test error handling."""
    status_code = 200

    def iter_lines(self):
        """Mock generator(list) to return in response."""
        return [
            b'{"event": "Page View", "properties": {"time": 1583044147, "distinct_id": "test_id_1"}}',
            b'{"event": "Page View", "properties": {"time": 1583225657, "distinct_id": "test_id_2"}}'
        ]

    def json(self):
        """JSON formatted response"""
        return {}


class TestClientMethods(unittest.TestCase):
    """
    Test case to validate working of client methods.
    """

    @mock.patch("tap_mixpanel.client.MixpanelClient.check_access")
    @mock.patch("tap_mixpanel.client.MixpanelClient.perform_request")
    def test_request_with_url(self, mock_perform_request, mock_check_access):
        """
        Test `request` method for success response with URL and Path.
        """

        mock_check_access.return_value = True
        mock_perform_request.return_value = MockResponse()
        mock_client = client.MixpanelClient(
            api_secret="mock_api_secret",
            api_domain="mock_api_domain",
            request_timeout=300,
            user_agent="USER_AGENT"
        )

        response = mock_client.request(method="GET", url="https://sample_url", path="sample_path",
                                       endpoint={})

        # Verify that check_access is called.
        self.assertTrue(mock_check_access.called)

        # Verify that returned response is expected.
        self.assertEqual(response, {})

    @mock.patch("tap_mixpanel.client.MixpanelClient.check_access")
    @mock.patch("tap_mixpanel.client.MixpanelClient.perform_request")
    def test_request_without_url(self, mock_perform_request, mock_check_access):
        """
        Test `request` method for success response without URL.
        """

        mock_check_access.return_value = True
        mock_perform_request.return_value = MockResponse()
        mock_client = client.MixpanelClient(
            api_secret="mock_api_secret",
            api_domain="mock_api_domain",
            request_timeout=300,
            user_agent="USER_AGENT"
        )

        response = mock_client.request(method="GET", path="sample_path", endpoint={})

        # Verify that check_access is called.
        self.assertTrue(mock_check_access.called)

        # Verify that returned response is expected.
        self.assertEqual(response, {})

    @mock.patch("tap_mixpanel.client.MixpanelClient.check_access")
    @mock.patch("tap_mixpanel.client.MixpanelClient.perform_request")
    def test_request_export_with_url(self, mock_perform_request, mock_check_access):
        """
        Test `request_export` with passing base URL for success response.
        """

        mock_perform_request.return_value = MockResponse()
        mock_client = client.MixpanelClient(
            api_secret="mock_api_secret",
            api_domain="mock_api_domain",
            request_timeout=300,
            user_agent="USER_AGENT"
        )

        response = list(mock_client.request_export(
            method="POST", url="https://sample_url", path="sample_path", endpoint={}))

        expected_data = [
            {"event": "Page View",
             "properties": {
                 "time": 1583044147,
                 "distinct_id": "test_id_1"}},
            {"event": "Page View",
             "properties": {
                 "time": 1583225657,
                 "distinct_id": "test_id_2"}}
        ]

        # Verify that check_access is called.
        self.assertTrue(mock_check_access.called)

        # Verify that returned response is expected.
        self.assertEqual(list(response), expected_data)


    @mock.patch("tap_mixpanel.client.MixpanelClient.check_access")
    @mock.patch("tap_mixpanel.client.MixpanelClient.perform_request")
    def test_request_export_without_url(self, mock_perform_request, mock_check_access):
        """
        Test `request_export` without passing base URL for success response.
        """

        mock_perform_request.return_value = MockResponse()
        mock_client = client.MixpanelClient(
            api_secret="mock_api_secret",
            api_domain="mock_api_domain",
            request_timeout=300,
            user_agent="USER_AGENT"
        )

        response = list(mock_client.request_export(method="POST", path="sample_path", endpoint={}))

        expected_data = [
            {"event": "Page View",
             "properties": {
                 "time": 1583044147,
                 "distinct_id": "test_id_1"}},
            {"event": "Page View",
             "properties": {
                 "time": 1583225657,
                 "distinct_id": "test_id_2"}}
        ]

        # Verify that check_access method is called.
        self.assertTrue(mock_check_access.called)

        # Verify that returned response is expected.
        self.assertEqual(list(response), expected_data)


class TestServiceAccountAuthentication(unittest.TestCase):
    credentials = {
        "service_account_username": "synthetic-user",
        "service_account_secret": "synthetic-secret",
        "project_id": "123",
    }

    @parameterized.expand([
        ["query_dictionary", False, {"limit": 2000}],
        ["query_string", False, "page=1&session_id=synthetic-session"],
        ["export_string", True, 'from_date=2022-10-01&event=%5B%22Page%20View%22%5D'],
        ["export_dictionary", True, {"from_date": "2022-10-01"}],
        ["query_no_params", False, None],
        ["query_project_override", False, {"project_id": 999, "limit": 2000}],
        ["export_project_override", True, "project_id=999&limit=100"],
        ["encoded_and_repeated_filters", True, 'event=%5B%22Page%2BView%22%5D&tag=first&tag=second&empty='],
    ])
    @mock.patch("requests.Session.get")
    @mock.patch("requests.Session.request")
    def test_project_scoped_requests(self, name, export, params, request, get):
        get.return_value = MockResponse()
        request.return_value = MockResponse()
        original_params = params.copy() if isinstance(params, dict) else params
        mixpanel = client.MixpanelClient(
            api_secret="synthetic-legacy-secret",
            api_domain="eu.mixpanel.com",
            request_timeout=300,
            **self.credentials,
        )
        if export:
            list(mixpanel.request_export(
                method="GET", url="https://data-eu.mixpanel.com/api/2.0",
                path="export", params=params,
            ))
        else:
            mixpanel.request(method="GET", path="engage", params=params)

        expected_authorization = "Basic " + base64.b64encode(
            b"synthetic-user:synthetic-secret"
        ).decode("ascii")
        self.assertEqual(get.call_args.kwargs["headers"]["Authorization"], expected_authorization)
        self.assertEqual(get.call_args.kwargs["params"], {"project_id": 123})
        self.assertEqual(
            get.call_args.kwargs["url"], "https://eu.mixpanel.com/api/2.0/engage"
        )
        self.assertEqual(request.call_args.kwargs["headers"]["Authorization"], expected_authorization)
        actual_params = request.call_args.kwargs["params"]
        if isinstance(actual_params, str):
            self.assertEqual(
                parse_qsl(actual_params, keep_blank_values=True),
                [
                    (key, value) for key, value in parse_qsl(params, keep_blank_values=True)
                    if key != "project_id"
                ] + [("project_id", "123")],
            )
            actual_params = dict(parse_qsl(actual_params))
        self.assertEqual(str(actual_params["project_id"]), "123")
        if params:
            expected_params = dict(parse_qsl(params)) if isinstance(params, str) else params
            for key, value in expected_params.items():
                if key != "project_id":
                    self.assertEqual(str(actual_params[key]), str(value))
        self.assertEqual(params, original_params)

    @mock.patch("requests.Session.get", return_value=MockResponse())
    def test_service_account_without_legacy_secret(self, get):
        mixpanel = client.MixpanelClient(
            api_secret=None,
            api_domain="mixpanel.com",
            request_timeout=300,
            **{**self.credentials, "project_id": 123},
        )
        self.assertTrue(mixpanel.check_access())
        self.assertEqual(get.call_args.kwargs["params"], {"project_id": 123})

    @parameterized.expand([
        ["missing_username", {"service_account_secret": "synthetic-secret", "project_id": 123}],
        ["missing_secret", {"service_account_username": "synthetic-user", "project_id": 123}],
        ["missing_project", {"service_account_username": "synthetic-user", "service_account_secret": "synthetic-secret"}],
        ["project_only", {"project_id": 123}],
        ["empty_username", {**credentials, "service_account_username": ""}],
        ["empty_secret", {**credentials, "service_account_secret": ""}],
        ["non_string_secret", {**credentials, "service_account_secret": 123}],
        ["username_delimiter", {**credentials, "service_account_username": "synthetic:user"}],
        ["invalid_project", {**credentials, "project_id": "invalid"}],
        ["fractional_project", {**credentials, "project_id": 1.5}],
        ["boolean_project", {**credentials, "project_id": True}],
        ["zero_project", {**credentials, "project_id": 0}],
        ["negative_project", {**credentials, "project_id": -1}],
    ])
    @mock.patch("requests.Session")
    @mock.patch("tap_mixpanel.client.LOGGER.error")
    def test_invalid_credentials_do_not_fall_back(self, name, credentials, error, session):
        with self.assertRaises(ValueError):
            client.MixpanelClient(
                api_secret="synthetic-legacy-secret",
                api_domain="mixpanel.com",
                request_timeout=300,
                **credentials,
            )
        error.assert_called_once()
        session.assert_not_called()
        self.assertNotIn("synthetic-secret", str(error.call_args))
        self.assertNotIn("synthetic-legacy-secret", str(error.call_args))

    @mock.patch("requests.Session.get")
    def test_unauthorized_service_account_does_not_retry_legacy(self, get):
        response = mock.Mock()
        response.status_code = 401
        response.text = '{"error": "Invalid service account credentials."}'
        response.reason = "Unauthorized"
        response.json.return_value = {"error": "Invalid service account credentials."}
        get.return_value = response
        mixpanel = client.MixpanelClient(
            api_secret="synthetic-legacy-secret",
            api_domain="mixpanel.com",
            request_timeout=300,
            **self.credentials,
        )
        with self.assertRaisesRegex(client.MixpanelUnauthorizedError, "Invalid service account credentials"):
            mixpanel.check_access()
        get.assert_called_once()
