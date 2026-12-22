import importlib.util
import os
import unittest
from unittest import mock

from tap_mixpanel.client import MixpanelClient

if importlib.util.find_spec("tap_tester") is not None:
    from tests.tap_tester.base import TestMixPanelBase as MixpanelBase
else:
    MixpanelBase = None


@unittest.skipIf(MixpanelBase is None, "tap_tester is not installed")
class TestTapTesterConfig(unittest.TestCase):
    def test_service_account_project_id_env_names(self):
        cases = [
            (False, "TAP_MIXPANEL", "TAP_MIXPANEL_SERVICE_ACCOUNT_PROJECT_ID"),
            (True, "TAP_MIXPANEL_EU_RESIDENCY", "TAP_MIXPANEL_EU_SERVICE_ACCOUNT_PROJECT_ID"),
        ]
        for eu_residency, prefix, project_env in cases:
            with self.subTest(eu_residency=eu_residency), mock.patch.dict(os.environ, {
                f"{prefix}_SERVICE_ACCOUNT_USERNAME": "synthetic-user",
                f"{prefix}_SERVICE_ACCOUNT_SECRET": "synthetic-secret",
                project_env: "123",
            }, clear=True):
                tap = MixpanelBase()
                tap.eu_residency = eu_residency
                properties = tap.get_properties()
                credentials = tap.get_credentials()
                self.assertEqual(properties["project_id"], "123")
                self.assertNotIn("project_id", credentials)
                client = MixpanelClient(
                    None, "mixpanel.com", 300, project_id=properties["project_id"],
                    **credentials,
                )
                self.assertEqual(client._get_request_params(None), {"project_id": 123})

    def test_older_project_id_env_names_remain_supported(self):
        for eu_residency, prefix in [
            (False, "TAP_MIXPANEL"),
            (True, "TAP_MIXPANEL_EU_RESIDENCY"),
        ]:
            with self.subTest(eu_residency=eu_residency), mock.patch.dict(os.environ, {
                f"{prefix}_SERVICE_ACCOUNT_USERNAME": "synthetic-user",
                f"{prefix}_SERVICE_ACCOUNT_SECRET": "synthetic-secret",
                f"{prefix}_PROJECT_ID": "123",
            }, clear=True):
                tap = MixpanelBase()
                tap.eu_residency = eu_residency
                self.assertEqual(tap.get_properties()["project_id"], "123")

    def test_new_project_id_env_takes_precedence(self):
        for eu_residency, project_env, legacy_env in [
            (False, "TAP_MIXPANEL_SERVICE_ACCOUNT_PROJECT_ID", "TAP_MIXPANEL_PROJECT_ID"),
            (True, "TAP_MIXPANEL_EU_SERVICE_ACCOUNT_PROJECT_ID", "TAP_MIXPANEL_EU_RESIDENCY_PROJECT_ID"),
        ]:
            for value in ("123", ""):
                with self.subTest(eu_residency=eu_residency, value=value), mock.patch.dict(
                    os.environ, {project_env: value, legacy_env: "456"}, clear=True
                ):
                    tap = MixpanelBase()
                    tap.eu_residency = eu_residency
                    self.assertEqual(tap.get_credential_env_names()["project_id"], project_env)

    def test_setup_defers_validation_until_region_is_selected(self):
        with mock.patch.dict(os.environ, {
            "TAP_MIXPANEL_SERVICE_ACCOUNT_USERNAME": "synthetic-user",
            "TAP_MIXPANEL_SERVICE_ACCOUNT_SECRET": "synthetic-secret",
            "TAP_MIXPANEL_SERVICE_ACCOUNT_PROJECT_ID": "123",
        }, clear=True):
            tap = MixpanelBase()
            tap.setUp()
            tap.eu_residency = False
            self.assertEqual(tap.get_properties()["project_id"], "123")
            self.assertEqual(tap.get_credentials()["service_account_username"], "synthetic-user")
            tap.eu_residency = True
            with self.assertRaisesRegex(Exception, "TAP_MIXPANEL_EU_RESIDENCY_API_SECRET"):
                tap.get_credentials()

    def test_eu_service_account_credential_env_names(self):
        with mock.patch.dict(os.environ, {
            "TAP_MIXPANEL_EU_SERVICE_ACCOUNT_USERNAME": "synthetic-eu-user",
            "TAP_MIXPANEL_EU_SERVICE_ACCOUNT_SECRET": "synthetic-eu-secret",
            "TAP_MIXPANEL_EU_SERVICE_ACCOUNT_PROJECT_ID": "123",
        }, clear=True):
            tap = MixpanelBase()
            tap.eu_residency = True
            self.assertEqual(tap.get_credentials(), {
                "service_account_username": "synthetic-eu-user",
                "service_account_secret": "synthetic-eu-secret",
            })
            self.assertEqual(tap.get_properties()["project_id"], "123")

    def test_missing_service_account_credentials_fail_for_selected_region(self):
        with mock.patch.dict(os.environ, {
            "TAP_MIXPANEL_EU_SERVICE_ACCOUNT_PROJECT_ID": "123",
        }, clear=True):
            tap = MixpanelBase()
            tap.eu_residency = True
            for get_config in (tap.get_credentials, tap.get_properties):
                with self.subTest(method=get_config.__name__), self.assertRaisesRegex(
                    Exception, "TAP_MIXPANEL_EU_SERVICE_ACCOUNT_USERNAME.*"
                    "TAP_MIXPANEL_EU_SERVICE_ACCOUNT_SECRET",
                ):
                    get_config()

    def test_eu_account_names_take_precedence_over_older_names(self):
        with mock.patch.dict(os.environ, {
            "TAP_MIXPANEL_EU_SERVICE_ACCOUNT_USERNAME": "",
            "TAP_MIXPANEL_EU_RESIDENCY_SERVICE_ACCOUNT_USERNAME": "old-user",
            "TAP_MIXPANEL_EU_SERVICE_ACCOUNT_SECRET": "new-secret",
            "TAP_MIXPANEL_EU_RESIDENCY_SERVICE_ACCOUNT_SECRET": "old-secret",
            "TAP_MIXPANEL_EU_SERVICE_ACCOUNT_PROJECT_ID": "123",
        }, clear=True):
            tap = MixpanelBase()
            tap.eu_residency = True
            self.assertEqual(
                tap.get_credential_env_names()["service_account_secret"],
                "TAP_MIXPANEL_EU_SERVICE_ACCOUNT_SECRET",
            )
            with self.assertRaisesRegex(Exception, "TAP_MIXPANEL_EU_SERVICE_ACCOUNT_USERNAME"):
                tap.get_credentials()
