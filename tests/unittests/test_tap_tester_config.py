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
                    self.assertEqual(tap.get_properties()["project_id"], value)
