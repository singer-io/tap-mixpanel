import os

from tap_tester import connections, menagerie, runner

from base import TestMixPanelBase


class MixPanelExportRecordHashTest(TestMixPanelBase):
    """Verify export keys survive lookback replay and field-selection changes."""

    eu_residency = False

    @staticmethod
    def name():
        return "tap_tester_mixpanel_export_record_hash_test"

    def setUp(self):
        if os.getenv("TAP_MIXPANEL_TEST_EXPORT", "").lower() != "true":
            self.skipTest("Requires an explicitly enabled export-capable test account.")
        super().setUp()

    def expected_streams(self):
        return {"export"}

    def test_export_record_hash(self):
        conn_id = connections.ensure_connection(self)
        found_catalogs = self.run_and_verify_check_mode(conn_id)
        catalogs = [
            catalog for catalog in found_catalogs
            if catalog["tap_stream_id"] == "export"
        ]
        annotated_schema = menagerie.get_annotated_schema(conn_id, catalogs[0]["stream_id"])
        stream_metadata = next(
            item["metadata"] for item in annotated_schema["metadata"]
            if item["breadcrumb"] == []
        )
        self.assertEqual(stream_metadata[self.PRIMARY_KEYS], ["record_hash"])
        hash_metadata = next(
            item["metadata"] for item in annotated_schema["metadata"]
            if item["breadcrumb"] == ["properties", "record_hash"]
        )
        self.assertEqual(hash_metadata["inclusion"], "automatic")

        self.perform_and_verify_table_and_field_selection(conn_id, catalogs)
        self.run_and_verify_sync(conn_id)
        first_records = [
            message["data"]
            for message in runner.get_records_from_target_output()["export"]["messages"]
            if message["action"] == "upsert"
        ]
        first_bookmark = menagerie.get_state(conn_id)["bookmarks"]["export"]
        first_hashes = {record["record_hash"] for record in first_records}
        self.assertTrue(first_hashes)
        for record_hash in first_hashes:
            self.assertRegex(record_hash, r"^[0-9a-f]{64}$")

        self.perform_and_verify_table_and_field_selection(
            conn_id, catalogs, select_all_fields=False
        )
        self.run_and_verify_sync(conn_id)
        second_records = [
            message["data"]
            for message in runner.get_records_from_target_output()["export"]["messages"]
            if message["action"] == "upsert"
        ]
        self.assertTrue(second_records)
        self.assertEqual(
            menagerie.get_state(conn_id)["bookmarks"]["export"], first_bookmark
        )
        for record in second_records:
            self.assertEqual(set(record), {"record_hash", "time"})
            self.assertIn(record["record_hash"], first_hashes)
