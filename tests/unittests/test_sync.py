import unittest
from copy import deepcopy
from datetime import datetime
from unittest import mock
from parameterized import parameterized
from singer import Catalog, metadata
from tap_mixpanel.sync import write_schemas_recursive, get_streams_to_sync, sync
from tap_mixpanel.discover import discover
from tap_mixpanel.streams import Export


def get_stream_catalog(stream_name, is_selected=False):
    """Return catalog for stream"""
    return {
        "schema": {},
        "tap_stream_id": stream_name,
        "stream": stream_name,
        "metadata": [
            {
                "breadcrumb": [],
                "metadata":{"selected": is_selected}
            }
        ],
        "key_properties": []
    }


def get_catalog(parent=False, child=False):
    """Return complete catalog"""

    return Catalog.from_dict({
        "streams": [
            get_stream_catalog("engage"),
            get_stream_catalog("cohorts", parent),
            get_stream_catalog("cohort_members", child),
        ]
    })


class TestSyncFunctions(unittest.TestCase):
    """
    Test `sync` function.
    """

    @parameterized.expand([
        # ["test_name", "mock_catalog", "selected_streams", "synced_streams"]
        ["only_parent_selected", get_catalog(parent=True), ["cohorts"], 1],
        ["only_child_selected", get_catalog(child=True), ["cohort_members"], 1],
        ["both_selected", get_catalog(parent=True, child=True), ["cohorts", "cohort_members"], 1],
        ["No_streams_selected", get_catalog(), [], 0],
    ])
    @mock.patch("singer.write_state")
    @mock.patch("singer.write_schema")
    @mock.patch("tap_mixpanel.streams.MixPanel.sync")
    def test_sync(self, test_name, mock_catalog, selected_streams, synced_streams,
                  mock_sync_endpoint, mock_write_schemas, mock_write_state):
        """
        Test sync function.
        """
        client = mock.Mock()
        sync(client=client, config={}, state={}, catalog=mock_catalog, start_date="START_DATE")

        # Verify write schema is called for selected streams
        self.assertEqual(mock_write_schemas.call_count, len(selected_streams))
        for stream in selected_streams:
            mock_write_schemas.assert_any_call(stream, mock.ANY, mock.ANY)

        # Verify sync object was called for syncing parent streams
        self.assertEqual(mock_sync_endpoint.call_count, synced_streams)


class TestGetStreamsToSync(unittest.TestCase):
    """
    Testcase for `get_stream_to_sync` in sync.
    """

    @parameterized.expand([
        # ["test_name", "selected_streams", "expected_streams"]
        ['test_parent_selected', ["funnels", "cohorts"], ["funnels", "cohorts"]],
        ['test_child_selected', ["cohort_members"], ["cohorts"]],
        ['test_both_selected', ["cohorts", "cohort_members"], ["cohorts"]]
    ])
    def test_sync_streams(self, test_name, selected_streams, expected_streams):
        """
        Test that if an only child is selected in the catalog,
        then `get_stream_to_sync` returns the parent streams if selected stream is child.
        """
        sync_streams = get_streams_to_sync(selected_streams)

        # Verify that the expected list of streams is returned
        self.assertEqual(sync_streams, expected_streams)


@mock.patch("singer.write_schema")
class TestWriteSchemas(unittest.TestCase):
    """
    Test `write_schemas` function.
    """

    test_catalog = Catalog.from_dict({"streams": [
        get_stream_catalog("cohorts"),
        get_stream_catalog("cohort_members")
    ]})

    @parameterized.expand([
        # ["test_name", "selected_streams", "mock_write_schema"]
        ["parents_selected", ["cohorts"]],
        ["child_selected", ["cohort_members"]],
        ["parent_and_child_selected", ["cohorts", "cohort_members"]],
    ])
    def test_write_schema(self, mock_write_schema, test_name, selected_streams):
        """
        Test that only schema is written for only selected streams.
        """
        write_schemas_recursive("cohorts", self.test_catalog, selected_streams)
        # Verify write_schema function is called for only selected streams.
        self.assertEqual(mock_write_schema.call_count, len(selected_streams))
        for stream in selected_streams:
            mock_write_schema.assert_any_call(stream, mock.ANY, mock.ANY)

    @mock.patch("tap_mixpanel.streams.LOGGER.error")
    def test_OS_exception(self, mock_logger, mock_schema):
        """
        Test on occurrence of OS error, Expected error logger is printed.
        """
        mock_schema.side_effect = OSError()
        with self.assertRaises(OSError):
            write_schemas_recursive("cohorts", self.test_catalog, ["cohorts"])

        # Verify expected logger is printed
        mock_logger.assert_called_with("OS Error writing schema for: %s", "cohorts")


class TestExportLookback(unittest.TestCase):
    def setUp(self):
        self.client = mock.Mock()
        self.client.disable_engage_endpoint = False
        self.client.request.return_value = {"value": {}}
        self.catalog = discover(self.client, False)
        self.config = {
            "start_date": "2022-10-01T00:00:00Z",
            "end_date": "2022-10-10T00:00:00Z",
            "attribution_window": 3,
            "date_window_size": 30,
        }
        self.bookmark = "2022-10-09T00:00:00Z"
        self.record = {
            "event": "synthetic_event",
            "properties": {
                "time": 1665223200,
                "distinct_id": "synthetic-id",
                "value": "first",
            },
        }

    @mock.patch("singer.write_state")
    @mock.patch("singer.write_record")
    def test_repeat_sync_emits_stable_keys_and_preserves_bookmark(self, write_record, _):
        stream = self.catalog.get_stream("export")
        stream_metadata = metadata.to_map(stream.metadata)
        for breadcrumb, field_metadata in stream_metadata.items():
            if breadcrumb:
                field_metadata["selected"] = True
        stream.metadata = metadata.to_list(stream_metadata)
        state = {"bookmarks": {"export": self.bookmark}}
        self.client.request_export.side_effect = lambda **kwargs: iter([deepcopy(self.record)])

        for _sync_number in range(2):
            count = Export(self.client).sync(
                state, self.catalog, self.config, self.config["start_date"], ["export"]
            )
            self.assertEqual(count, 1)
            self.assertEqual(state["bookmarks"]["export"], self.bookmark)
            for breadcrumb, field_metadata in stream_metadata.items():
                if breadcrumb:
                    field_metadata["selected"] = False
            stream.metadata = metadata.to_list(stream_metadata)

        first, second = [call.args[1] for call in write_record.call_args_list]
        self.assertEqual(first["value"], "first")
        self.assertEqual(first["record_hash"], second["record_hash"])
        self.assertEqual(first["time"], second["time"])
        self.assertRegex(first["record_hash"], r"^[0-9a-f]{64}$")
        self.assertEqual(stream.key_properties, ["record_hash"])
        self.assertEqual(set(second), {"record_hash", "time"})

    @mock.patch("singer.write_state")
    @mock.patch("singer.write_record")
    def test_empty_lookback_does_not_regress_bookmark(self, write_record, _):
        self.client.request_export.return_value = iter([])
        state = {"bookmarks": {"export": self.bookmark}}
        Export(self.client).sync(
            state, self.catalog, self.config, self.config["start_date"], ["export"]
        )
        write_record.assert_not_called()
        self.assertEqual(state["bookmarks"]["export"], self.bookmark)

    @parameterized.expand([
        ["utc", "UTC"],
        ["daylight_saving_transition", "Europe/Amsterdam"],
    ])
    @mock.patch("singer.write_state")
    @mock.patch("singer.write_record")
    def test_calendar_windows_include_final_day_and_preserve_filter(
        self, name, timezone, write_record, _
    ):
        self.config.update({
            "start_date": "2022-09-01T00:00:00Z",
            "end_date": "2022-10-30T12:00:00Z",
            "project_timezone": timezone,
            "attribution_window": 0,
        })
        bookmark = "2022-09-29T12:30:00Z"
        state = {"bookmarks": {"export": bookmark}}

        def event(timestamp):
            record = deepcopy(self.record)
            record["properties"]["time"] = int(datetime.fromisoformat(timestamp).timestamp())
            return record

        self.client.request_export.side_effect = [
            iter([event("2022-09-29T12:29:59+00:00"), event("2022-09-29T12:30:00+00:00")]),
            iter([event("2022-10-30T11:00:00+00:00")]),
        ]
        count = Export(self.client).sync(
            state, self.catalog, self.config, self.config["start_date"], ["export"]
        )
        self.assertEqual(
            [call.kwargs["params"] for call in self.client.request_export.call_args_list],
            [
                "from_date=2022-09-29&to_date=2022-10-29",
                "from_date=2022-10-30&to_date=2022-10-30",
            ],
        )
        self.assertEqual(count, 2)
        self.assertEqual(
            [call.args[1]["time"] for call in write_record.call_args_list],
            ["2022-09-29T12:30:00.000000Z", "2022-10-30T11:00:00.000000Z"],
        )

    @parameterized.expand([
        ["same_local_day", "2022-10-30T09:00:00Z", 1],
        ["future_bookmark", "2022-10-30T13:00:00Z", 0],
    ])
    @mock.patch("singer.write_state")
    def test_calendar_window_with_same_day_or_future_bookmark(
        self, name, bookmark, expected_requests, _
    ):
        self.config.update({
            "end_date": "2022-10-30T12:00:00Z",
            "attribution_window": 0,
            "project_timezone": "America/Los_Angeles",
        })
        self.client.request_export.return_value = iter([])
        Export(self.client).sync(
            {"bookmarks": {"export": bookmark}}, self.catalog, self.config,
            self.config["start_date"], ["export"],
        )
        self.assertEqual(self.client.request_export.call_count, expected_requests)
        if expected_requests:
            self.assertEqual(
                self.client.request_export.call_args.kwargs["params"],
                "from_date=2022-10-30&to_date=2022-10-30",
            )

    @parameterized.expand([["initial", False], ["resumed", True]])
    @mock.patch("singer.write_state")
    @mock.patch("singer.write_record")
    def test_start_date_is_respected(self, name, resumed, write_record, _):
        self.config["start_date"] = "2022-10-08T00:00:00Z"
        before_start = deepcopy(self.record)
        before_start["properties"]["time"] = 1665100800
        self.client.request_export.return_value = iter([before_start, deepcopy(self.record)])
        state = {"bookmarks": {"export": self.bookmark}} if resumed else {}
        count = Export(self.client).sync(
            state, self.catalog, self.config, self.config["start_date"], ["export"]
        )
        self.assertEqual(count, 1)
        self.assertEqual(
            write_record.call_args.args[1]["time"], "2022-10-08T10:00:00.000000Z"
        )
        self.assertEqual(
            state["bookmarks"]["export"],
            self.bookmark if resumed else "2022-10-08T10:00:00.000000Z",
        )

    @mock.patch("singer.write_state")
    @mock.patch("singer.write_record")
    def test_lookback_boundary_and_new_events_across_batches(self, write_record, _):
        records = []
        for event_time in [1665100799] * 249 + [1665100800, 1665223200, 1665316800]:
            record = deepcopy(self.record)
            record["properties"]["time"] = event_time
            records.append(record)
        self.client.request_export.return_value = iter(records)
        state = {"bookmarks": {"export": self.bookmark}}
        with mock.patch.object(Export, "process_records", wraps=Export(self.client).process_records) as process:
            count = Export(self.client).sync(
                state, self.catalog, self.config, self.config["start_date"], ["export"]
            )
            self.assertEqual(process.call_count, 2)
        self.assertEqual(count, 3)
        self.assertEqual(
            [call.args[1]["time"] for call in write_record.call_args_list],
            [
                "2022-10-07T00:00:00.000000Z",
                "2022-10-08T10:00:00.000000Z",
                "2022-10-09T12:00:00.000000Z",
            ],
        )
        self.assertEqual(state["bookmarks"]["export"], "2022-10-09T12:00:00.000000Z")
