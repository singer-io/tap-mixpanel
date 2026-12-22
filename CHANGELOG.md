# Changelog

## 2.0.0
  * Add a deterministic `record_hash` primary key to export events for destination upserts during attribution-window replays. Requires catalog and destination-table migration.
  * Apply the export attribution window to emitted records without regressing the bookmark, and preserve the exact bookmark when it lies outside the lookback.
  * Advance date-based API windows by project-local calendar day so the final day is not skipped.
  * Add export repeat-sync and field-selection integration coverage with an opt-in export-capable test account.
  
## 1.8.2
  * Add service-account authentication with `service_account_username`, `service_account_secret`, and `project_id`, while retaining legacy API-secret authentication where supported.[#78](https://github.com/singer-io/tap-mixpanel/pull/78)

## 1.8.1
  * Add `parent-tap-stream-id` field to stream metadata for child streams [#70](https://github.com/singer-io/tap-mixpanel/pull/70)
  
## 1.8.0
  * Removes deprecated revenue stream [#73](https://github.com/singer-io/tap-mixpanel/pull/73)

## 1.7.3
  * Bump requests library version [#71](https://github.com/singer-io/tap-mixpanel/pull/71)

## 1.7.2
  * Bump dependency versions for twistlock compliance
  * Update tests to pass circle build
  * [#66](https://github.com/singer-io/tap-mixpanel/pull/66)

## 1.7.1
  * Remove `required: False` for engage schema  [#65](https://github.com/singer-io/tap-mixpanel/pull/65)

## 1.7.0
  * Adds `mp_reserved_insert_id` field in export schema [#64](https://github.com/singer-io/tap-mixpanel/pull/64)
  * Bump requests from 2.22.0 to 2.32.3

## 1.6.0
  * Requirement updates to run on python 3.11.7 [#63](https://github.com/singer-io/tap-mixpanel/pull/63)

## 1.5.1
  * Add retry logic for `ChunkedEncodingError`s [#61](https://github.com/singer-io/tap-mixpanel/pull/61)

## 1.5.0
  * Adds `export_events` as optional param to filter the data for export stream based on event names [#56](https://github.com/singer-io/tap-mixpanel/pull/56)

## 1.4.3
  * Code Refactoring [#55](https://github.com/singer-io/tap-mixpanel/pull/55) 
    * Reduced record duplication.
    * Optimized parent-child stream, by making common parent API calls.
    * Handled 402 error (Payment require) in discover mode for a free plan Mixpanel account.

## 1.4.2
  * Adds ProtocolError to backoff handling [#58](https://github.com/singer-io/tap-mixpanel/pull/58)

## 1.4.1
  * Implement Request Timeout

## 1.4.0
  * Add a proper error message for timezone issue [#35](https://github.com/singer-io/tap-mixpanel/pull/35)
  * Switch from using multipleof to singer.decimal [#38]( https://github.com/singer-io/tap-mixpanel/pull/38)
  * Fix date time conversion [#40](https://github.com/singer-io/tap-mixpanel/pull/40)

## 1.3.0
  * Add support for EU residency mixpanel data via the `eu_residency` config parameter, which when `'true'` will have the tap extract data from the EU residency endpoint [#39](https://github.com/singer-io/tap-mixpanel/pull/39)

## 1.2.2
  * Add a timeout on requests [#20](https://github.com/singer-io/tap-mixpanel/pull/20)

## 1.2.1
  * Fix the query params for the `engage` and `cohort_members` streams to fetch all records [#24](https://github.com/singer-io/tap-mixpanel/pull/24)

## 1.2.0
  * Make the `engage` stream's schema be an `anyOf` the possible types [#18](https://github.com/singer-io/tap-mixpanel/pull/18)

## 1.1.1
  * Remove page_size param to shorten processing time [#15](https://github.com/singer-io/tap-mixpanel/pull/15)

## 1.1.0
  * Make `date_window_size` not a required config field. Defaults to 30 [#13](https://github.com/singer-io/tap-mixpanel/pull/13)

## 1.0.2
  * Allows the tap to proceed when the Engage endpoint is unavailable due to a HTTP 402 payment required [#12](https://github.com/singer-io/tap-mixpanel/pull/12)

## 1.0.1
  * Bumping patch version to avoid conflict with old pypi uploaded version 1.0.0 in May 2017

## 1.0.0
  * Major version bump intended to release changes from 0.0.6
  * Plus [PR #6 to change export stream to be append-only with no primary key](https://github.com/singer-io/tap-mixpanel/pull/6)

## 0.0.6
  * Adjust backoff and timeout handling

## 0.0.5
  * Fix a memory-leak for the export stream [#3](https://github.com/singer-io/tap-mixpanel/pull/3)

## 0.0.4
  * Change `sync.py` date windowing start/end dates to provide dates in local `project_timezone` to eliminate error of requesting data for future dates.

## 0.0.3
  * Adjust `client.py` to add better error handling for read timeouts.

## 0.0.2
  * Change `export` to streaming. Required changes to client, sync, and transform.

## 0.0.1
  * Initial commit
