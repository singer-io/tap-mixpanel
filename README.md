# tap-mixpanel

This is a [Singer](https://singer.io) tap that produces JSON-formatted data
following the [Singer
spec](https://github.com/singer-io/getting-started/blob/master/SPEC.md).

This tap:

- Pulls raw data from the [Mixpanel Event Export API](https://developer.mixpanel.com/docs/exporting-raw-data) and the [Mixpanel Query API](https://developer.mixpanel.com/docs/data-export-api).
- Supports following two server
  - Standard Server
  - EU Residency Server
- Extracts the following resources:
  - Export (Events)
  - Engage (People/Users)
  - Funnels
  - Annotations
  - Cohorts
  - Cohort Members
- Outputs the schema for each resource
- Incrementally pulls data based on the input state
- Uses date-windowing to chunk/loop through `export`, `funnels`.
- Incorporates attribution window for latency look-back to accommodate delays in data reconciliation.


## Streams

**[export](https://developer.mixpanel.com/docs/exporting-raw-data#section-export-api-reference)**
- Standard Server endpoint: https://data.mixpanel.com/api/2.0/export
- EU Residency Server endpoint: https://data-eu.mixpanel.com/api/2.0/export
- Primary key fields: `record_hash`
- Replication strategy: INCREMENTAL (query filtered)
  - Bookmark: `time`
  - Bookmark query field: `from_date`, `to_date`
- Transformations: De-nest `properties` to root-level, re-name properties with leading `$...` to `mp_reserved_...`, convert datetimes from project timezone to UTC.
- Optional parameters
  - `export_events` to export only certain events

`record_hash` is a SHA-256 hex digest of the complete raw API event serialized
as JSON with sorted object keys and compact separators, before transformations
or field selection. Repeated identical events therefore have the same key,
including across attribution-window replays and field-selection changes.
Different property values (including `$insert_id`, when present) produce different
keys. Completely identical source events share a key; changed events produce
new keys rather than updating earlier versions.
`record_hash` is reserved for the tap-generated key, not a source event property.

The attribution window re-emits events older than the saved bookmark to capture
late arrivals. The bookmark remains a high-water mark even when a replay returns
only older events or no events. Destinations must upsert by `record_hash` to
avoid accumulating duplicate rows; append-only destinations will still append
replayed records.

**Migration:** Existing export catalogs and destination tables have no primary
key. Rediscover the catalog and migrate or rebuild the destination export table
with `record_hash` as its primary key before using this change. Existing duplicate
rows are not removed automatically. A full historical rebuild requires resetting
the export bookmark, and remains subject to the API's historical export limits.

**[engage](https://developer.mixpanel.com/docs/data-export-api#section-engage)**
  - Standard Server endpoint: https://mixpanel.com/api/2.0/engage
  - EU Residency Server endpoint: https://eu.mixpanel.com/api/2.0/engage
- Primary key fields:  `distinct_id`
- Replication strategy: FULL_TABLE (all records, every load)
- Transformations: De-nest `$properties` to root-level, re-name properties with leading `$...` to `mp_reserved_...`.

**[funnels](https://developer.mixpanel.com/docs/data-export-api#section-funnels)**
- Standard Server endpoint 1 (name, id): https://data.mixpanel.com/api/2.0/export
- Standard Server endpoint 2 (date, measures): https://mixpanel.com/api/2.0/funnels
- EU Residency Server endpoint 1 (name, id): https://data-eu.mixpanel.com/api/2.0/export
- EU Residency Server endpoint 2 (date, measures): https://eu.mixpanel.com/api/2.0/funnels
- Primary key fields: `funnel_id`, `date`
- Parameters:
  - `funnel_id`: {funnel_id} (from Endpoint 1)
  - `unit`: day
- Replication strategy: INCREMENTAL (query filtered)
  - Bookmark: `date`
  - Bookmark query field: `from_date`, `to_date`
- Transformations: Combine Endpoint 1 & 2 results, convert `date` keys to list to `results` list-array.

**[annotations](https://developer.mixpanel.com/docs/data-export-api#section-annotations)**
- Standard Server endpoint: https://mixpanel.com/api/2.0/annotations
- EU Residency Server endpoint: https://eu.mixpanel.com/api/2.0/annotations
- Primary key fields: `date`
- Replication strategy: FULL_TABLE
- Transformations: None.

**[cohorts](https://developer.mixpanel.com/docs/cohorts#section-list-cohorts)**
- Standard Server endpoint: https://mixpanel.com/api/2.0/cohorts/list
- EU Residency Server endpoint: https://eu.mixpanel.com/api/2.0/cohorts/list
- Primary key fields: `id`
- Replication strategy: FULL_TABLE
- Transformations: None.

**[cohort_members (engage)](https://developer.mixpanel.com/docs/data-export-api#section-engage)**
- Standard Server endpoint: https://mixpanel.com/api/2.0/cohorts/list
- EU Residency Server endpoint: https://eu.mixpanel.com/api/2.0/cohorts/list
- Primary key fields: `distinct_id`, `cohort_id`
- Parameters:
  - `filter_by_cohort`: {cohort_id} (from `cohorts` endpoint)
- Replication strategy: FULL_TABLE
- Transformations: For each `cohort_id` in `cohorts` endpoint, query `engage` endpoint with `filter_by_cohort` parameter to create list of `distinct_id` for each `cohort_id`.


## Authentication
Use a [Mixpanel service account](https://docs.mixpanel.com/reference/service-accounts)
with access to the configured project. Set all three fields:

- `service_account_username`: Service-account username.
- `service_account_secret`: Service-account secret.
- `project_id`: Positive integer Mixpanel project ID (an integer or numeric string).

The tap sends HTTP Basic authentication using the service account's username and
secret, and includes `project_id` in discovery, Query API, and raw export requests.
Use `eu_residency=true` for projects in the EU data center.

When any service-account field is supplied, all three must be valid. A complete
service-account configuration takes precedence over `api_secret`; incomplete
configuration or a rejected service account never falls back to the legacy secret.
Store credentials securely and do not include them in logs, tickets, or source code.

Legacy `api_secret`-only configurations retain their existing authentication
behavior where Mixpanel still permits it. Omit all three service-account fields
when using this mode. Mixpanel has disabled API-secret authentication for new
projects and will fully retire it on **March 3, 2027**; see
[Project Secret deprecation](https://docs.mixpanel.com/reference/project-secret).
Rotating an API secret does not resolve an `api_secret_auth_blocked` error.

For managed connections, the connection configuration must pass the two new
service-account credential fields securely and `project_id` as a configuration
property to the tap. This requires a corresponding connections-service update;
changing the tap alone does not migrate existing connection credentials.


## Quick Start

1. Install

    Clone this repository, and then install using setup.py. We recommend using a virtualenv:

    ```bash
    > virtualenv -p python3 venv
    > source venv/bin/activate
    > python setup.py install
    OR
    > cd .../tap-mixpanel
    > pip install .
    ```
2. Dependent libraries. The following dependent libraries were installed.
    ```bash
    > pip install singer-python
    > pip install jsonlines
    > pip install singer-tools
    > pip install target-stitch
    > pip install target-json
    
    ```
    - [singer-tools](https://github.com/singer-io/singer-tools)
    - [target-stitch](https://github.com/singer-io/target-stitch)
    - [jsonlines](https://jsonlines.readthedocs.io/en/latest/) needed for `export` endpoint json-lines formatted data

3. Create your tap's `config.json` file.  The tap config file for this tap should include these entries:
   - `start_date` - the default value to use if no bookmark exists for an endpoint (rfc3339 date string)
   - `user_agent` (string, optional): Process and email for API logging purposes. Example: `tap-mixpanel <api_user_email@your_company.com>`
   - `service_account_username` (string): Service-account username. Required with `service_account_secret` and `project_id`.
   - `service_account_secret` (string): Service-account secret. Required with `service_account_username` and `project_id`.
   - `project_id` (positive integer or numeric string): Mixpanel project ID. Required for service-account authentication.
   - `api_secret` (string, optional, deprecated): Legacy project API secret. Used only when service-account fields are omitted and the project still permits API-secret authentication.
   - `date_window_size` (integer, `30`): Number of days for date window looping through transactional endpoints with from_date and to_date. Default date_window_size is 30 days. Clients with large volumes of events may want to decrease this to 14, 7, or even down to 1-2 days.
   - `attribution_window` (integer, `5`): Latency minimum number of days to look-back to account for delays in attributing accurate results. [Default attribution window is 5 days](https://help.mixpanel.com/hc/en-us/articles/115004616486-Tracking-If-Users-Are-Offline).
   - `project_timezone` (string like `US/Pacific`): Time zone in which integer date times are stored. The project timezone may be found in the project settings in the Mixpanel console. [More info about timezones](https://help.mixpanel.com/hc/en-us/articles/115004547203-Manage-Timezones-for-Projects-in-Mixpanel). 
   - `select_properties_by_default` (`true` or `false`): Mixpanel properties are not fixed and depend on the date being uploaded. During Discovery mode and catalog.json setup, all current/existing properties will be captured. Setting this config parameter to true ensures that new properties on events and engage records are captured. Otherwise new properties will be ignored.
   - `eu_residency` (`true` or `false`): Data Residency refers to the physical/geographical storage location of an organization's data or information. Setting this config parameter to true ensures that it uses EU endpoints to capture the records. As a Mixpanel customer in the EU, you have the option to send your data to Mixpanel's EU data center, and have your data stored exclusively in the EU when creating a new project. [More info about EU data residency](https://help.mixpanel.com/hc/en-us/articles/360039135652-Data-Residency-in-EU).
   - `request_timeout` (integer, `300`): Max time for which request should wait to get a response. Default request_timeout is 300 seconds.
   
    ```json
    {
        "service_account_username": "YOUR_SERVICE_ACCOUNT_USERNAME",
        "service_account_secret": "YOUR_SERVICE_ACCOUNT_SECRET",
        "project_id": 123456,
        "date_window_size": "30",
        "attribution_window": "5",
        "project_timezone": "US/Pacific",
        "select_properties_by_default": "true",
        "start_date": "2019-01-01T00:00:00Z",
        "user_agent": "tap-mixpanel <api_user_email@your_company.com>",
        "eu_residency": "true",
        "request_timeout": 300
    }
    ```
    
      If you want to export only certain events from the [Raw export API](https://developer.mixpanel.com/reference/export)then provide the value of `export_events`

    ```bash
   "export_events": "event_one,event_two"
   ```

    Optionally, also create a `state.json` file. `currently_syncing` is an optional attribute used for identifying the last object to be synced in case the job is interrupted mid-stream. The next run would begin where the last job left off.

    ```json
    {
        "currently_syncing": "engage",
        "bookmarks": {
            "export": "2019-09-27T22:34:39.000000Z",
            "funnels": "2019-09-28T15:30:26.000000Z"
        }
    }
    ```

4. Run the Tap in Discovery Mode
    This creates a catalog.json for selecting objects/fields to integrate:
    ```bash
    tap-mixpanel --config config.json --discover > catalog.json
    ```
   See the Singer docs on discovery mode
   [here](https://github.com/singer-io/getting-started/blob/master/docs/DISCOVERY_MODE.md#discovery-mode).

5. Run the Tap in Sync Mode (with catalog) and [write out to state file](https://github.com/singer-io/getting-started/blob/master/docs/RUNNING_AND_DEVELOPING.md#running-a-singer-tap-with-a-singer-target)

    For Sync mode:
    ```bash
    > tap-mixpanel --config tap_config.json --catalog catalog.json > state.json
    > tail -1 state.json > state.json.tmp && mv state.json.tmp state.json
    ```
    To load to json files to verify outputs:
    ```bash
    > tap-mixpanel --config tap_config.json --catalog catalog.json | target-json > state.json
    > tail -1 state.json > state.json.tmp && mv state.json.tmp state.json
    ```
    To pseudo-load to [Stitch Import API](https://github.com/singer-io/target-stitch) with dry run:
    ```bash
    > tap-mixpanel --config tap_config.json --catalog catalog.json | target-stitch --config target_config.json --dry-run > state.json
    > tail -1 state.json > state.json.tmp && mv state.json.tmp state.json
    ```

6. Test the Tap
    
    While developing the mixpanel tap, the following utilities were run in accordance with Singer.io best practices:
    Pylint to improve [code quality](https://github.com/singer-io/getting-started/blob/master/docs/BEST_PRACTICES.md#code-quality):
    ```bash
    > pylint tap_mixpanel -d missing-docstring -d logging-format-interpolation -d too-many-locals -d too-many-arguments
    ```
    Pylint test resulted in the following score:
    ```bash
    Your code has been rated at 9.67/10
    ```

    To [check the tap](https://github.com/singer-io/singer-tools#singer-check-tap) and verify working:
    ```bash
    > tap-mixpanel --config tap_config.json --catalog catalog.json | singer-check-tap > state.json
    > tail -1 state.json > state.json.tmp && mv state.json.tmp state.json
    ```
    Check tap resulted in the following:
    ```bash
    The output is valid.
    It contained 15697 messages for 7 streams.

          7 schema messages
      15661 record messages
        29 state messages

    Details by stream:
    +----------------+---------+---------+
    | stream         | records | schemas |
    +----------------+---------+---------+
    | export         | 2811    | 1       |
    | funnels        | 132     | 1       |
    | cohort_members | 454     | 1       |
    | engage         | 12119   | 1       |
    | cohorts        | 5       | 1       |
    | annotations    | 6       | 1       |
    +----------------+---------+---------+

    ```

    #### Unit Tests

    Unit tests may be run with the following.

    ```
    python -m pytest --verbose
    ```

    Note, you may need to install test dependencies.

    ```
    pip install -e .'[dev]'
    ```

    All integration tests use service-account credentials when any of the three
    corresponding environment variables is present, and require the complete
    set. Standard-server tests use `TAP_MIXPANEL_SERVICE_ACCOUNT_USERNAME`,
    `TAP_MIXPANEL_SERVICE_ACCOUNT_SECRET`, and `TAP_MIXPANEL_SERVICE_ACCOUNT_PROJECT_ID`.
    EU tests use `TAP_MIXPANEL_EU_SERVICE_ACCOUNT_USERNAME`,
    `TAP_MIXPANEL_EU_SERVICE_ACCOUNT_SECRET`, and
    `TAP_MIXPANEL_EU_SERVICE_ACCOUNT_PROJECT_ID`. The older
    `TAP_MIXPANEL_EU_RESIDENCY_SERVICE_ACCOUNT_USERNAME`,
    `TAP_MIXPANEL_EU_RESIDENCY_SERVICE_ACCOUNT_SECRET`,
    `TAP_MIXPANEL_PROJECT_ID`, and `TAP_MIXPANEL_EU_RESIDENCY_PROJECT_ID`
    names are also accepted when the corresponding variable is unset.
    `project_id` is sent as a connection property, not a
    credential. Provision these values in the CI context or
    test environment and update connections-service to accept them before running
    live integration tests. When no service-account variables are supplied, the
    tests retain legacy `TAP_MIXPANEL_API_SECRET` or
    `TAP_MIXPANEL_EU_RESIDENCY_API_SECRET` support; this cannot work for projects
    where Mixpanel has disabled API-secret authentication.
---

Copyright &copy; 2019 Stitch
