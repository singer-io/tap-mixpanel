#!/usr/bin/env python3

import json
import sys
from datetime import timedelta

import singer
from singer import utils
from singer.utils import strftime, strptime_to_utc

from tap_mixpanel.client import MixpanelClient
from tap_mixpanel.discover import discover as _discover
from tap_mixpanel.sync import sync as _sync

LOGGER = singer.get_logger()

REQUEST_TIMEOUT = 300
REQUIRED_CONFIG_KEYS = [
    "project_timezone",
    "attribution_window",
    "start_date",
    "user_agent",
]


def do_discover(client, properties_flag):
    """Call the discovery function.

    Args:
        client (MixpanelClient): Client object to make http calls.
        properties_flag (str): Setting this argument to `true` ensures that new properties on
                               events and engage records are captured.
    """
    LOGGER.info("Starting discover")
    catalog = _discover(client, properties_flag)
    json.dump(catalog.to_dict(), sys.stdout, indent=2)
    LOGGER.info("Finished discover")


@singer.utils.handle_top_exception(LOGGER)
def main():
    """
    Run discover mode or sync mode.
    """
    parsed_args = singer.utils.parse_args(REQUIRED_CONFIG_KEYS)

    start_date = parsed_args.config["start_date"]
    # Set request timeout to config param `request_timeout` value.
    # If value is 0, "0", "" or not passed then it sets default to 300 seconds.
    config_request_timeout = parsed_args.config.get("request_timeout")
    if config_request_timeout and float(config_request_timeout):
        request_timeout = float(config_request_timeout)
    else:
        request_timeout = REQUEST_TIMEOUT

    start_dttm = strptime_to_utc(start_date)
    now_dttm = utils.now()
    if parsed_args.config.get("end_date"):
        now_dttm = strptime_to_utc(parsed_args.config.get("end_date"))
    delta_days = (now_dttm - start_dttm).days
    if delta_days >= 365:
        delta_days = 365
        start_date = strftime(now_dttm - timedelta(days=delta_days))
        LOGGER.warning("start_date greater than 1 year maximum for API.")
        LOGGER.warning("Setting start_date to 1 year ago, %s", start_date)

    # Check support for EU endpoints
    if str(parsed_args.config.get("eu_residency")).lower() == "true":
        api_domain = "eu.mixpanel.com"
    else:
        api_domain = "mixpanel.com"

    service_account_fields = (
        "service_account_username", "service_account_secret", "project_id"
    )
    if any(field in parsed_args.config for field in service_account_fields) and any(
        parsed_args.config.get(field) is None for field in service_account_fields
    ):
        raise ValueError(
            "Error: service_account_username, service_account_secret, and project_id "
            "must all be configured for service-account authentication."
        )

    with MixpanelClient(
        parsed_args.config.get("api_secret"),
        api_domain,
        request_timeout,
        parsed_args.config["user_agent"],
        service_account_username=parsed_args.config.get("service_account_username"),
        service_account_secret=parsed_args.config.get("service_account_secret"),
        project_id=parsed_args.config.get("project_id"),
    ) as client:

        state = {}
        if parsed_args.state:
            state = parsed_args.state

        config = parsed_args.config
        client.__api_domain = api_domain
        properties_flag = config.get("select_properties_by_default")

        if parsed_args.discover:
            do_discover(client, properties_flag)
        else:
            catalog = parsed_args.catalog
            if not catalog:
                catalog = _discover(client, properties_flag)
            _sync(
                client=client,
                config=config,
                catalog=catalog,
                state=state,
                start_date=start_date,
            )


if __name__ == "__main__":
    main()
