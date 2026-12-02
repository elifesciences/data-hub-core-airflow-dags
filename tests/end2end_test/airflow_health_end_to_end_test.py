import logging
import time

import requests

from tests.end2end_test.end_to_end_test_helper import AirflowAPI


LOGGER = logging.getLogger(__name__)

# The other end to end tests call the pipeline CLIs directly and never talk to Airflow,
# so without this test CI passes even when the api-server or dag-processor crash on startup
# (e.g. an incompatible fastapi / cadwyn version).
# There is no triggerer in docker-compose, so it is not checked here.
REQUIRED_HEALTHY_COMPONENTS = ('metadatabase', 'scheduler', 'dag_processor')

TIMEOUT_SECONDS = 300
POLL_INTERVAL_SECONDS = 10


def test_airflow_api_server_scheduler_and_dag_processor_are_healthy():
    url = f'{AirflowAPI().airflow_url}/api/v2/monitor/health'
    deadline = time.monotonic() + TIMEOUT_SECONDS
    last_result: object = None
    while time.monotonic() < deadline:
        try:
            health = requests.get(url, timeout=10).json()
            if all(
                health.get(name, {}).get('status') == 'healthy'
                for name in REQUIRED_HEALTHY_COMPONENTS
            ):
                LOGGER.info('Airflow is healthy: %r', health)
                return
            last_result = health
        except requests.RequestException as exc:
            last_result = exc
        LOGGER.info('Airflow not healthy yet: %r', last_result)
        time.sleep(POLL_INTERVAL_SECONDS)
    raise AssertionError(
        f'Airflow not healthy after {TIMEOUT_SECONDS} seconds: {last_result!r}'
    )
