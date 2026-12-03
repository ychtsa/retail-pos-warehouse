from datetime import timedelta
import os

import pendulum
from airflow.sdk import dag, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable


@dag(dag_id="retail_daily", schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
     start_date=pendulum.datetime(2010, 12, 1, tz="UTC"),
     end_date=pendulum.datetime(2011, 12, 9, tz="UTC"),
     catchup=False, max_active_runs=3, tags=["retail"])
def retail_daily():
    @task(retries=1, retry_delay=timedelta(seconds=3))
    def publish_snapshot():
        from retail.pipeline import run

        ctx = get_current_context()
        day = ctx["data_interval_start"].date()
        return run(day, os.environ["SNAPSHOT_ROOT"], dag_run_id=ctx["run_id"])

    publish_snapshot()


retail_daily()
