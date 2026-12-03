"""Идемпотентно создаёт исторические запуски для учебных Airflow-инцидентов.

Запускается один раз сервисом airflow-seed. Реальные задачи не выполняются:
нужны только DagRun/TaskInstance с прошлыми датами, состояниями и логами,
чтобы в UI можно было разбирать OOM, skew, zombie, retries, pool и SLA.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.configuration import conf
from airflow.models import DagBag, DagRun, Pool, SlaMiss, TaskInstance
from airflow.utils.session import create_session
from airflow.utils.state import State
from airflow.utils.types import DagRunType

DAG_IDS = [
    "airflow_oom_incident",
    "airflow_skew_incident",
    "airflow_zombie_incident",
    "airflow_retry_incident",
    "airflow_pool_incident",
    "airflow_sla_incident",
]

TZ = timezone.utc
RUN_DATE = datetime(2026, 12, 3, tzinfo=TZ)


def at(hour: int, minute: int = 0) -> datetime:
    return RUN_DATE.replace(hour=hour, minute=minute)


def run_id(hour: int, minute: int = 0) -> str:
    return f"manual__2026-12-03T{hour:02d}:{minute:02d}:00+00:00"


def log_path(dag_id: str, run: str, task_id: str, attempt: int) -> Path:
    base = Path(conf.get("logging", "base_log_folder"))
    return base / f"dag_id={dag_id}" / f"run_id={run}" / f"task_id={task_id}" / f"attempt={attempt}.log"


def write_log(dag_id: str, run: str, task_id: str, attempt: int, text: str) -> None:
    path = log_path(dag_id, run, task_id, attempt)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text.strip() + "\n", encoding="utf-8")


RUNS = [
    {
        "dag_id": "airflow_oom_incident",
        "run_id": run_id(6),
        "start": at(6),
        "end": at(6, 12),
        "state": State.FAILED,
        "tasks": [
            {
                "task_id": "run_memory_hungry_job",
                "state": State.FAILED,
                "start": at(6),
                "end": at(6, 12),
                "try_number": 1,
                "max_tries": 1,
                "log": """
[2026-12-03 06:00:01,104] {bash.py:168} INFO - Running command: set -euo pipefail ...
[2026-12-03 06:00:01,221] {bash.py:179} INFO - Output:
INFO: building local list of 60_000_000 events
INFO: materializing 60000000 rows in the driver process
Traceback (most recent call last):
  File "<stdin>", line 3, in <module>
MemoryError: Unable to allocate 4.2 GiB for an array with shape (60000000,)
[2026-12-03 06:12:18,552] {taskinstance.py:1400} ERROR - Task failed with exception
[2026-12-03 06:12:18,553] {taskinstance.py:1402} INFO - Task exited with return code 137
[2026-12-03 06:12:18,554] {taskinstance.py:1402} INFO - Killed (OOM killer): cgroup memory limit reached
""",
            }
        ],
    },
    {
        "dag_id": "airflow_skew_incident",
        "run_id": run_id(4),
        "start": at(4),
        "end": at(5, 54),
        "state": State.SUCCESS,
        "tasks": [
            {
                "task_id": "skewed_groupby",
                "state": State.SUCCESS,
                "start": at(4),
                "end": at(5, 52),
                "try_number": 1,
                "max_tries": 1,
                "log": """
[2026-12-03 04:00:02,010] {spark_submit.py:402} INFO - Spark-Submit cmd: spark-submit --master spark://spark-master:7077 ...
[2026-12-03 04:01:11,004] {dagscheduler.py:...} INFO - Stage 4: groupBy at airflow_skew_job.py:20
[2026-12-03 05:51:42,771] {tasksetmanager.py:...} WARN - Finished task 17.0 in stage 4.0 in 6720000 ms (max task time)
[2026-12-03 05:51:42,772] {tasksetmanager.py:...} INFO - Median task time in stage 4.0: 41000 ms
[2026-12-03 05:51:43,001] {dagscheduler.py:...} INFO - Job 4 finished: groupBy at airflow_skew_job.py:20, took 6720 s
[2026-12-03 05:52:01,118] {bash.py:...} INFO - Task exited with return code 0
""",
            },
            {
                "task_id": "publish_result",
                "state": State.SUCCESS,
                "start": at(5, 52),
                "end": at(5, 54),
                "try_number": 1,
                "max_tries": 1,
                "log": """
[2026-12-03 05:52:01,300] {bash.py:168} INFO - Running command: echo 'INFO: counts published ...'
INFO: counts published to /data/incidents/airflow_skew_counts
[2026-12-03 05:54:00,012] {taskinstance.py:1402} INFO - Task exited with return code 0
""",
            },
        ],
    },
    {
        "dag_id": "airflow_zombie_incident",
        "run_id": run_id(3),
        "start": at(3),
        "end": at(3, 25),
        "state": State.FAILED,
        "tasks": [
            {
                "task_id": "stuck_sensor",
                "state": State.FAILED,
                "start": at(3),
                "end": at(3, 25),
                "try_number": 1,
                "max_tries": 1,
                "log": """
[2026-12-03 03:00:01,240] {bash.py:168} INFO - Running command: echo 'waiting for upstream partition'; sleep 600
waiting for upstream partition
[2026-12-03 03:24:59,001] {scheduler_job.py:...} WARNING - Task became zombie: airflow_zombie_incident.stuck_sensor
[2026-12-03 03:24:59,002] {scheduler_job.py:...} WARNING - No heartbeat for 1500 seconds; zombie_task_threshold=300
[2026-12-03 03:25:00,001] {taskinstance.py:1400} ERROR - Task failed with exception: Task became zombie
[2026-12-03 03:25:00,002] {taskinstance.py:1402} INFO - Task exited with return code -9
""",
            }
        ],
    },
    {
        "dag_id": "airflow_retry_incident",
        "run_id": run_id(2),
        "start": at(2),
        "end": at(2, 18),
        "state": State.FAILED,
        "tasks": [
            {
                "task_id": "flaky_load",
                "state": State.FAILED,
                "start": at(2),
                "end": at(2, 18),
                "try_number": 4,
                "max_tries": 6,
                "log": """
[2026-12-03 02:00:02,100] {bash.py:168} INFO - Attempt 1/6: loading orders partition
ERROR: connection reset by peer while loading orders partition
[2026-12-03 02:02:03,100] {taskinstance.py:1402} INFO - Task exited with return code 1
[2026-12-03 02:03:03,100] {taskinstance.py:1402} INFO - Retrying: attempt 2/6 after 60 seconds
[2026-12-03 02:04:04,100] {bash.py:168} INFO - Attempt 2/6: loading orders partition
ERROR: connection reset by peer while loading orders partition
[2026-12-03 02:06:05,100] {taskinstance.py:1402} INFO - Task exited with return code 1
[2026-12-03 02:07:05,100] {taskinstance.py:1402} INFO - Retrying: attempt 3/6 after 60 seconds
[2026-12-03 02:08:06,100] {bash.py:168} INFO - Attempt 3/6: loading orders partition
ERROR: connection reset by peer while loading orders partition
[2026-12-03 02:10:07,100] {taskinstance.py:1402} INFO - Task exited with return code 1
[2026-12-03 02:11:07,100] {taskinstance.py:1402} INFO - Retrying: attempt 4/6 after 60 seconds
[2026-12-03 02:12:08,100] {bash.py:168} INFO - Attempt 4/6: loading orders partition
ERROR: connection reset by peer while loading orders partition
[2026-12-03 02:18:09,100] {taskinstance.py:1400} ERROR - Task failed with exception: persistent connection reset
[2026-12-03 02:18:09,101] {taskinstance.py:1402} INFO - Task exited with return code 1
""",
            }
        ],
    },
    {
        "dag_id": "airflow_pool_incident",
        "run_id": run_id(1),
        "start": at(1),
        "end": None,
        "state": State.RUNNING,
        "tasks": [
            {
                "task_id": "load_orders",
                "state": State.RUNNING,
                "start": at(1),
                "end": None,
                "try_number": 1,
                "max_tries": 1,
                "log": """
[2026-12-03 01:00:01,111] {bash.py:168} INFO - Running command: echo 'loading load_orders'; sleep 30
loading load_orders
[2026-12-03 01:00:01,112] {taskinstance.py:...} INFO - Task is running; pool=etl_slots, pool_slots=1
""",
            },
            {
                "task_id": "load_events",
                "state": State.QUEUED,
                "start": None,
                "end": None,
                "try_number": 0,
                "max_tries": 1,
                "queued": at(1),
                "log": """
[2026-12-03 01:00:02,000] {taskinstance.py:...} INFO - Task is queued: waiting for pool etl_slots
[2026-12-03 01:00:02,001] {taskinstance.py:...} INFO - pool=etl_slots, pool_slots=1, slots=1, running=1
""",
            },
            {
                "task_id": "load_products",
                "state": State.QUEUED,
                "start": None,
                "end": None,
                "try_number": 0,
                "max_tries": 1,
                "queued": at(1),
                "log": """
[2026-12-03 01:00:02,100] {taskinstance.py:...} INFO - Task is queued: waiting for pool etl_slots
[2026-12-03 01:00:02,101] {taskinstance.py:...} INFO - pool=etl_slots, pool_slots=1, slots=1, running=1
""",
            },
        ],
    },
    {
        "dag_id": "airflow_sla_incident",
        "run_id": run_id(0),
        "start": at(0),
        "end": at(2),
        "state": State.SUCCESS,
        "tasks": [
            {
                "task_id": "daily_rollup",
                "state": State.SUCCESS,
                "start": at(0),
                "end": at(2),
                "try_number": 1,
                "max_tries": 1,
                "log": """
[2026-12-03 00:00:01,010] {bash.py:168} INFO - Running command: sleep 3; echo 'daily rollup complete'
daily rollup complete
[2026-12-03 00:00:04,020] {taskinstance.py:1402} INFO - Task exited with return code 0
[2026-12-03 02:00:00,000] {sla.py:...} WARNING - SLA miss: daily_rollup exceeded 30 minutes
""",
            }
        ],
    },
]


def main() -> None:
    bag = DagBag(dag_folder="/opt/airflow/dags", include_examples=False)
    if bag.import_errors:
        raise SystemExit(f"DAG import errors: {bag.import_errors}")
    missing = [dag_id for dag_id in DAG_IDS if dag_id not in bag.dags]
    if missing:
        raise SystemExit(f"DAGs not found: {missing}")

    with create_session() as session:
        pool = session.query(Pool).filter(Pool.pool == "etl_slots").one_or_none()
        if pool is None:
            session.add(Pool(pool="etl_slots", slots=1, description="Учебный пул: один слот"))
        else:
            pool.slots = 1
            pool.description = "Учебный пул: один слот"
        session.flush()

        for spec in RUNS:
            dag_id = spec["dag_id"]
            rid = spec["run_id"]
            session.query(TaskInstance).filter(
                TaskInstance.dag_id == dag_id, TaskInstance.run_id == rid
            ).delete(synchronize_session=False)
            session.query(DagRun).filter(
                DagRun.dag_id == dag_id, DagRun.run_id == rid
            ).delete(synchronize_session=False)
            session.query(SlaMiss).filter(SlaMiss.dag_id == dag_id).delete(
                synchronize_session=False
            )

        session.commit()

        for spec in RUNS:
            dag = bag.dags[spec["dag_id"]]
            dag.sync_to_db(session=session)
            run = dag.create_dagrun(
                state=spec["state"],
                execution_date=spec["start"],
                run_id=spec["run_id"],
                start_date=spec["start"],
                run_type=DagRunType.MANUAL,
                session=session,
                data_interval=(spec["start"], spec["start"]),
            )
            run.end_date = spec["end"]
            session.merge(run)

            for task_spec in spec["tasks"]:
                ti = (
                    session.query(TaskInstance)
                    .filter(
                        TaskInstance.dag_id == spec["dag_id"],
                        TaskInstance.run_id == spec["run_id"],
                        TaskInstance.task_id == task_spec["task_id"],
                    )
                    .one()
                )
                ti.state = task_spec["state"]
                ti.start_date = task_spec["start"]
                ti.end_date = task_spec["end"]
                ti.duration = (
                    (task_spec["end"] - task_spec["start"]).total_seconds()
                    if task_spec["end"] and task_spec["start"]
                    else None
                )
                ti.try_number = task_spec["try_number"]
                ti.max_tries = task_spec["max_tries"]
                ti.hostname = "airflow-scheduler"
                ti.pool = "etl_slots" if spec["dag_id"] == "airflow_pool_incident" else "default_pool"
                ti.pool_slots = 1
                ti.operator = dag.get_task(task_spec["task_id"]).task_type
                ti.queued_dttm = task_spec.get("queued")
                session.merge(ti)
                write_log(
                    spec["dag_id"],
                    spec["run_id"],
                    task_spec["task_id"],
                    task_spec["try_number"],
                    task_spec["log"],
                )

            if spec["dag_id"] == "airflow_sla_incident":
                session.add(
                    SlaMiss(
                        dag_id=spec["dag_id"],
                        task_id="daily_rollup",
                        execution_date=spec["start"],
                        timestamp=at(0, 30),
                        description="daily_rollup exceeded 30 minutes",
                        notification_sent=True,
                        email_sent=False,
                    )
                )

        session.commit()

    print("Seeded Airflow incidents:")
    for spec in RUNS:
        print(f"  {spec['dag_id']} -> {spec['run_id']} ({spec['state']})")


if __name__ == "__main__":
    main()
