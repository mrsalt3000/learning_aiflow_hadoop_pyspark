"""Учебные инциденты Airflow: OOM, skew, zombie, retries, pool и SLA.

DAG-и намеренно оставлены «сломанными»: по ним уже есть исторические запуски,
которые создаёт jobs/seed_airflow_incidents.py. Ничего запускать не нужно —
открывайте Grid/DAG Runs и разбирайте логи.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

START = datetime(2024, 1, 1)
COMMON = {
    "start_date": START,
    "schedule_interval": None,
    "catchup": False,
    "is_paused_upon_creation": True,
    "default_args": {"owner": "lab", "retries": 0},
}

with DAG(
    dag_id="airflow_oom_incident",
    description="Task падает с exit 137: не хватило памяти",
    doc_md="""
    ## Инцидент: OOM

    Задача `run_memory_hungry_job` падает с кодом 137. В логе — попытка
    материализовать 60 млн строк в памяти процесса и `Killed`.

    Смотрите Grid → упавший таск → Logs, затем `docker stats` и лимиты
    контейнера `airflow-scheduler` (LocalExecutor выполняет задачи внутри него).
    """,
    tags=["airflow", "incident", "oom"],
    **COMMON,
) as dag_oom:
    run_memory_hungry_job = BashOperator(
        task_id="run_memory_hungry_job",
        bash_command="""
set -uo pipefail
echo "INFO: building local list of 60_000_000 events"
python - <<'PY'
rows = 60_000_000
print(f"INFO: materializing {rows} rows in the driver process")
raise MemoryError("Unable to allocate 4.2 GiB for an array with shape (60000000,)")
PY
echo "Killed: process exceeded memory limit" >&2
exit 137
""",
        execution_timeout=timedelta(minutes=20),
    )

with DAG(
    dag_id="airflow_skew_incident",
    description="Task идёт почти два часа из-за перекоса в Spark groupBy",
    doc_md="""
    ## Инцидент: skew

    `skewed_groupby` читает 60 млн events и группирует по `user_id`, где
    `user_id=1` даёт 60% строк. Одна задача тянет почти весь объём, остальные
    простаивают. В историческом запуске стадия шла 1 ч 52 мин.

    Смотрите Gantt/Task Duration, затем Spark UI: max task time против медианы.
    """,
    tags=["airflow", "incident", "spark", "skew"],
    **COMMON,
) as dag_skew:
    skewed_groupby = SparkSubmitOperator(
        task_id="skewed_groupby",
        conn_id="spark_default",
        application="/opt/jobs/airflow_skew_job.py",
        name="airflow-skew-incident",
        conf={
            "spark.sql.shuffle.partitions": "200",
            "spark.executor.memory": "1g",
            "spark.executor.cores": "1",
        },
        verbose=False,
        execution_timeout=timedelta(hours=3),
    )

    publish_result = BashOperator(
        task_id="publish_result",
        bash_command="echo 'INFO: counts published to /data/incidents/airflow_skew_counts'",
    )

    skewed_groupby >> publish_result

with DAG(
    dag_id="airflow_zombie_incident",
    description="Task завис в running; scheduler пометил его zombie",
    doc_md="""
    ## Инцидент: zombie task

    `stuck_sensor` не отдаёт heartbeat, scheduler считает его потерянным и
    помечает zombie. В историческом запуске задача висела 25 минут.

    Смотрите состояния Task Instance и `docker compose logs airflow-scheduler`
    по слову `zombie`; проверьте `zombie_task_threshold` и heartbeat воркера.
    """,
    tags=["airflow", "incident", "zombie"],
    **COMMON,
) as dag_zombie:
    stuck_sensor = BashOperator(
        task_id="stuck_sensor",
        bash_command="echo 'waiting for upstream partition'; sleep 600",
    )

with DAG(
    dag_id="airflow_retry_incident",
    description="Один task ретраится пять раз из-за постоянной ошибки",
    doc_md="""
    ## Инцидент: retry storm

    `flaky_load` падает с connection reset, но в DAG стоит `retries=5` и
    фиксированная задержка. В историческом запуске было четыре попытки.

    Смотрите Task Instance → Try number и логи каждой попытки; проверьте,
    не маскируют ли retries постоянную ошибку.
    """,
    tags=["airflow", "incident", "retry"],
    **COMMON,
) as dag_retry:
    flaky_load = BashOperator(
        task_id="flaky_load",
        bash_command="""
echo "ERROR: connection reset by peer while loading orders partition"
exit 1
""",
        retries=5,
        retry_delay=timedelta(minutes=1),
    )

with DAG(
    dag_id="airflow_pool_incident",
    description="Три задачи стоят в queued: в пуле etl_slots только один слот",
    doc_md="""
    ## Инцидент: pool starvation

    Три независимые задачи используют пул `etl_slots` с одним слотом.
    В историческом запуске одна задача занимает слот, две другие стоят в
    `queued`. Это не ошибка DAG, а нехватка ресурсов пула.

    Смотрите Admin → Pools и Grid; сравните `pool_slots` с `slots`.
    """,
    tags=["airflow", "incident", "pool"],
    **COMMON,
) as dag_pool:
    for task_id in ("load_orders", "load_events", "load_products"):
        BashOperator(
            task_id=task_id,
            bash_command=f"echo 'loading {task_id}'; sleep 30",
            pool="etl_slots",
            pool_slots=1,
        )

with DAG(
    dag_id="airflow_sla_incident",
    description="SLA нарушен, хотя task успешно завершился",
    doc_md="""
    ## Инцидент: SLA miss

    `daily_rollup` успешен, но его SLA истёк задолго до конца: в историческом
    запуске задача шла два часа при SLA 30 минут. Airflow фиксирует SLA miss,
    но не останавливает задачу.

    Смотрите Browse → SLA Misses и Task Duration; проверьте `sla` и расписание.
    """,
    tags=["airflow", "incident", "sla"],
    **COMMON,
) as dag_sla:
    daily_rollup = BashOperator(
        task_id="daily_rollup",
        bash_command="sleep 3; echo 'daily rollup complete'",
        sla=timedelta(minutes=30),
    )
