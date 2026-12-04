# Учебный стенд: Hadoop (HDFS) + Spark + Airflow в Docker Compose

Воспроизводимый локальный стенд для WSL2 (Ubuntu): HDFS хранит данные, Spark
считает, Airflow оркестрирует. Поднимается одной командой `docker compose up -d`.
Портал на `:8090` — единая точка входа: ссылки на Airflow, YARN, Jupyter, Spark и
HDFS, задачник 14+8+6 с подсказками/решебником и учебные таблицы.
DAG `spark_hdfs_demo` кладёт файл в HDFS через WebHDFS, запускает PySpark WordCount
через `SparkSubmitOperator` и проверяет, что в HDFS появились `_SUCCESS` и `part-*`.

```
                 ┌──────────────────────────── docker network ───────────────────────────┐
                 │                                                                        │
  localhost:8090 │  portal (FastAPI + SQLite) — задачник, таблицы, статусы продуктов       │
   (портал)      │            │                                                          │
  localhost:8080 │  airflow-webserver ── airflow-scheduler ── postgres:13 (metadata)      │
   (Airflow UI)  │            │                  │                                      │
                 │            └──── spark-submit ─┼──► spark-master:7077 (UI :8080→8081)  │
                 │                               │            │                          │
  localhost:8889 │  jupyter (edge node) ─────────┘        spark-worker (4g / 4 cores)     │
 (JupyterLab)    │        │                                                              │
                 │        ├── spark://spark-master:7077   (standalone)                    │
                 │        └── yarn ── resourcemanager :8088 / nodemanager 4GB, 4 vCPU      │
                 │        │                                                              │
                 │        └── hdfs://namenode:9000                                       │
                 │            │                                                          │
                 │       namenode:9000 (UI :9870) ◄── datanode:9866/9864                 │
                 └────────────────────────────────────────────────────────────────────────┘
```

Jupyter — отдельный «сервер» (edge node): сам не считает, а подключается к кластеру.
В стенде два ресурс-менеджера: Spark standalone (`spark://spark-master:7077`) и
YARN (`resourcemanager:8032`, UI `:8088`) — DAG и ноутбуки показывают оба пути.

## Версии (проверено в контейнерах)

| Компонент | Версия | Где |
|---|---|---|
| Hadoop / HDFS | 3.3.6 | `apache/hadoop:3.3.6` |
| YARN | 3.3.6 | `mrsalt3000/hadoop-lab-yarn:3.3.6-py3.9` |
| Spark | 3.3.4 (prebuilt for Hadoop 3) | `/opt/spark` в обоих образах |
| PySpark | 3.3.4 | `import pyspark` в Airflow/Jupyter |
| Python | 3.9.23 (Spark/Jupyter), 3.9.17 (Airflow) | оба 3.9.x |
| Java | OpenJDK 11.0.32.1 (Debian, headless) | Spark, Airflow, Jupyter |
| Airflow | 2.6.3 | `mrsalt3000/hadoop-lab-airflow:2.6.3-py3.9-spark3.3.4` |
| providers-apache-spark | 4.1.1 | constraints Airflow 2.6.3 |
| JupyterLab | 3.6.8 | `mrsalt3000/hadoop-lab-jupyter:3.3.4-py3.9` |
| Портал | FastAPI 0.103.2 + SQLite | `mrsalt3000/hadoop-lab-portal:1.0` |
| PostgreSQL | 13 | `postgres:13` |
| Docker Compose | ≥ 2.14 | проверено на v5.1.4 |

Кастомные образы лежат в публичном Docker Hub
[`mrsalt3000`](https://hub.docker.com/u/mrsalt3000) (`hadoop-lab-*`); compose
тянет их по тегам, `latest` не используется. `apache/hadoop:3` — плавающий тег,
поэтому взят конкретный `3.3.6` (Hadoop 3.3.x).

## Требования

- WSL2 с Linux-ФС (проект **не** в `/mnt/c`), Docker + Compose.
- ~10 ГБ RAM для WSL. На этой машине 15 ГиБ / 16 CPU — с запасом.
- Свободные порты: 8080, 8081, 7077, 8088, 8090, 8889, 9000, 9870 (8888 занят другим
  Jupyter-контейнером этой машины, поэтому Jupyter стенда слушает 8889).

Если памяти меньше, создайте `%UserProfile%\.wslconfig` (вручную, на Windows):

```ini
[wsl2]
memory=12GB
processors=6
swap=4GB
```

Затем `wsl --shutdown` и перезапуск WSL.

## Структура

```
.
├── docker-compose.yml            # тянет готовые образы из Docker Hub
├── docker-compose.build.yml      # только для локальной сборки maintainers
├── .env                          # DOCKERHUB_USER, AIRFLOW_UID, пароли, ресурсы
├── AGENTS.md                     # правила: задача ↔ теория, проверки портала
├── docker/
│   ├── airflow/
│   │   ├── Dockerfile            # Airflow 2.6.3 + Java 11 + Spark 3.3.4 + pyspark 3.3.4
│   │   └── constraints-3.9.txt   # локальная копия constraints-2.6.3 (677 строк)
│   ├── spark/Dockerfile          # python:3.9 + Java 11 + Spark 3.3.4 + pyspark 3.3.4
│   ├── jupyter/Dockerfile        # Spark-клиент + JupyterLab (edge node)
│   ├── yarn/Dockerfile           # Hadoop 3.3.6 (RM/NM) поверх Python 3.9 / Java 11
│   └── portal/Dockerfile         # FastAPI + SQLite
├── portal/
│   ├── app.py                    # страницы, API статусов и прогресса
│   ├── content.py                # 28 задач, 7 таблиц, продукты
│   ├── theory.py                 # 7 страниц теории, SVG-схемы, связи задач
│   ├── requirements.txt
│   ├── templates/                # включая templates/theory/
│   └── static/
├── notebooks/
│   ├── 01_wordcount_hdfs.ipynb       # Spark standalone + HDFS
│   └── 02_wordcount_hdfs_yarn.ipynb  # Spark on YARN + HDFS
├── hadoop/
│   ├── conf/core-site.xml        # fs.defaultFS=hdfs://namenode:9000
│   ├── conf/hdfs-site.xml        # replication=1, каталоги NN/DN
│   ├── conf/log4j.properties
│   ├── conf/yarn-site.xml        # ResourceManager/NodeManager, ёмкость узла
│   ├── conf/mapred-site.xml      # mapreduce.framework.name=yarn
│   ├── conf/capacity-scheduler.xml
│   └── namenode-entrypoint.sh    # идемпотентный format + запуск NameNode
├── dags/
│   ├── spark_hdfs_demo.py        # Spark standalone
│   ├── spark_hdfs_demo_yarn.py   # Spark on YARN
│   └── airflow_incidents.py      # 6 учебных инцидентов Airflow
├── jobs/
│   ├── wordcount.py
│   ├── input.txt
│   ├── create_lab_tables.py      # Parquet-таблицы /data/tasks для задачника
│   ├── airflow_skew_job.py       # Spark-джоба для инцидента skew
│   └── seed_airflow_incidents.py # исторические запуски без ожидания
├── data/                         # общий volume (./data → /opt/data)
├── logs/                         # логи Airflow (chown в airflow-init)
└── plugins/
```

## Запуск из Docker Hub

Кастомные образы опубликованы в Docker Hub под `mrsalt3000/hadoop-lab-*`; собирать
ничего не нужно. Достаточно скачать их и поднять compose:

```bash
cd /home/mrsalt/projects/learning_aiflow_hadoop_pyspark
docker compose pull
docker compose up -d
docker compose ps
```

Первый запуск: скачиваются образы (около 11 ГБ), форматируется HDFS,
инициализируется metadata DB Airflow, создаётся пользователь `admin/admin`.
Сервис `lab-data-init` проверяет `_SUCCESS` у семи таблиц и на чистом HDFS
генерирует `users`, `products`, `orders` (30 млн), `events` (60 млн) и остальные;
портал стартует после этого. На повторном `up` таблицы уже есть — шаг пропускается.
`airflow-init`, `lab-data-init` и `airflow-seed` завершаются с кодом 0 — это нормально.

В нестабильной сети Docker Hub может ответить `TLS handshake timeout`; повторите
`docker compose pull` — слои уже скачанные, докачка идёт с места обрыва. Desktop-ярлык
делает до пяти попыток автоматически.

Если образы нужно собрать самому (например, после правки Dockerfile), есть
отдельный override; обычный `docker compose up` его не использует:

```bash
COMPOSE_BUILD="docker compose -f docker-compose.yml -f docker-compose.build.yml"
$COMPOSE_BUILD build spark-master
$COMPOSE_BUILD build airflow-webserver jupyter resourcemanager
$COMPOSE_BUILD build portal
docker compose up -d
```

Порядок сборки важен: Airflow, Jupyter и YARN используют Spark-образ как базу
(см. «Отклонения»). Для форка с другим Docker Hub-аккаунтом поменяйте
`DOCKERHUB_USER` в `.env`.

Открыть:

- Портал (единая точка входа) — <http://localhost:8090>
- Airflow UI — <http://localhost:8080> (`admin` / `admin`)
- HDFS NameNode UI — <http://localhost:9870>
- Spark Master UI — <http://localhost:8081>
- YARN ResourceManager UI — <http://localhost:8088>
- JupyterLab (edge node) — <http://localhost:8889/lab?token=lab>

## Проверка (все пункты выполнены на этом стенде)

```bash
# 1. Образы и статусы
docker compose pull                  # кастомные образы из mrsalt3000/hadoop-lab-*
docker compose ps                    # webserver/postgres/spark-*/namenode healthy

# 2. Версии в Airflow
docker compose exec airflow-scheduler python --version        # Python 3.9.17
docker compose exec airflow-scheduler spark-submit --version  # version 3.3.4
docker compose exec airflow-scheduler java -version           # openjdk 11.0.32.1
docker compose exec airflow-scheduler pip check               # No broken requirements found.

# 3. Python в Spark-контейнере
docker compose exec spark-master python --version             # Python 3.9.23

# 4. HDFS
docker compose exec namenode hdfs dfs -ls /
docker compose exec namenode hdfs dfsadmin -report | grep -E "Live datanodes|Name:"

# 5. Полный прогон DAG (put → Spark → проверка)
docker compose exec airflow-scheduler airflow dags test spark_hdfs_demo 2024-01-01
docker compose exec namenode hdfs dfs -cat /data/out/part-00000

# 6. Масштабирование воркеров
docker compose up -d --scale spark-worker=2
docker compose exec spark-master python3 -c \
  "import urllib.request,json; d=json.load(urllib.request.urlopen('http://localhost:8080/json/')); print('alive workers:', d['aliveworkers'])"
docker compose up -d --scale spark-worker=1

# 7. Jupyter edge node
docker compose exec jupyter jupyter lab --version               # 3.6.8
docker compose exec jupyter python -c "import pyspark; print(pyspark.__version__)"  # 3.3.4
docker compose exec jupyter jupyter nbconvert --execute --to notebook \
  --output /tmp/check.ipynb /opt/notebooks/01_wordcount_hdfs.ipynb
docker compose exec namenode hdfs dfs -ls /data/out_jupyter

# 8. YARN
docker compose exec resourcemanager yarn node -list
docker compose exec resourcemanager yarn application -list -appStates ALL
docker compose exec airflow-scheduler airflow dags test spark_hdfs_demo_yarn 2024-01-01
docker compose exec namenode hdfs dfs -ls /data/out
docker compose exec jupyter jupyter nbconvert --execute --to notebook \
  --output /tmp/check_yarn.ipynb /opt/notebooks/02_wordcount_hdfs_yarn.ipynb
docker compose exec namenode hdfs dfs -ls /data/out_yarn_jupyter

# 9. Портал и задачник
curl -s -o /dev/null -w '%{http_code}\n' http://localhost:8090/
curl -s http://localhost:8090/api/status | python3 -m json.tool
curl -s http://localhost:8090/api/progress
curl -s -X POST -H 'Content-Type: application/json' -d '{"solved": true}' \
  http://localhost:8090/api/tasks/py-skew-join/solved

# 10. Таблицы (пересоздание, если нужно)
docker compose exec airflow-scheduler spark-submit --master spark://spark-master:7077 \
  --conf spark.driver.host=airflow-scheduler --conf spark.driver.bindAddress=0.0.0.0 \
  /opt/jobs/create_lab_tables.py
docker compose exec namenode hdfs dfs -ls /data/tasks
```

DAG также запускается из UI: `spark_hdfs_demo` → Trigger DAG.

## Инциденты Airflow

Шесть DAG-ов лежат в `dags/airflow_incidents.py` и намеренно оставлены «сломанными»:
`airflow_oom_incident`, `airflow_skew_incident`, `airflow_zombie_incident`,
`airflow_retry_incident`, `airflow_pool_incident`, `airflow_sla_incident`.
Сервис `airflow-seed` один раз создаёт для них исторические запуски с датами,
состояниями и логами — ждать выполнения тяжёлых задач не нужно. Сам seeder
идемпотентен: при повторном `docker compose up -d` он пересоздаёт только эти
учебные запуски. `airflow-seed` завершается с кодом 0, как и `airflow-init`.

Все шесть DAG-ов созданы paused (`is_paused_upon_creation=True`), чтобы scheduler
не начал выполнять их сам. Запускать вручную не обязательно: в портале у каждой
задачи есть конкретный run_id и путь в Airflow UI.

## Как устроено

- **HDFS.** Один NameNode (`namenode:9000`, UI `:9870`) и один DataNode.
  `hadoop/namenode-entrypoint.sh` форматирует хранилище только если в
  `/hadoop/dfs/name/current/VERSION` ещё нет метаданных — повторные `up` данные не теряют.
  Каталоги HDFS — в named volumes `namenode-data` / `datanode-data`.
  `dfs.namenode.rpc-address` не переопределяется: иначе DataNode пытается идти на `0.0.0.0`.
- **Spark standalone.** Master публикует `spark://spark-master:7077` (флаг `--host`,
  иначе воркеры/драйвер получили бы недоступное имя контейнера). Worker —
  `SPARK_WORKER_MEMORY=4g`, `SPARK_WORKER_CORES=4`.
- **YARN.** `resourcemanager` (UI `:8088`, RPC `:8032`) и `nodemanager`
  (4096 МБ / 4 vCPU, очередь `default`). Образ `mrsalt3000/hadoop-lab-yarn:3.3.6-py3.9` —
  дистрибутив Hadoop 3.3.6 поверх Python 3.9/Java 11: в оригинальном образе Hadoop
  только python2.7, а PySpark-исполнителям нужен python3. Staging-каталог
  `hdfs:///tmp/spark-staging` (777) создаёт one-shot сервис `hdfs-init`.
- **Два master'а.** DAG `spark_hdfs_demo` идёт в standalone (`spark_default`),
  `spark_hdfs_demo_yarn` — в YARN через connection `spark_yarn`
  (`{"host":"yarn"}` без порта → hook передаёт ровно `--master yarn`).
- **Airflow → Spark.** `SparkSubmitOperator`. Провайдер 4.1.1 собирает master как
  `f"{conn.host}:{conn.port}"`, поэтому для standalone connection задан JSON-ом:
  `{"conn_type":"spark","host":"spark://spark-master","port":7077}`
  (`AIRFLOW_CONN_SPARK_DEFAULT`); для YARN — `{"host":"yarn"}` без порта
  (`AIRFLOW_CONN_SPARK_YARN`). Драйвер работает в контейнере Airflow (client mode),
  исполнители — на воркерах/в контейнерах YARN.
- **Общие файлы.** `./jobs` и `./data` смонтированы в Airflow и Spark по одинаковым
  путям `/opt/jobs` и `/opt/data`; `./hadoop/conf` — в `/opt/hadoop-conf`
  (`HADOOP_CONF_DIR`).
- **Загрузка в HDFS.** DAG использует WebHDFS (`curl` к `namenode:9870`): в образе
  Airflow нет docker CLI и `hdfs`. NameNode сам редиректит запись на DataNode.
- **Права.** Airflow работает от UID 50000 (`AIRFLOW_UID`), `airflow-init` под root
  делает `chown` на `logs/` и `plugins/`, а команды Airflow запускает через `gosu airflow`.
  Каталог HDFS `/data` создаётся с правами 777, чтобы драйвер (пользователь `airflow`)
  мог писать `/data/out`.

## Jupyter как edge-node

`jupyter` — отдельный контейнер, аналог корпоративного «сервера ноутбуков»:
JupyterLab и Spark-драйвер живут в нём (client mode), исполнители — на
`spark-worker`, данные — в HDFS. Кластер и оркестратор от Jupyter не зависят.

- образ `mrsalt3000/hadoop-lab-jupyter:3.3.4-py3.9` = Spark-клиент (Java 11, Spark 3.3.4,
  pyspark 3.3.4) + JupyterLab 3.6.8;
- вход: <http://localhost:8889/lab?token=lab> (8888 на хосте занят другим Jupyter);
- в ноутбуке: `master("spark://spark-master:7077")` (файл `01_...`) или `master("yarn")`
  (файл `02_...`), `spark.driver.host="jupyter"`, `spark.driver.bindAddress="0.0.0.0"` —
  без `driver.host` воркеры не смогут подключиться обратно к драйверу;
- HDFS: `hdfs://namenode:9000`, конфиг — из `HADOOP_CONF_DIR`;
- файлы: `./notebooks` → `/opt/notebooks`, `./jobs` (ro), `./data`, `./hadoop/conf`;
- Spark UI драйвера — <http://localhost:4040>;
- в ноутбуке доступен `hdfs` (обёртка над `FsShell` из jar-ов Spark):
  `!hdfs dfs -ls /`, `!hdfs dfs -ls /data/tasks`.
- запуск только Jupyter: `docker compose up -d jupyter` (Spark-образ должен быть собран).

Стенд целиком, включая Jupyter, поднимают и гасят те же ярлыки с рабочего стола:
`Hadoop Lab - Запуск.bat` / `Hadoop Lab - Остановка.bat`.

Проверка без браузера:

```bash
# standalone
docker compose exec jupyter jupyter nbconvert --execute --to notebook \
  --output /tmp/check.ipynb /opt/notebooks/01_wordcount_hdfs.ipynb
docker compose exec namenode hdfs dfs -ls /data/out_jupyter

# YARN
docker compose exec jupyter jupyter nbconvert --execute --to notebook \
  --output /tmp/check_yarn.ipynb /opt/notebooks/02_wordcount_hdfs_yarn.ipynb
docker compose exec namenode hdfs dfs -ls /data/out_yarn_jupyter
```

## Портал и задачник

Портал — <http://localhost:8090> (FastAPI + SQLite, образ
`mrsalt3000/hadoop-lab-portal:1.0`).
Страницы:

- **Обзор** — карточки Airflow, YARN, Jupyter, Spark и HDFS со статусами (портал
  опрашивает их изнутри docker-сети каждые 15 секунд) и ссылками;
- **Теория** — 7 страниц: архитектура стенда, основные элементы PySpark, путь выполнения Spark-запроса,
  HDFS-блоки и репликация, драйвер/executor/resource manager, best practices и
  словарь терминов. На страницах есть inline-SVG-схемы; из каждой задачи идут
  ссылки на подходящие разделы, кнопка «Назад» возвращает на задачу через `?from=`;
- **Задачник** — 14 задач по оптимизации PySpark, 8 по диагностике YARN и 6 по
  инцидентам Airflow, фильтры по теме/сложности/статусу, у каждой 2–3 подсказки;
  исторические запуски Airflow создаются без ожидания (см. `airflow-seed`);
- **Решебник** — все разборы с кодом и командами;
- **Таблицы** — схемы, пути Parquet и быстрый старт;
- **Сброс HDFS** — кнопка на странице «Таблицы»: удаляет пользовательские каталоги в
  `/data` и `/data/tasks`, но никогда не трогает 7 исходных таблиц. Если хотя бы одной
  таблицы нет, сброс отменяется (409); подтверждение — ввод `RESET`.

Прогресс хранится в SQLite в volume `portal-data` (`/data/portal.db`): отметка
«решено» на странице задачи, сброс — `curl -X POST http://localhost:8090/api/progress/reset`.
Контент задач и таблиц лежит в `portal/content.py`, теория и связи задач со
страницами — в `portal/theory.py`.

Правила проекта — в `AGENTS.md`: каждая задача обязана иметь явные ссылки на
подходящие страницы теории, обратная навигация идёт через `?from=`, а новые
теоретические разделы сопровождаются схемами и проверкой покрытия.

Учебные таблицы (Parquet в HDFS, создаются `jobs/create_lab_tables.py`):

| Таблица | Строк | Зачем |
|---|---|---|
| `users` | 1 000 000 | маленький справочник для broadcast |
| `products` | 60 000 | категории и цены |
| `orders` | 30 000 000, 3 партиции `dt` | join, pruning, агрегации |
| `events` | 60 000 000, 3 партиции `dt` | перекос: `user_id=1` — 60% строк |
| `events_small` | 60 000 000, 200 файлов | задача про small files |
| `yarn_apps` | 40 | ACCEPTED/FAILED/SUCCEEDED и diagnostics |
| `yarn_containers` | 200 | exit code 137/143, память, узел |

Регистрация в ноутбуке:

```python
for name in ["users", "products", "orders", "events", "events_small", "yarn_apps", "yarn_containers"]:
    spark.read.parquet(f"hdfs://namenode:9000/data/tasks/{name}").createOrReplaceTempView(name)
```

## Отклонения от ТЗ и риски

1. **`apache/hadoop:3` — плавающий тег.** Взят `apache/hadoop:3.3.6` (Hadoop 3.3.x).
   Официальный образ собран на CentOS 7 и содержит **JRE 8**. Требование «Java 11»
   относится к образам Spark/Airflow (там OpenJDK 11), HDFS 3.3.6 штатно работает на
   Java 8. Пересборка Hadoop-образа на Java 11 для учебного стенда не даёт выигрыша.
2. **Debian bullseye EOL + блокировки сети.** `deb.debian.org` уже отдаёт `404` на часть
   pool-файлов, а `apt.postgresql.org` для bullseye удалён. Spark-Dockerfile перебирает
   зеркала (Aliyun/archive/Yandex/Huawei) с ретраями и снимает `Check-Valid-Until`.
   В этой сети apt к Debian-зеркалам всё равно работал нестабильно, поэтому
   **Airflow-образ не устанавливает Java через apt**, а копирует OpenJDK 11 и Spark 3.3.4
   из уже собранного `mrsalt3000/hadoop-lab-spark:3.3.4-py3.9` (тот же Debian-пакет
   `openjdk-11-jre-headless` и тот же `spark-3.3.4-bin-hadoop3.tgz`, проверенный по sha512).
   Цена — жёсткий порядок сборки: сначала Spark-образ.
3. **Провайдер Spark.** Vendored `docker/airflow/constraints-3.9.txt` — копия
   `constraints-2.6.3/constraints-3.9.txt`; она фиксирует
   `apache-airflow-providers-apache-spark==4.1.1` и `pyspark==3.4.1`. Провайдер ставится
   с constraints и `--no-deps` (чтобы не качать 317 МБ pyspark 3.4.1), затем отдельным
   шагом ставится `pyspark==3.3.4` (это требует ТЗ). `pip check` проходит: у провайдера
   только зависимости `apache-airflow` и `pyspark`. Ветки 5.x/6.x не используются —
   им нужен Airflow ≥ 2.11.
4. **Зеркало Spark.** В этой сети `archive.apache.org` периодически недоступен, поэтому
   `SPARK_MIRROR` в `.env` указывает на `repo.huaweicloud.com` (тот же файл). Целостность
   проверяется по **закреплённой** sha512 из официального архива:
   `a3874e340a113e95898edfa145518648700f799ffe2d1ce5dde7743e88fdf5559d79d9bcb1698fdfa5296a63c1d0fc4c8e32a93529ed58cd5dcf0721502a1fc7`.
   Вернуть `archive.apache.org` можно, поменяв `SPARK_MIRROR`.
5. **Worker UI не публикуется на хост.** При `--scale spark-worker=N` все воркеры слушают
   `:8081` внутри своих контейнеров, один host-порт на всех не отобразить. UI доступен
   по ссылкам из Spark Master UI и изнутри:
   `docker compose exec spark-worker curl -s http://localhost:8081/ | head`.
6. **Патч-версии Python различаются** (3.9.23 в Spark-образе и 3.9.17 в Airflow, потому
   что база Airflow 2.6.3 старая). Обе — Python 3.9, требование выполнено.
7. **YARN-узел на кастомном образе.** Оригинальный `apache/hadoop:3.3.6` содержит только
   python2.7, а PySpark-исполнителям нужен python3. Поэтому `docker/yarn/Dockerfile`
   копирует дистрибутив Hadoop 3.3.6 в `mrsalt3000/hadoop-lab-spark:3.3.4-py3.9` (Python 3.9,
   Java 11). Native-библиотеки Hadoop собраны под CentOS 7 и на Debian не загружаются —
   Hadoop использует Java-реализации (в логах предупреждение `NativeCodeLoader`).
   ResourceManager, NodeManager и оба приложения проверены живым прогоном.
8. **Образы Airflow 2.6.3 / Spark 3.3.4 старые.** Это требование ТЗ; новые фичи
   Airflow 3.x / Spark 4.x недоступны.

## Остановка и очистка

```bash
docker compose down          # остановить; HDFS и Postgres сохраняются
docker compose down -v       # остановить и удалить volumes (HDFS + metadata DB)
```

После `down -v` следующий `up` заново форматирует NameNode и создаёт `admin/admin`.

## Диагностика

```bash
docker compose logs -f namenode datanode
docker compose logs -f airflow-scheduler airflow-webserver
docker compose logs airflow-init
docker compose exec namenode hdfs dfsadmin -safemode get
docker compose exec airflow-scheduler airflow dags list-import-errors
docker compose exec airflow-scheduler airflow tasks states-for-dag-run spark_hdfs_demo <run_id>
```

Если `airflow-init` упал на `airflow db init`, проще пересоздать metadata DB:
`docker compose down -v && docker compose up -d` (данные HDFS тоже удалятся).
