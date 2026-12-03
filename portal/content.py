"""Контент портала: продукты, таблицы, задачи, подсказки и решения."""

PRODUCTS = [
    {
        "id": "airflow",
        "name": "Airflow",
        "role": "Оркестратор",
        "description": "DAG spark_hdfs_demo и spark_hdfs_demo_yarn, логи задач, запуск по кнопке.",
        "url": "http://localhost:8080",
        "icon": "AF",
        "accent": "sky",
    },
    {
        "id": "yarn",
        "name": "YARN",
        "role": "ResourceManager",
        "description": "Очередь default, приложения Spark, контейнеры и диагностика.",
        "url": "http://localhost:8088",
        "icon": "YN",
        "accent": "amber",
    },
    {
        "id": "jupyter",
        "name": "JupyterLab",
        "role": "Edge node",
        "description": "Ноутбуки PySpark: standalone и YARN, доступ к HDFS и таблицам задач.",
        "url": "http://localhost:8889/lab?token=lab",
        "icon": "JP",
        "accent": "violet",
    },
    {
        "id": "spark",
        "name": "Spark Master",
        "role": "Standalone",
        "description": "Master UI, воркеры, приложения и executor-ы standalone-кластера.",
        "url": "http://localhost:8081",
        "icon": "SP",
        "accent": "emerald",
    },
    {
        "id": "hdfs",
        "name": "HDFS",
        "role": "Хранилище",
        "description": "NameNode UI, DataNode, каталог /data и учебные таблицы.",
        "url": "http://localhost:9870",
        "icon": "HF",
        "accent": "rose",
    },
]

TABLES = [
    {
        "name": "users",
        "rows": "1 000 000",
        "path": "hdfs://namenode:9000/data/tasks/users",
        "purpose": "Справочник пользователей: маленькая таблица для broadcast join.",
        "columns": [
            ("user_id", "int", "идентификатор"),
            ("segment", "string", "new / regular / vip"),
            ("country", "string", "страна"),
            ("created_at", "string", "дата регистрации"),
        ],
    },
    {
        "name": "products",
        "rows": "20 000",
        "path": "hdfs://namenode:9000/data/tasks/products",
        "purpose": "Справочник товаров: цена и категория.",
        "columns": [
            ("product_id", "int", "идентификатор"),
            ("category", "string", "books / electronics / food / sport / home"),
            ("price", "double", "цена"),
        ],
    },
    {
        "name": "orders",
        "rows": "10 000 000, 3 партиции dt",
        "path": "hdfs://namenode:9000/data/tasks/orders",
        "purpose": "Заказы, партиционированные по дате; основа join-задач.",
        "columns": [
            ("order_id", "bigint", "идентификатор заказа"),
            ("user_id", "int", "пользователь"),
            ("product_id", "int", "товар"),
            ("qty", "int", "количество"),
            ("price", "double", "цена за единицу"),
            ("discount", "double", "скидка 0–0.15"),
            ("ts", "string", "время заказа"),
            ("region", "string", "регион"),
            ("dt", "string", "партиция: 2024-01-01..03"),
        ],
    },
    {
        "name": "events",
        "rows": "20 000 000, 3 партиции dt",
        "path": "hdfs://namenode:9000/data/tasks/events",
        "purpose": "События; 60% строк у user_id=1 — перекос для skew-задач.",
        "columns": [
            ("event_id", "bigint", "идентификатор события"),
            ("user_id", "int", "пользователь (1 — горячий ключ)"),
            ("event_type", "string", "view / cart / purchase"),
            ("ts", "string", "время"),
            ("dt", "string", "партиция"),
        ],
    },
    {
        "name": "events_small",
        "rows": "20 000 000, 200 файлов",
        "path": "hdfs://namenode:9000/data/tasks/events_small",
        "purpose": "Те же события, разложенные в 200 мелких файлов — задача про small files.",
        "columns": [
            ("event_id", "bigint", "идентификатор события"),
            ("user_id", "int", "пользователь"),
            ("event_type", "string", "тип события"),
            ("ts", "string", "время"),
            ("dt", "string", "дата"),
        ],
    },
    {
        "name": "yarn_apps",
        "rows": "40",
        "path": "hdfs://namenode:9000/data/tasks/yarn_apps",
        "purpose": "Синтетические YARN-приложения: ACCEPTED, FAILED, KILLED, SUCCEEDED.",
        "columns": [
            ("app_id", "string", "application_..."),
            ("name", "string", "имя приложения"),
            ("user", "string", "пользователь"),
            ("queue", "string", "очередь"),
            ("state", "string", "ACCEPTED / FINISHED"),
            ("final_state", "string", "SUCCEEDED / FAILED"),
            ("started", "string", "старт"),
            ("finished", "string", "финиш"),
            ("memory_mb", "int", "запрошенная память"),
            ("vcores", "int", "vcore"),
            ("diagnostics", "string", "текст ошибки/ожидания"),
        ],
    },
    {
        "name": "yarn_containers",
        "rows": "200",
        "path": "hdfs://namenode:9000/data/tasks/yarn_containers",
        "purpose": "Контейнеры приложений: exit code, память, узел, диагностика.",
        "columns": [
            ("container_id", "string", "container_e01_..."),
            ("app_id", "string", "приложение"),
            ("node", "string", "nodemanager:8042"),
            ("memory_mb", "int", "память контейнера"),
            ("vcores", "int", "vcore"),
            ("state", "string", "NEW / COMPLETE"),
            ("exit_code", "int", "0 / 137 / 143"),
            ("diagnostics", "string", "причина завершения"),
        ],
    },
]


def _task(
    task_id: str,
    topic: str,
    difficulty: str,
    title: str,
    summary: str,
    tables: list[str],
    condition: str,
    hints: list[str],
    solution: str,
) -> dict:
    return {
        "id": task_id,
        "topic": topic,
        "difficulty": difficulty,
        "title": title,
        "summary": summary,
        "theory": THEORY.get(task_id, ""),
        "tables": tables,
        "condition": condition,
        "hints": hints,
        "solution": solution,
    }


THEORY = {
    "py-skew-join": """
<p><b>Что это.</b> Перекос (skew) — когда один ключ, например <code>user_id=1</code>, даёт большинство строк. Join по такому ключу сваливает почти весь объём в одну задачу.</p>
<p><b>Зачем.</b> Остальные задачи заканчиваются быстро, а стадия ждёт одну тяжёлую; добавление ресурсов почти не помогает.</p>
<p><b>Польза.</b> AQE разбивает крупные партиции, salting — более грубо, но надёжно делит горячий ключ на N подгрупп.</p>
<p><b>Когда.</b> Если в Spark UI <code>max task time</code> в разы больше медианы, а в <code>groupBy(key).count()</code> один ключ доминирует.</p>
<p><b>По умолчанию.</b> <code>spark.sql.adaptive.enabled</code> и <code>skewJoin.enabled</code> уже <code>true</code>; salting — ручной приём, когда AQE не вытягивает.</p>
""",
    "py-small-files": """
<p><b>Что это.</b> Много файлов размером меньше блока HDFS: в стенде 200 файлов на 20 000 000 строк.</p>
<p><b>Зачем.</b> Каждый файл — отдельная задача чтения и открытие HDFS; метаданные и планирование начинают стоить больше самих данных.</p>
<p><b>Польза.</b> Compaction до нескольких крупных файлов уменьшает число задач и ускоряет чтение.</p>
<p><b>Когда.</b> Таблица собрана из сотен мелких файлов или пишется много партиций.</p>
<p><b>По умолчанию.</b> Само не происходит: <code>repartition</code>/<code>coalesce</code> или отдельная compaction-джоба.</p>
""",
    "py-broadcast-join": """
<p><b>Что это.</b> Broadcast join копирует маленькую таблицу на каждый executor и убирает shuffle большой таблицы.</p>
<p><b>Зачем.</b> Sort-merge join перемешивает обе стороны; для 1 000 000 users это лишняя работа.</p>
<p><b>Польза.</b> Меньше shuffle, быстрее join; цена — память на копию.</p>
<p><b>Когда.</b> Таблица заведомо влезает в память (обычно до 10 МБ); явный <code>broadcast()</code> — если статистика врёт или порог не сработал.</p>
<p><b>По умолчанию.</b> <code>autoBroadcastJoinThreshold</code> = 10 МБ, Spark выбирает сам; принудительный broadcast может привести к OOM.</p>
""",
    "py-partition-pruning": """
<p><b>Что это.</b> Партиционирование раскладывает данные по каталогам (<code>dt=...</code>), pruning читает только нужные каталоги.</p>
<p><b>Зачем.</b> Без pruning запрос по одному дню читает все дни.</p>
<p><b>Польза.</b> Меньше I/O и задач; на больших таблицах — кратная экономия.</p>
<p><b>Когда.</b> Фильтр по колонке партиции, без функций над ней.</p>
<p><b>По умолчанию.</b> Работает автоматически, если фильтр по <code>dt</code>; <code>to_date(ts)</code> ломает pruning.</p>
""",
    "py-column-pruning": """
<p><b>Что это.</b> Parquet хранит колонки отдельно; column pruning читает только выбранные.</p>
<p><b>Зачем.</b> Тянуть все колонки — лишние байты и память.</p>
<p><b>Польза.</b> Меньше I/O, особенно на широких таблицах.</p>
<p><b>Когда.</b> Всегда выбирайте нужные колонки до join/агрегации.</p>
<p><b>По умолчанию.</b> Catalyst отсекает неиспользуемые колонки сам, если они не нужны плану; <code>select("*")</code> и RDD-путь тянут больше.</p>
""",
    "py-udf-native": """
<p><b>Что это.</b> Python UDF выполняет функцию в Python-процессе, а не в JVM.</p>
<p><b>Зачем.</b> Catalyst не видит внутрь UDF и не может оптимизировать; каждая строка сериализуется.</p>
<p><b>Польза.</b> Встроенные <code>upper/trim/regexp</code> работают в JVM и участвуют в codegen.</p>
<p><b>Когда.</b> Если операцию можно выразить функциями <code>pyspark.sql.functions</code>.</p>
<p><b>По умолчанию.</b> UDF никогда не оптимизируется; это ручная замена.</p>
""",
    "py-cache-reuse": """
<p><b>Что это.</b> <code>cache()</code>/<code>persist()</code> сохраняет результат DataFrame в памяти/на диске executor-ов.</p>
<p><b>Зачем.</b> Повторные actions без cache заново читают HDFS и пересчитывают план.</p>
<p><b>Польза.</b> Второй и последующие проходы быстрее.</p>
<p><b>Когда.</b> DataFrame используется 2+ раза; данных хватает в памяти.</p>
<p><b>По умолчанию.</b> Выключено; первый action материализует cache, <code>unpersist()</code> освобождает.</p>
""",
    "py-aqe-coalesce": """
<p><b>Что это.</b> AQE перестраивает план после shuffle и склеивает мелкие партиции.</p>
<p><b>Зачем.</b> При <code>shuffle.partitions=200</code> на маленький результат появляются сотни почти пустых задач.</p>
<p><b>Польза.</b> Меньше задач и overhead планировщика.</p>
<p><b>Когда.</b> Много мелких партиций после shuffle; размер данных меняется от запуска к запуску.</p>
<p><b>По умолчанию.</b> <code>adaptive.enabled</code> и <code>coalescePartitions.enabled</code> уже <code>true</code>; выключать нужно только для baseline.</p>
""",
    "py-join-order": """
<p><b>Что это.</b> Pre-aggregation — свернуть большую таблицу до join, а не после.</p>
<p><b>Зачем.</b> В shuffle уходит меньше строк; join получает уже сжатый вход.</p>
<p><b>Польза.</b> Меньше сеть, память и время стадии.</p>
<p><b>Когда.</b> После join всё равно нужна агрегация, а ключей в разы меньше строк.</p>
<p><b>По умолчанию.</b> Само не делается: CBO и join reorder в Spark 3.3 выключены, шаг ручной.</p>
""",
    "py-repartition-coalesce": """
<p><b>Что это.</b> <code>coalesce</code> уменьшает число партиций без shuffle, <code>repartition</code> — с shuffle; <code>spark.sql.shuffle.partitions</code> задаёт число партиций после groupBy/join.</p>
<p><b>Зачем.</b> Управлять числом файлов, равномерностью и параллелизмом shuffle.</p>
<p><b>Польза.</b> Coalesce дешевле; repartition даёт ровные файлы; меньше shuffle-партиций — меньше пустых задач.</p>
<p><b>Когда.</b> Перед записью, после сильного фильтра или при мелких партициях после shuffle.</p>
<p><b>По умолчанию.</b> <code>shuffle.partitions</code> = 200, AQE coalesce уже <code>true</code>; <code>repartition</code>/<code>coalesce</code> — ручной выбор.</p>
""",
    "py-parquet-vs-orc": """
<p><b>Что это.</b> Parquet и ORC — колоночные форматы хранения: данные лежат по колонкам, а не по строкам.</p>
<p><b>Зачем.</b> Читать только нужные колонки, хранить типы и статистику, сжимать данные; Spark и Hive умеют читать оба.</p>
<p><b>Польза.</b> Меньше I/O и лучший compression; на одних и тех же данных размер и скорость чтения различаются.</p>
<p><b>Когда.</b> Parquet — дефолт Spark и экосистемы Delta/Iceberg; ORC — если стек Hive или нужен меньший файл/другая компрессия. Выбор подтверждают замером на своих данных.</p>
<p><b>По умолчанию.</b> Spark пишет Parquet (<code>snappy</code>); ORC — только явным <code>.orc()</code>; автоматической конвертации между форматами нет.</p>
""",
    "py-collect-antipattern": """
<p><b>Что это.</b> <code>collect()</code> стягивает все строки в JVM драйвера.</p>
<p><b>Зачем.</b> Иногда нужно посмотреть/обработать результат локально.</p>
<p><b>Польза.</b> Для маленького результата — ок; для большой таблицы — риск OOM.</p>
<p><b>Когда.</b> Только <code>take(n)</code>/<code>show(n)</code> или агрегат; не для 20 000 000 строк.</p>
<p><b>По умолчанию.</b> Никакой защиты нет: collect всегда тянет всё.</p>
""",
    "py-groupby-skew": """
<p><b>Что это.</b> Перекос ключей в <code>groupBy</code>: один ключ даёт большинство строк.</p>
<p><b>Зачем.</b> Одна задача обрабатывает hot key, остальные простаивают.</p>
<p><b>Польза.</b> Соль разбивает ключ на N подгрупп, вторая ступень суммирует.</p>
<p><b>Когда.</b> <code>max task time</code> сильно больше медианы в стадии агрегации.</p>
<p><b>По умолчанию.</b> AQE skew join помогает join, но не <code>groupBy</code>; salting — вручную.</p>
""",
    "py-session-config": """
<p><b>Что это.</b> Конфиги Spark-сессии: сколько executor-ов, по сколько ядер и памяти, сколько shuffle-партиций.</p>
<p><b>Зачем.</b> Один и тот же код на 2×1 ГБ и 1×2 ГБ работает по-разному: больше executor-ов — параллелизм, больше памяти — меньше spill.</p>
<p><b>Польза.</b> Под задачу выбирается баланс CPU/памяти; видно, когда воркер не может выделить запрошенное.</p>
<p><b>Когда.</b> Перед запуском тяжёлого job; после изменения размера данных.</p>
<p><b>По умолчанию.</b> <code>spark.executor.memory/cores/instances</code> — статические, только при создании SparkSession/spark-submit; <code>spark.sql.shuffle.partitions</code> и AQE — runtime, меняются через <code>spark.conf.set</code>. Воркер стенда — 4 ядра/4 ГБ; executor просит memory + overhead, поэтому 4×1 ГБ не влезут.</p>
""",
    "yarn-app-accepted": """
<p><b>Что это.</b> ACCEPTED — RM принял приложение, но AM-контейнер ещё не выделен.</p>
<p><b>Зачем.</b> YARN ждёт ресурсы; это не падение, а очередь.</p>
<p><b>Польза.</b> Понимание, что чинить: лимит очереди, запрос памяти или AM-percent.</p>
<p><b>Когда.</b> Запрос больше <code>maximum-allocation-mb</code> или очередь заполнена.</p>
<p><b>По умолчанию.</b> CapacityScheduler, очередь <code>default</code>; лимиты в <code>yarn-site.xml</code>/<code>capacity-scheduler.xml</code>.</p>
""",
    "yarn-memory-killed": """
<p><b>Что это.</b> Exit code 137 = SIGKILL, чаще всего YARN убил контейнер по памяти.</p>
<p><b>Зачем.</b> JVM+Python вышли за physical limit контейнера.</p>
<p><b>Польза.</b> Понять, что проблема в памяти, а не в коде/данных.</p>
<p><b>Когда.</b> <code>executor.memory + memoryOverhead</code> больше выделенного контейнера.</p>
<p><b>По умолчанию.</b> Проверка памяти включена; в стенде pmem-check выключен, но диагностика та же.</p>
""",
    "yarn-am-exit-1": """
<p><b>Что это.</b> ApplicationMaster — контейнер, который запускает драйвер и просит ресурсы.</p>
<p><b>Зачем.</b> Если AM упал, приложение не стартует, даже если данные и код целы.</p>
<p><b>Польза.</b> Логи AM показывают причину: конфиг, classpath, права.</p>
<p><b>Когда.</b> <code>HADOOP_CONF_DIR</code> не проброшен или не найден <code>yarn-site.xml</code>.</p>
<p><b>По умолчанию.</b> AM запускает YARN; клиент должен передать конфиг и env.</p>
""",
    "yarn-staging-permission": """
<p><b>Что это.</b> Spark загружает jars и файлы приложения в HDFS staging-каталог.</p>
<p><b>Зачем.</b> Executors должны получить код и зависимости.</p>
<p><b>Польза.</b> Понять <code>Permission denied</code> до запуска задач.</p>
<p><b>Когда.</b> Каталог принадлежит другому пользователю или недоступен на запись.</p>
<p><b>По умолчанию.</b> Staging в <code>/user/&lt;user&gt;</code> или <code>spark.yarn.stagingDir</code>; права проверяются от имени запускающего.</p>
""",
    "yarn-node-unhealthy": """
<p><b>Что это.</b> NodeManager проверяет диски/память и может пометить узел UNHEALTHY.</p>
<p><b>Зачем.</b> RM перестаёт давать на нём контейнеры; приложение ждёт ресурсы.</p>
<p><b>Польза.</b> Логи NM показывают, что именно не так: место, local-dirs, процесс.</p>
<p><b>Когда.</b> Мало свободного места или ошибка health-checker.</p>
<p><b>По умолчанию.</b> Проверка включена; порог задаётся <code>disk-health-checker</code>.</p>
""",
    "yarn-executor-lost": """
<p><b>Что это.</b> Executor потерян: контейнер умер или узел перестал отвечать.</p>
<p><b>Зачем.</b> Spark пересчитывает задачи, но время растёт; нужно понять причину.</p>
<p><b>Польза.</b> Различие <code>Node lost</code> (инфраструктура) и <code>ExecutorLostFailure</code> (контейнер/память).</p>
<p><b>Когда.</b> OOM, network, падение NM.</p>
<p><b>По умолчанию.</b> Spark ретраит задачи; диагностика — по NM logs и <code>yarn_containers</code>.</p>
""",
    "yarn-queue-full": """
<p><b>Что это.</b> CapacityScheduler делит ресурсы очереди между приложениями.</p>
<p><b>Зачем.</b> Новые AM не стартуют, пока в очереди нет ресурсов.</p>
<p><b>Польза.</b> Настроить capacity/maximum-capacity и AM-percent.</p>
<p><b>Когда.</b> Очередь 100% или исчерпан лимит AM-контейнеров.</p>
<p><b>По умолчанию.</b> Очередь <code>default</code>; лимиты в <code>capacity-scheduler.xml</code>.</p>
""",
    "yarn-wrong-master": """
<p><b>Что это.</b> <code>--master</code> выбирает resource manager: standalone, YARN или local.</p>
<p><b>Зачем.</b> Приложение, отправленное в standalone, не появится в YARN.</p>
<p><b>Польза.</b> Искать приложение в правильном UI и не ждать его в чужом.</p>
<p><b>Когда.</b> В команде остался <code>spark://...</code>, а кластер YARN.</p>
<p><b>По умолчанию.</b> Master надо задавать явно; в Airflow connection <code>spark_yarn</code> с host <code>yarn</code>.</p>
""",
}


TASKS = [
    _task(
        "py-skew-join",
        "pyspark",
        "medium",
        "Перекос в join: AQE уже включён",
        "AQE skew join включён по умолчанию — проверьте, помогает ли он, и добавьте salting, если нет.",
        ["events", "orders"],
        """<p>Соедините <code>events</code> и <code>orders</code> по <code>user_id</code>, посчитайте выручку по регионам. В <code>events</code> 60% строк — <code>user_id=1</code>.</p>
<p>Важно: в Spark 3.3 <code>spark.sql.adaptive.enabled</code> и <code>spark.sql.adaptive.skewJoin.enabled</code> уже <b>true</b>. Поэтому «включить AQE» — не решение. Нужно:</p>
<ol>
<li>убедиться, что AQE действительно включён и план адаптивный;</li>
<li>замерить запрос с AQE и без него;</li>
<li>если перекос остаётся — засолить горячий ключ и замерить снова.</li>
</ol>
<p>Для эксперимента берём <b>10% events</b>: полный join 20 млн событий × 10 заказов на пользователя дал бы ~120 млн пар и просто упёрся бы в ресурсы воркера.</p>
<pre><code class="language-python">events = spark.read.parquet("hdfs://namenode:9000/data/tasks/events").sample(0.1, seed=42)
orders = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders")

events.groupBy("user_id").count().orderBy("count", ascending=False).show(5)</code></pre>""",
        [
            "Проверьте defaults: <code>spark.conf.get(\"spark.sql.adaptive.enabled\")</code> и <code>skewJoin.enabled</code> — оба <code>true</code>.",
            "Выключите AQE (<code>\"false\"</code>), замерьте, включите обратно — это baseline без адаптации.",
            "Salting: добавьте <code>salt</code> к events и размножьте orders через <code>F.explode(F.array([...]))</code>; join идёт по <code>user_id, salt</code>.",
        ],
        """<p><b>Методика.</b> Считаем один и тот же агрегат три раза и берём минимум: первый запуск включает JIT и загрузку данных.</p>
<pre><code class="language-python">import time
from pyspark.sql import functions as F

def timed(label, action, repeat=3):
    samples = []
    for _ in range(repeat):
        start = time.perf_counter()
        action()
        samples.append(time.perf_counter() - start)
    print(f"{label}: min={min(samples):.2f}s, runs={[round(x, 2) for x in samples]}")

events = spark.read.parquet("hdfs://namenode:9000/data/tasks/events").sample(0.1, seed=42)
orders = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders")
orders_sample = orders.sample(0.1, seed=42)

def run():
    return (events.join(orders, "user_id")
                  .groupBy("region").sum("qty").count())

print("AQE:", spark.conf.get("spark.sql.adaptive.enabled"),
      "skewJoin:", spark.conf.get("spark.sql.adaptive.skewJoin.enabled"))

spark.conf.set("spark.sql.adaptive.enabled", "false")
timed("AQE off (SortMergeJoin)", run)

spark.conf.set("spark.sql.adaptive.enabled", "true")
timed("AQE on (skew join)", run)
events.join(orders, "user_id").explain("formatted")   # AdaptiveSparkPlan</code></pre>
<p><b>Salting, если AQE не вытянул.</b> Горячий ключ разбивается на 8 подгрупп. Для примера orders тоже сэмплируем 10%: иначе <code>10 млн × 8</code> размножения не влезут в воркер.</p>
<pre><code class="language-python">SALT = 8

def run_salted():
    e = events.withColumn("salt", (F.rand() * SALT).cast("int"))
    o = orders_sample.withColumn("salt", F.explode(F.array([F.lit(i) for i in range(SALT)])))
    return (e.join(o, ["user_id", "salt"])
             .groupBy("region").sum("qty").count())

timed("AQE + salting", run_salted)</code></pre>
<p><b>Что смотреть.</b> В Spark UI откройте стадию join: до salting одна задача обрабатывает ~1 200 000 строк, остальные — десятки. После salting max/median task time выравниваются. На 2 000 000 строк (10% events) разница в секундах может быть в пределах шума — важнее распределение задач и shuffle read, а не одно число.</p>""",
    ),
    _task(
        "py-small-files",
        "pyspark",
        "medium",
        "200 мелких файлов → крупные",
        "events_small разбит на 200 файлов; сравните чтение до и после compaction.",
        ["events_small"],
        """<p>Таблица <code>events_small</code> записана 200 файлами. Посчитайте файлы, замерьте агрегацию по 200 файлам, затем перезапишите данные ~8 файлами и замерьте тот же запрос снова.</p>
<pre><code class="language-python">df = spark.read.parquet("hdfs://namenode:9000/data/tasks/events_small")
df.groupBy("event_type").count().collect()</code></pre>
<p>Сравните <code>repartition(8)</code> и <code>coalesce(8)</code>: чем отличаются план, shuffle и итоговые файлы?</p>""",
        [
            "Количество файлов: <code>!hdfs dfs -ls /data/tasks/events_small | grep -c part-</code> (должно быть 200).",
            "<code>coalesce</code> — narrow transformation без полного shuffle; <code>repartition</code> — shuffle, но равномернее.",
            "Замеряйте именно чтение нового каталога, а не запись: <code>timed(...)</code> вокруг <code>groupBy(...).count()</code>.",
        ],
        """<pre><code class="language-python">import time

def timed(label, action, repeat=3):
    samples = []
    for _ in range(repeat):
        start = time.perf_counter()
        action()
        samples.append(time.perf_counter() - start)
    print(f"{label}: min={min(samples):.2f}s, runs={[round(x, 2) for x in samples]}")

src = spark.read.parquet("hdfs://namenode:9000/data/tasks/events_small")
timed("200 files", lambda: src.groupBy("event_type").count().collect())

# compaction
src.repartition(8).write.mode("overwrite").parquet(
    "hdfs://namenode:9000/data/tasks/events_compact"
)

compact = spark.read.parquet("hdfs://namenode:9000/data/tasks/events_compact")
timed("8 files", lambda: compact.groupBy("event_type").count().collect())</code></pre>
<p>Проверка файлов:</p>
<pre><code class="language-bash">!hdfs dfs -ls /data/tasks/events_small | grep -c part-
!hdfs dfs -ls /data/tasks/events_compact | grep -c part-</code></pre>
<p><b>Почему:</b> 200 файлов — это 200 задач на чтение и лишние open/seek в HDFS; 8 файлов планируются быстрее. <code>coalesce</code> дешевле (без shuffle), но может оставить перекос; <code>repartition</code> дороже, зато ровнее. На 20 000 000 строк разница уже заметна, но число задач и метаданных уменьшается в 25 раз.</p>""",
    ),
    _task(
        "py-broadcast-join",
        "pyspark",
        "basic",
        "Broadcast join: автоматический и принудительный",
        "users — 1 000 000 строк, Spark уже broadcast-ит её сам; проверьте это и сравните с выключенным auto-broadcast.",
        ["orders", "users"],
        """<p>Соедините <code>orders</code> (10 000 000) с <code>users</code> (1 000 000). Сначала <b>не</b> добавляйте <code>broadcast()</code> и посмотрите план: Spark должен сам выбрать <code>BroadcastHashJoin</code>, потому что <code>users</code> меньше порога <code>spark.sql.autoBroadcastJoinThreshold</code> (10 МБ).</p>
<p>Затем:</p>
<ol>
<li>выключите auto-broadcast (<code>-1</code>) и убедитесь, что план стал <code>SortMergeJoin</code>;</li>
<li>верните auto-broadcast и сравните с явным <code>broadcast(users)</code>;</li>
<li>сформулируйте, когда явный broadcast оправдан, а когда опасен.</li>
</ol>
<pre><code class="language-python">orders.join(users, "user_id").groupBy("segment").count().show()</code></pre>""",
        [
            "Порог: <code>spark.conf.get(\"spark.sql.autoBroadcastJoinThreshold\")</code> → <code>10485760b</code>.",
            "В <code>explain(\"formatted\")</code> ищите <code>BroadcastHashJoin</code> и <code>BroadcastExchange</code>.",
            "Отключить auto-broadcast: <code>spark.conf.set(\"spark.sql.autoBroadcastJoinThreshold\", -1)</code>, затем сравнить с <code>broadcast(users)</code>.",
        ],
        """<p>Автоматический broadcast (ничего добавлять не нужно):</p>
<pre><code class="language-python">plan = orders.join(users, "user_id")
plan.explain("formatted")          # BroadcastHashJoin
print(spark.conf.get("spark.sql.autoBroadcastJoinThreshold"))  # 10485760b</code></pre>
<p><b>Эксперимент: замер с broadcast и без него.</b> Один и тот же join, меняется только настройка; explicit broadcast проверяем при выключенном auto.</p>
<pre><code class="language-python">import time
from pyspark.sql.functions import broadcast

def timed(label, action, repeat=3):
    samples = []
    for _ in range(repeat):
        start = time.perf_counter()
        action()
        samples.append(time.perf_counter() - start)
    print(f"{label}: min={min(samples):.2f}s, runs={[round(x, 2) for x in samples]}")

def run():
    return orders.join(users, "user_id").count()

try:
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10 * 1024 * 1024)
    timed("auto broadcast (BroadcastHashJoin)", run)

    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
    timed("auto off (SortMergeJoin)", run)

    timed("auto off + broadcast(users)", lambda: orders.join(broadcast(users), "user_id").count())
finally:
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10 * 1024 * 1024)</code></pre>
<p><b>Что смотреть.</b> В плане <code>BroadcastHashJoin</code> + <code>BroadcastExchange</code> против <code>SortMergeJoin</code> + <code>Exchange</code>. На 10 000 000 строк разница уже заметна (несколько секунд); надёжнее смотреть на shuffle read/write в Spark UI и на повторяемость min из трёх прогонов.</p>
<p><b>Почему:</b> для <code>users</code> в 1 000 000 строк явный <code>broadcast()</code> избыточен — Spark и так это делает по размеру. Явный broadcast нужен, когда статистики нет/она устарела или таблица чуть больше порога, но заведомо влезает в память. Опасен он тем, что копия таблицы уходит на каждый executor: при переоценке размера это OOM и падение задач, а не ускорение.</p>""",
    ),
    _task(
        "py-partition-pruning",
        "pyspark",
        "basic",
        "Partition pruning: Spark делает сам, если фильтр по dt",
        "Проверьте, что фильтр по партиции читает один каталог, и сравните с полным сканом.",
        ["orders"],
        """<p>Pruning делает сам Catalyst/Parquet — задача в том, чтобы написать фильтр по партиционной колонке и доказать, что читается одна партиция вместо трёх.</p>
<p>Сравните два запроса: полный скан и фильтр <code>dt = '2024-01-02'</code>. Для честного замера используйте агрегацию <code>sum(qty)</code>, а не <code>count()</code>: <code>count()</code> может обойтись метаданными.</p>
<pre><code class="language-python">orders = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders")
orders.agg(F.sum("qty")).first()
orders.where("dt = '2024-01-02'").agg(F.sum("qty")).first()</code></pre>""",
        [
            "Смотрите <code>PartitionFilters</code> в <code>explain(True)</code>.",
            "Фильтр должен быть по <code>dt</code>, а не по <code>to_date(ts)</code> — функция от partition-колонки ломает pruning.",
            "В <code>FileScan</code> должен остаться один путь <code>dt=2024-01-02</code>.",
        ],
        """<pre><code class="language-python">import time
from pyspark.sql import functions as F

def timed(label, action, repeat=3):
    samples = []
    for _ in range(repeat):
        start = time.perf_counter()
        action()
        samples.append(time.perf_counter() - start)
    print(f"{label}: min={min(samples):.2f}s, runs={[round(x, 2) for x in samples]}")

orders = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders")

timed("full scan", lambda: orders.agg(F.sum("qty")).first())

pruned = orders.where("dt = '2024-01-02'")
timed("dt=2024-01-02", lambda: pruned.agg(F.sum("qty")).first())
pruned.explain(True)          # PartitionFilters: [dt = 2024-01-02]

# inputFiles() здесь не поможет: он возвращает все файлы отношения,
# pruning виден в плане и в HDFS.
!hdfs dfs -count /data/tasks/orders
!hdfs dfs -count /data/tasks/orders/dt=2024-01-02</code></pre>
<p><b>Что смотреть.</b> В плане <code>PartitionFilters</code> и один путь в <code>FileScan</code>; в HDFS — 3 партиции против одной. В Spark UI — число прочитанных файлов/байт: с фильтром по <code>dt</code> читается одна из трёх партиций.</p>
<p><b>Почему время может не улучшиться.</b> На 10 000 000 строк (сотни мегабайт) 0.4–0.8 с — это шум: запуск задач и codegen стоят дороже, чем чтение двух лишних партиций. В отдельном прогоне <code>pruned</code> может оказаться даже медленнее. Pruning — про объём чтения, а не про wall-clock на крошечных данных.</p>
<p><b>Как мерить честно.</b> Нужен объём (миллионы строк / гигабайты), warm-up и 10 повторов с медианой; или смотреть <code>bytes read</code>/<code>files open</code> в Spark UI. На учебных данных надёжный признак — план и число файлов, а не секунды.</p>
<p><b>Почему:</b> партиционирование по <code>dt</code> даёт pruning только при фильтре по самой колонке <code>dt</code>. <code>to_date(ts)</code> — уже вычисление над строкой, Spark не может отбросить каталоги и читает все партиции.</p>""",
    ),
    _task(
        "py-column-pruning",
        "pyspark",
        "basic",
        "Column pruning: Parquet читает только выбранные колонки",
        "Parquet колоночный; сравните чтение всех колонок и четырёх нужных.",
        ["orders"],
        """<p>Parquet читает только те column chunks, которые нужны плану, но это работает лишь когда вы действительно выбираете нужные колонки.</p>
<p>Сравните чтение всех колонок и набора <code>region, qty, price, discount</code>. Для замера используйте <code>rdd.count()</code>: DataFrame <code>count()</code> может обойтись метаданными и не покажет разницу.</p>""",
        [
            "Сначала <code>select</code>, потом <code>groupBy</code> и join.",
            "В <code>explain(\"formatted\")</code> смотрите <code>ReadSchema</code>.",
            "Parquet хранит колонки отдельно: лишние колонки — лишние байты и память.",
        ],
        """<pre><code class="language-python">import time

def timed(label, action, repeat=3):
    samples = []
    for _ in range(repeat):
        start = time.perf_counter()
        action()
        samples.append(time.perf_counter() - start)
    print(f"{label}: min={min(samples):.2f}s, runs={[round(x, 2) for x in samples]}")

orders = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders")

timed("all columns", lambda: orders.select("*").rdd.count())

few = orders.select("region", "qty", "price", "discount")
timed("4 columns", lambda: few.rdd.count())
few.explain("formatted")      # ReadSchema: region, qty, price, discount</code></pre>
<p><b>Что смотреть.</b> В <code>ReadSchema</code> только четыре колонки; в Spark UI — bytes read. На широкой таблице с десятками колонок экономия кратная, на девяти колонках она скромнее.</p>
<p><b>Почему:</b> column pruning делает Parquet reader по схеме, которую запросил Catalyst. Если тянуть <code>select("*")</code> и потом считать только <code>qty</code>, лишние колонки могут отсечься оптимизатором — но в RDD-пути и при передаче широких строк они читаются. Поэтому <code>select</code> нужных колонок — дешёвая привычка, а не «магия Spark».</p>""",
    ),
    _task(
        "py-udf-native",
        "pyspark",
        "medium",
        "Python UDF → встроенные функции",
        "UDF мешает Catalyst; замените его на upper/trim/regexp.",
        ["orders"],
        """<p>В коде есть Python UDF, который нормализует регион: <code>region.strip().upper()</code>. Перепишите без UDF и сравните план.</p>
<pre><code class="language-python">from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

norm = udf(lambda x: x.strip().upper() if x else None, StringType())
orders.select(norm("region").alias("region")).distinct().show()</code></pre>""",
        [
            "Для этой операции хватает <code>F.upper(F.trim(...))</code>.",
            "UDF выполняется в Python-процессе и не оптимизируется Catalyst/WholeStageCodegen.",
            "Проверьте план: с UDF появится <code>BatchEvalPython</code>.",
        ],
        """<pre><code class="language-python">import time
from pyspark.sql import functions as F
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

def timed(label, action, repeat=3):
    samples = []
    for _ in range(repeat):
        start = time.perf_counter()
        action()
        samples.append(time.perf_counter() - start)
    print(f"{label}: min={min(samples):.2f}s, runs={[round(x, 2) for x in samples]}")

orders = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders")
norm = udf(lambda x: x.strip().upper() if x else None, StringType())

def with_udf():
    return orders.select(norm("region").alias("region")).distinct().count()

def with_native():
    return orders.select(F.upper(F.trim("region")).alias("region")).distinct().count()

timed("python UDF", with_udf)
timed("native functions", with_native)

orders.select(norm("region").alias("region")).explain("formatted")     # BatchEvalPython
orders.select(F.upper(F.trim("region")).alias("region")).explain("formatted")</code></pre>
<p><b>Что смотреть.</b> С UDF в плане есть <code>BatchEvalPython</code>; с <code>upper/trim</code> — только Catalyst-выражения и code generation. На 10 000 000 строк разница уже заметна, на миллионах — кратной.</p>
<p><b>Почему:</b> встроенные функции работают внутри JVM и участвуют в WholeStageCodegen; Python UDF — сериализация строк в Python-процесс и обратно на каждом executor. Даже «простая» нормализация строки ломает оптимизацию.</p>""",
    ),
    _task(
        "py-cache-reuse",
        "pyspark",
        "medium",
        "Повторное использование DataFrame",
        "Один фильтр используется трижды; не пересчитывайте его каждый раз.",
        ["orders"],
        """<p>Отфильтруйте заказы за <code>2024-01-01</code> и используйте результат три раза: count, сумма выручки, топ-5 регионов. Сейчас Spark пересчитывает фильтр трижды.</p>""",
        [
            "<code>cache()</code> / <code>persist()</code> материализуют DataFrame при первом действии.",
            "После работы вызовите <code>unpersist()</code>, иначе память останется занятой.",
            "Сравните Spark UI: количество scan-задач до/после.",
        ],
        """<pre><code class="language-python">import time
from pyspark.sql import functions as F

def timed(label, action, repeat=3):
    samples = []
    for _ in range(repeat):
        start = time.perf_counter()
        action()
        samples.append(time.perf_counter() - start)
    print(f"{label}: min={min(samples):.2f}s, runs={[round(x, 2) for x in samples]}")

orders = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders")
filtered = orders.where("dt = '2024-01-01'")

def three_actions(df):
    df.count()
    df.agg(F.sum(F.col("qty") * F.col("price") * (1 - F.col("discount")))).first()
    df.groupBy("region").count().collect()

timed("no cache (3 actions)", lambda: three_actions(filtered))

cached = filtered.cache()
cached.count()                 # материализация cache, в замер не входит
timed("with cache (3 actions)", lambda: three_actions(cached))
cached.unpersist()</code></pre>
<p><b>Что смотреть.</b> Без cache каждый action заново сканирует HDFS; с cache второй и третий actions читают уже материализованные партиции. В Spark UI у cached DataFrame появляется <code>InMemoryTableScan</code>.</p>
<p><b>Почему:</b> <code>cache()</code> ленивый — данные материализуются при первом action. Поэтому первый вызов с cache не быстрее, а иногда дороже; выигрыш начинается со второго. <code>persist(MEMORY_AND_DISK)</code> нужен, если данных больше, чем памяти; <code>unpersist()</code> освобождает ресурсы.</p>""",
    ),
    _task(
        "py-aqe-coalesce",
        "pyspark",
        "medium",
        "AQE coalesce: уже включён",
        "200 shuffle-партиций на маленький результат; AQE склеивает их по умолчанию.",
        ["events"],
        """<p>В Spark 3.3 <code>spark.sql.adaptive.enabled</code> и <code>coalescePartitions.enabled</code> уже <b>true</b>. Задача — доказать эффект: замерить группировку с AQE и без него при <code>shuffle.partitions=200</code>.</p>
<pre><code class="language-python">spark.conf.get("spark.sql.adaptive.enabled")                 # true
spark.conf.get("spark.sql.adaptive.coalescePartitions.enabled")  # true
spark.conf.set("spark.sql.shuffle.partitions", "200")</code></pre>""",
        [
            "Сначала выключите AQE (<code>\"false\"</code>) — это baseline с 200 задачами после shuffle.",
            "Включите AQE обратно и сравните план: появляется <code>AdaptiveSparkPlan</code>, число shuffle-партиций уменьшается.",
            "Посмотрите <code>spark.sql.adaptive.advisoryPartitionSizeInBytes</code> (64 МБ).",
        ],
        """<pre><code class="language-python">import time
from pyspark.sql import functions as F

def timed(label, action, repeat=3):
    samples = []
    for _ in range(repeat):
        start = time.perf_counter()
        action()
        samples.append(time.perf_counter() - start)
    print(f"{label}: min={min(samples):.2f}s, runs={[round(x, 2) for x in samples]}")

events = spark.read.parquet("hdfs://namenode:9000/data/tasks/events")
spark.conf.set("spark.sql.shuffle.partitions", "200")

def run():
    return events.groupBy("event_type").count().count()

print("adaptive:", spark.conf.get("spark.sql.adaptive.enabled"),
      "coalesce:", spark.conf.get("spark.sql.adaptive.coalescePartitions.enabled"))

spark.conf.set("spark.sql.adaptive.enabled", "false")
timed("AQE off, 200 partitions", run)

spark.conf.set("spark.sql.adaptive.enabled", "true")
timed("AQE on (coalesce)", run)

q = events.groupBy("event_type").count()
q.explain("formatted")          # AdaptiveSparkPlan
print("result partitions:", q.rdd.getNumPartitions())</code></pre>
<p><b>Что смотреть.</b> В Spark UI с выключенным AQE — 200 задач, большинство почти пустые; с AQE — меньшее число более крупных задач. На 20 000 000 строк разница уже заметна, но накладные расходы на планирование видны по числу задач.</p>
<p><b>Почему:</b> AQE пересчитывает план после shuffle и склеивает мелкие партиции до <code>advisoryPartitionSizeInBytes</code>. Ручной <code>shuffle.partitions=8</code> тоже работает, но это статическая догадка; AQE подстраивается под фактический размер данных.</p>""",
    ),
    _task(
        "py-join-order",
        "pyspark",
        "medium",
        "Pre-aggregation: свернуть большую сторону",
        "Сначала свернуть events (20 млн) по user_id, потом join с orders — меньше shuffle.",
        ["orders", "events"],
        """<p>Соедините <code>events</code> (20 000 000) и <code>orders</code> (10 000 000) по <code>user_id</code>, посчитайте выручку по регионам.</p>
<p>Baseline соединяет сырые таблицы и агрегирует после join. Оптимизация — сначала свернуть <b>большую</b> сторону, <code>events</code>, до одного ряда на <code>user_id</code>, затем join с orders: на shuffle уходит ~1 млн строк вместо 20 млн.</p>
<pre><code class="language-python">events = spark.read.parquet("hdfs://namenode:9000/data/tasks/events")
orders = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders")

events.join(orders, "user_id").groupBy("region").sum("qty").count()</code></pre>
<p>На стенде это <b>18.9 с против 5.4 с</b>. Важно: свернуть orders по <code>(user_id, region)</code> — плохая идея, кардинальность остаётся высокой, и такой вариант был медленнее baseline (13.9 против 12.0 с).</p>""",
        [
            "Сворачивайте большую сторону по ключу join: <code>events.groupBy(\"user_id\").count()</code>.",
            "Сравните <code>Exchange</code> и shuffle read/write в плане и Spark UI.",
            "Проверьте, что агрегат сохраняет смысл: counts событий на пользователя + заказы по регионам.",
        ],
        """<pre><code class="language-python">import time
from pyspark.sql import functions as F

def timed(label, action, repeat=3):
    samples = []
    for _ in range(repeat):
        start = time.perf_counter()
        action()
        samples.append(time.perf_counter() - start)
    print(f"{label}: min={min(samples):.2f}s, runs={[round(x, 2) for x in samples]}")

events = spark.read.parquet("hdfs://namenode:9000/data/tasks/events")
orders = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders")

def baseline():
    return (events.join(orders, "user_id")
                  .groupBy("region").agg(F.sum("qty")).count())

def preaggregated():
    e = events.groupBy("user_id").count()
    return (e.join(orders, "user_id")
             .groupBy("region").agg(F.sum("qty")).count())

timed("join raw tables", baseline)
timed("pre-aggregate events", preaggregated)

events.join(orders, "user_id").explain("formatted")

e = events.groupBy("user_id").count()
e.join(orders, "user_id").groupBy("region").agg(F.sum("qty")).explain("formatted")</code></pre>
<p><b>Что смотреть.</b> В плане baseline <code>Exchange</code> перевозит 20 000 000 событий; после pre-aggregation — ~1 000 000 строк <code>(user_id, count)</code>. В Spark UI сравните shuffle read/write и размер стадии join.</p>
<p><b>Почему:</b> Catalyst проталкивает фильтры, но не всегда сворачивает агрегацию до join. Уменьшать cardinality нужно на той стороне, где это реально уменьшает строки: <code>events.groupBy(user_id)</code> даёт 1 млн, а <code>orders.groupBy(user_id, region)</code> — всё ещё миллионы комбинаций и только добавляет shuffle.</p>""",
    ),
    _task(
        "py-repartition-coalesce",
        "pyspark",
        "basic",
        "repartition, coalesce и shuffle-партиции",
        "Файлы на запись и число партиций после shuffle — разные настройки.",
        ["orders"],
        """<p>Запишите заказы за один день в HDFS. Нужно получить 4 файла. Когда достаточно <code>coalesce(4)</code>, а когда нужен <code>repartition(4)</code>?</p>
<p>Отдельно проверьте <code>spark.sql.shuffle.partitions=8</code> на группировке: это число партиций <b>после shuffle</b>, а не число файлов DataFrame.</p>""",
        [
            "<code>coalesce</code> не делает полный shuffle и может оставить перекос.",
            "<code>repartition</code> делает shuffle и выравнивает размеры.",
            "<code>spark.sql.shuffle.partitions</code> — runtime-настройка, влияет на <code>groupBy</code>/join, а не на уже существующий DataFrame.",
        ],
        """<pre><code class="language-python">import time

def timed(label, action, repeat=3):
    samples = []
    for _ in range(repeat):
        start = time.perf_counter()
        action()
        samples.append(time.perf_counter() - start)
    print(f"{label}: min={min(samples):.2f}s, runs={[round(x, 2) for x in samples]}")

df = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders").where("dt = '2024-01-02'")

timed("coalesce(4) write", lambda: df.coalesce(4).write.mode("overwrite")
      .parquet("hdfs://namenode:9000/data/tasks/orders_day_coalesce"))

timed("repartition(4) write", lambda: df.repartition(4).write.mode("overwrite")
      .parquet("hdfs://namenode:9000/data/tasks/orders_day_repartition"))

coalesced = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders_day_coalesce")
repartitioned = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders_day_repartition")

timed("read coalesced", lambda: coalesced.groupBy("region").count().collect())
timed("read repartitioned", lambda: repartitioned.groupBy("region").count().collect())

spark.conf.set("spark.sql.shuffle.partitions", "8")
timed("groupBy shuffle=8", lambda: df.groupBy("region").count().count())</code></pre>
<p>Проверка размеров файлов:</p>
<pre><code class="language-bash">!hdfs dfs -ls -h /data/tasks/orders_day_coalesce
!hdfs dfs -ls -h /data/tasks/orders_day_repartition</code></pre>
<p><b>Что смотреть.</b> <code>coalesce</code> пишет без полного shuffle — быстрее, но файлы могут быть неравными; <code>repartition</code> делает shuffle и даёт ровные файлы. <code>shuffle.partitions=8</code> меняет число задач после groupBy, но не число файлов на диске. На дне в 3.3 млн строк разница уже видна; на реальных объёмах важен и write, и чтение.</p>
<p><b>Почему:</b> <code>coalesce</code> — narrow, без обмена данными между executor-ами; <code>repartition</code> — wide. <code>spark.sql.shuffle.partitions</code> задаёт число партиций для shuffle-операций; AQE может склеить их после факта. Три настройки решают разные задачи: раскладка файлов, равномерность и параллелизм shuffle.</p>""",
    ),
    _task(
        "py-parquet-vs-orc",
        "pyspark",
        "basic",
        "Parquet vs ORC: размер и чтение",
        "Один день orders в двух форматах: сравните размер, запись и чтение.",
        ["orders"],
        """<p>Возьмите заказы за <code>2024-01-02</code> (3.3 млн строк), запишите их в Parquet и ORC в два новых каталога и сравните:</p>
<ol>
<li>размер на диске;</li>
<li>время записи;</li>
<li>время чтения и одинаковость результата.</li>
</ol>
<p>На стенде один прогон дал: Parquet <b>63.5 МБ</b>, ORC <b>50.4 МБ</b>; запись 4.27 против 2.53 с; чтение 1.08 против 0.81 с. Не считайте это универсальным — зависит от данных, компрессии и версии.</p>""",
        [
            "Размер: <code>!hdfs dfs -du -s -h /data/tasks/orders_day_parquet</code> и то же для ORC.",
            "Parquet по умолчанию <code>snappy</code>, ORC — <code>zlib</code>; кодеки меняются через <code>spark.sql.parquet.compression.codec</code> и <code>spark.sql.orc.compression.codec</code>.",
            "Оба формата колоночные: сравнение по <code>groupBy</code> читает только нужные колонки.",
        ],
        """<pre><code class="language-python">import time

def timed(label, action, repeat=3):
    samples = []
    for _ in range(repeat):
        start = time.perf_counter()
        action()
        samples.append(time.perf_counter() - start)
    print(f"{label}: min={min(samples):.2f}s, runs={[round(x, 2) for x in samples]}")

src = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders").where("dt = '2024-01-02'")
PARQUET = "hdfs://namenode:9000/data/tasks/orders_day_parquet"
ORC = "hdfs://namenode:9000/data/tasks/orders_day_orc"

timed("write parquet", lambda: src.write.mode("overwrite").parquet(PARQUET))
timed("write orc", lambda: src.write.mode("overwrite").orc(ORC))

pq = spark.read.parquet(PARQUET)
orc = spark.read.orc(ORC)

timed("read parquet groupBy", lambda: pq.groupBy("region").count().collect())
timed("read orc groupBy", lambda: orc.groupBy("region").count().collect())
print("rows:", pq.count(), orc.count())</code></pre>
<p>Размеры:</p>
<pre><code class="language-bash">!hdfs dfs -du -s -h /data/tasks/orders_day_parquet
!hdfs dfs -du -s -h /data/tasks/orders_day_orc</code></pre>
<p><b>Что смотреть.</b> Размер файлов, время записи и чтения, одинаковое число строк. В Spark UI сравните <code>bytes read</code> и <code>files open</code>.</p>
<p><b>Почему:</b> оба формата колоночные, но по-разному кодируют и сжимают данные: Parquet+Snappy и ORC+ZLIB дают разный размер и скорость. Parquet — дефолт Spark и лучше поддерживается Delta/Iceberg; ORC силён в Hive-стеке. Формат выбирают по замеру на своих данных, а не по общему правилу.</p>""",
    ),
    _task(
        "py-collect-antipattern",
        "pyspark",
        "basic",
        "collect() на 20 000 000 строк",
        "Не тяните всю таблицу в драйвер; агрегируйте на кластере.",
        ["events"],
        """<p>Полная таблица — 20 000 000 строк. Для эксперимента берём <b>1%</b> (~200 000), иначе <code>collect()</code> почти наверняка уронит драйвер. Перепишите без <code>collect()</code>.</p>
<pre><code class="language-python">events = spark.read.parquet("hdfs://namenode:9000/data/tasks/events").sample(0.01, seed=42)
rows = events.collect()
from collections import Counter
Counter(r.event_type for r in rows).most_common(5)</code></pre>""",
        [
            "<code>groupBy(...).count().orderBy(desc(...)).limit(5)</code> выполняется на executor-ах.",
            "<code>take(5)</code> забирает только 5 строк, а не всю таблицу.",
            "Драйвер имеет ограниченную память; 20 000 000 строк collect() не переживёт.",
        ],
        """<pre><code class="language-python">import time
from collections import Counter
from pyspark.sql import functions as F

def timed(label, action, repeat=3):
    samples = []
    for _ in range(repeat):
        start = time.perf_counter()
        action()
        samples.append(time.perf_counter() - start)
    print(f"{label}: min={min(samples):.2f}s, runs={[round(x, 2) for x in samples]}")

events = spark.read.parquet("hdfs://namenode:9000/data/tasks/events").sample(0.01, seed=42)

def driver_collect():
    rows = events.collect()
    return Counter(r.event_type for r in rows).most_common(5)

def cluster_groupby():
    return (events.groupBy("event_type")
                  .count()
                  .orderBy(F.desc("count"))
                  .limit(5)
                  .collect())

timed("collect() to driver", driver_collect)
timed("groupBy on cluster", cluster_groupby)

events.groupBy("event_type").count().explain("formatted")</code></pre>
<p><b>Что смотреть.</b> В первом варианте все 20 000 000 строк едут в JVM драйвера; во втором по сети приходят 3–5 агрегированных строк. На 20 000 000 это ещё терпимо, на миллионах — <code>OutOfMemoryError</code> драйвера.</p>
<p><b>Почему:</b> <code>collect()</code> — барьер, который стягивает весь результат в драйвер. Агрегация <code>groupBy</code> выполняется распределённо, а <code>limit(5)</code> забирает только верхушку. Если нужно посмотреть данные — <code>take(5)</code>/<code>show(5)</code>, а не <code>collect()</code>.</p>""",
    ),
    _task(
        "py-groupby-skew",
        "pyspark",
        "hard",
        "Перекос в groupBy по горячему ключу",
        "user_id=1 даёт 60% событий; одна задача groupBy тянет всё.",
        ["events"],
        """<p>Посчитайте число событий по <code>user_id</code>. Из-за <code>user_id=1</code> одна задача обрабатывает 12 000 000 строк, остальные — по ~8. Сделайте двухступенчатую агрегацию с солью.</p>""",
        [
            "Сначала добавьте случайную соль <code>0..15</code> к ключу.",
            "Сгруппируйте по <code>(user_id, salt)</code>, затем просуммируйте по <code>user_id</code>.",
            "AQE skew join не помогает для groupBy — нужна собственная схема.",
        ],
        """<pre><code class="language-python">import time
from pyspark.sql import functions as F

def timed(label, action, repeat=3):
    samples = []
    for _ in range(repeat):
        start = time.perf_counter()
        action()
        samples.append(time.perf_counter() - start)
    print(f"{label}: min={min(samples):.2f}s, runs={[round(x, 2) for x in samples]}")

events = spark.read.parquet("hdfs://namenode:9000/data/tasks/events")
SALT = 16

def baseline():
    return events.groupBy("user_id").count().count()

def salted():
    s = events.withColumn("salt", (F.rand() * SALT).cast("int"))
    partial = s.groupBy("user_id", "salt").count()
    return partial.groupBy("user_id").agg(F.sum("count")).count()

timed("groupBy raw", baseline)
timed("groupBy + salt", salted)

events.groupBy("user_id").count().explain("formatted")
print("AQE skewJoin:", spark.conf.get("spark.sql.adaptive.skewJoin.enabled"))</code></pre>
<p><b>Что смотреть.</b> В Spark UI у <code>groupBy raw</code> одна задача обрабатывает ~12 000 000 строк, остальные — десятки. После соли задачи выравниваются, появляется вторая маленькая агрегация. На 20 000 000 строк общее время может почти не измениться; смысл — убрать одну «тяжёлую» задачу, которая на реальных объёмах определяет длительность стадии.</p>
<p><b>Почему:</b> AQE skew join помогает <i>join</i>, но не <code>groupBy</code>: у агрегации нет второй стороны, которую можно разбить. Соль разбивает горячий ключ на 16 подгрупп, а вторая ступень суммирует 16 строк на пользователя. Альтернатива — обработать горячий ключ отдельно и объединить результат.</p>""",
    ),
    _task(
        "py-session-config",
        "pyspark",
        "medium",
        "Конфиги сессии: ядра, executor-ы, память",
        "Сравните 2 исполнителя по 1 ГБ и один на 2 ГБ; поймите, что меняется только при новом SparkSession.",
        ["events"],
        """<p>Один и тот же запрос — <code>events.groupBy("event_type").count()</code> — запустите в двух сессиях:</p>
<ul>
<li><b>A:</b> 2 executor-а × 1 ГБ × 1 ядро;</li>
<li><b>B:</b> 1 executor × 2 ГБ × 2 ядра.</li>
</ul>
<p>Воркер стенда — 4 ядра / 4 ГБ, поэтому не все комбинации вообще поместятся. Затем измените <code>spark.sql.shuffle.partitions</code> уже в запущенной сессии — это runtime-настройка, в отличие от <code>spark.executor.*</code>.</p>
<pre><code class="language-python"># эскиз; полный helper — в решении
def new_session(cores, memory, instances, parts=32):
    ...
spark = new_session(1, "1g", 2)</code></pre>""",
        [
            "Executor просит <code>spark.executor.memory + spark.executor.memoryOverhead</code> (обычно 384 МБ).",
            "2×1 ГБ с overhead ≈ 2.8 ГБ — влезает; 4×1 ГБ ≈ 5.6 ГБ — нет.",
            "<code>spark.executor.cores/memory/instances</code> меняются только новой сессией; <code>spark.sql.shuffle.partitions</code> — через <code>spark.conf.set</code>.",
        ],
        """<p>Выполняйте в Jupyter: helper останавливает текущую сессию и создаёт новую. В Airflow сессией управляет оператор, поэтому там этот приём не для DAG.</p>
<pre><code class="language-python">import time
from pyspark.sql import SparkSession, functions as F

def new_session(cores, memory, instances, parts=32):
    global spark
    try:
        spark.stop()
    except NameError:
        pass
    spark = (SparkSession.builder
        .appName(f"cfg-{cores}c-{memory}-{instances}")
        .master("spark://spark-master:7077")
        .config("spark.driver.host", "jupyter")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.executor.cores", str(cores))
        .config("spark.executor.memory", memory)
        .config("spark.executor.instances", str(instances))
        .config("spark.sql.shuffle.partitions", str(parts))
        .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark

def timed(label, action, repeat=3):
    samples = []
    for _ in range(repeat):
        start = time.perf_counter()
        action()
        samples.append(time.perf_counter() - start)
    print(f"{label}: min={min(samples):.2f}s, runs={[round(x, 2) for x in samples]}")

def query(session):
    return (session.read.parquet("hdfs://namenode:9000/data/tasks/events")
                   .groupBy("event_type").count().count())

s1 = new_session(1, "1g", 2)
timed("2 x 1g", lambda: query(s1))

s2 = new_session(2, "2g", 1)
timed("1 x 2g", lambda: query(s2))

# runtime-настройка: не требует новой сессии
spark.conf.set("spark.sql.shuffle.partitions", "8")
timed("1 x 2g, shuffle=8", lambda: query(spark))</code></pre>
<p><b>Что смотреть.</b> В Spark UI → Executors: сколько executor-ов реально поднялось и по сколько ядер/памяти. Если запросить 4×1 ГБ, воркер поднимет только те, на которые хватает 4 ГБ с overhead; остальные останутся pending. Времена сравнивайте по min из 3.</p>
<p><b>Почему:</b> <code>spark.executor.*</code> — статические настройки: после старта сессии <code>spark.conf.set("spark.executor.memory", ...)</code> ничего не изменит. <code>spark.sql.shuffle.partitions</code> и AQE — runtime-настройки, их можно менять на лету. Выбор 2×1 ГБ vs 1×2 ГБ — это компромисс между параллелизмом и памятью на executor; при 4 ядрах/4 ГБ обе конфигурации помещаются, но дают разный профиль.</p>""",
    ),
    _task(
        "yarn-app-accepted",
        "yarn",
        "medium",
        "Приложение висит в ACCEPTED",
        "Запрошено 8 ГБ, очередь разрешает 2 ГБ — AM не может стартовать.",
        ["yarn_apps"],
        """<p>Приложение <code>stuck-accepted-app</code> висит в <code>ACCEPTED</code>. Найдите его в <code>yarn_apps</code>, объясните причину по полям <code>memory_mb</code> и <code>diagnostics</code> и предложите два способа разблокировать.</p>
<pre><code class="language-python">apps = spark.read.parquet("hdfs://namenode:9000/data/tasks/yarn_apps")
apps.createOrReplaceTempView("yarn_apps")
spark.sql("select * from yarn_apps where state='ACCEPTED'").show(truncate=False)</code></pre>""",
        [
            "Сравните <code>memory_mb</code> приложения с <code>yarn.scheduler.maximum-allocation-mb</code> (в стенде 2048).",
            "Посмотрите <code>diagnostics</code>: там текст про AM container и max-am-resource-percent.",
            "Проверьте очередь в RM UI: <code>http://localhost:8088/cluster/scheduler</code>.",
        ],
        """<p>Причина: приложение просит 8192 МБ, а максимальный allocation в очереди — 2048 МБ; AM не получает контейнер и остаётся в ACCEPTED.</p>
<pre><code class="language-bash">yarn application -list -appStates ACCEPTED
yarn application -status application_1796282208554_0101</code></pre>
<p>Два пути:</p>
<ol>
<li>Уменьшить запрос: <code>spark.executor.memory=1g</code>, <code>spark.executor.instances=2</code>, <code>spark.yarn.am.memory=1g</code>.</li>
<li>Поднять лимит очереди: в <code>hadoop/conf/yarn-site.xml</code> увеличить <code>yarn.scheduler.maximum-allocation-mb</code> и перезапустить RM/NM.</li>
</ol>
<p><b>Почему:</b> YARN не может выделить контейнер больше максимума очереди; приложение не падает, а ждёт. В RM UI видно, что очередь default заполнена или запрос превышает лимит.</p>""",
    ),
    _task(
        "yarn-memory-killed",
        "yarn",
        "medium",
        "Контейнер убит по памяти (exit 137)",
        "Executor вышел за physical memory limit; найдите контейнер и исправьте конфиг.",
        ["yarn_containers"],
        """<p>Приложение <code>executor-oom-app</code> завершилось с FAILED. Найдите контейнеры с <code>exit_code=137</code> и объясните, почему YARN убил контейнер.</p>
<pre><code class="language-python">c = spark.read.parquet("hdfs://namenode:9000/data/tasks/yarn_containers")
c.createOrReplaceTempView("yarn_containers")
spark.sql("select * from yarn_containers where exit_code=137").show(truncate=False)</code></pre>""",
        [
            "Exit code 137 = SIGKILL, часто от YARN memory checker.",
            "Смотрите <code>diagnostics</code>: «Container killed for exceeding physical memory limit».",
            "Вспомните про <code>spark.executor.memoryOverhead</code> — он добавляется к памяти executor-а.",
        ],
        """<pre><code class="language-bash">yarn logs -applicationId application_1796282208554_0102 | grep -A5 -i "killed"</code></pre>
<pre><code class="language-python">spark-submit --master yarn \\
  --conf spark.executor.memory=1g \\
  --conf spark.executor.memoryOverhead=512m \\
  --conf spark.executor.cores=1 \\
  app.py</code></pre>
<p><b>Почему:</b> YARN выделяет контейнеру <code>executor.memory + memoryOverhead</code>. Если JVM+Python выходят за physical limit, NM убивает контейнер (137). Лечится увеличением overhead или уменьшением памяти executor-а при том же контейнере.</p>""",
    ),
    _task(
        "yarn-am-exit-1",
        "yarn",
        "medium",
        "ApplicationMaster exit 1",
        "AM не нашёл yarn-site.xml: HADOOP_CONF_DIR не проброшен.",
        ["yarn_apps"],
        """<p>Приложение <code>am-exit-1-app</code> упало с <code>final_state=FAILED</code>. По <code>diagnostics</code> найдите причину и проверьте, какие переменные окружения видит AM.</p>
<pre><code class="language-python">spark.sql("select app_id, name, diagnostics from yarn_apps where name='am-exit-1-app'").show(truncate=False)</code></pre>""",
        [
            "В diagnostics указано, что <code>HADOOP_CONF_DIR</code> не задан.",
            "Проверьте <code>yarn logs -applicationId ...</code> и <code>yarn.nodemanager.env-whitelist</code>.",
            "Для Spark on YARN нужен <code>--master yarn</code> и доступный <code>yarn-site.xml</code>.",
        ],
        """<pre><code class="language-bash">yarn logs -applicationId application_1796282208554_0103 2>&1 | head -80</code></pre>
<pre><code class="language-python"># в контейнере клиента
export HADOOP_CONF_DIR=/opt/hadoop-conf
export YARN_CONF_DIR=/opt/hadoop-conf
spark-submit --master yarn --deploy-mode client app.py</code></pre>
<p><b>Почему:</b> клиент YARN читает <code>yarn-site.xml</code> из <code>HADOOP_CONF_DIR</code>. Без него AM не знает адрес RM и падает с exit 1. В стенде conf примонтирован в Airflow/Jupyter как <code>/opt/hadoop-conf</code>.</p>""",
    ),
    _task(
        "yarn-staging-permission",
        "yarn",
        "basic",
        "Permission denied на staging",
        "Пользователь airflow не может писать в /tmp/spark-staging.",
        ["yarn_apps"],
        """<p>Приложение <code>staging-permission-app</code> упало с <code>Permission denied</code> на <code>/tmp/spark-staging</code>. Проверьте права в HDFS и почините, не делая каталог world-writable без необходимости.</p>""",
        [
            "Проверьте <code>hdfs dfs -ls -d /tmp/spark-staging</code>.",
            "<code>hdfs dfs -chmod 777</code> — быстрый, но грубый способ.",
            "Корректнее — <code>chown airflow</code> или отдельный staging-каталог пользователя.",
        ],
        """<pre><code class="language-bash">hdfs dfs -ls -d /tmp/spark-staging
hdfs dfs -chown airflow /tmp/spark-staging
hdfs dfs -chmod 755 /tmp/spark-staging</code></pre>
<pre><code class="language-python">spark-submit --master yarn \\
  --conf spark.yarn.stagingDir=hdfs://namenode:9000/tmp/spark-staging \\
  app.py</code></pre>
<p><b>Почему:</b> Spark загружает jars и файлы приложения в staging-каталог от имени пользователя, который запускает spark-submit. Если каталог принадлежит root с правами 755, пользователь airflow получает отказ. В стенде <code>hdfs-init</code> создаёт каталог 777 для простоты; в корпоративной среде делают chown на сервисного пользователя.</p>""",
    ),
    _task(
        "yarn-node-unhealthy",
        "yarn",
        "medium",
        "Узел UNHEALTHY",
        "NodeManager ушёл в UNHEALTHY из-за диска; приложения не получают контейнеры.",
        ["yarn_apps"],
        """<p>В YARN нет доступных узлов: <code>yarn node -list</code> показывает узел в состоянии UNHEALTHY. Найдите причину в логах NM и верните узел в RUNNING.</p>""",
        [
            "<code>yarn node -list -states UNHEALTHY</code> и <code>yarn node -status nodemanager:8042</code>.",
            "Смотрите <code>docker compose logs nodemanager | grep -i health</code>.",
            "Проверьте свободное место и <code>yarn.nodemanager.disk-health-checker.min-free-space-per-disk-mb</code>.",
        ],
        """<pre><code class="language-bash">yarn node -list -states UNHEALTHY
yarn node -status nodemanager:8042 | head -40
docker compose logs nodemanager | grep -iE "health|disk|local-dirs" | tail -20</code></pre>
<p>Лечение: очистить <code>/hadoop/yarn/local</code> и <code>/hadoop/yarn/log</code>, поднять порог free space или добавить диск, затем перезапустить NM:</p>
<pre><code class="language-bash">docker compose restart nodemanager</code></pre>
<p><b>Почему:</b> NodeManager проверяет диски и при нехватке места/ошибках помечает узел UNHEALTHY; RM перестаёт выдавать на нём контейнеры, приложение ждёт ресурсы.</p>""",
    ),
    _task(
        "yarn-executor-lost",
        "yarn",
        "hard",
        "Executor lost / node lost",
        "Приложение теряет исполнителей; найдите контейнеры и причину.",
        ["yarn_containers", "yarn_apps"],
        """<p>Во время job в логах: <code>ExecutorLostFailure</code> и <code>Node lost</code>. Найдите проблемные контейнеры в <code>yarn_containers</code> и определите, что произошло раньше — потеря узла или убийство контейнера по памяти.</p>""",
        [
            "Смотрите <code>exit_code</code> и <code>diagnostics</code> контейнеров проблемного приложения.",
            "Сравните время событий в Spark UI и NM logs.",
            "Проверьте <code>spark.executor.heartbeatInterval</code> и сетевую доступность driver↔executor.",
        ],
        """<pre><code class="language-python">spark.sql("select app_id, container_id, state, exit_code, diagnostics "
          "from yarn_containers where app_id = 'application_1796282208554_0102'") \\
     .show(truncate=False)</code></pre>
<pre><code class="language-bash">docker compose logs nodemanager | grep -iE "lost|killed|expired" | tail -30
yarn logs -applicationId application_1796282208554_0102 | grep -i "lost"</code></pre>
<p><b>Почему:</b> <code>Node lost</code> означает, что RM перестал получать heartbeat от NM (сеть/процесс), а <code>ExecutorLostFailure</code> — что конкретный контейнер умер. Различать важно: в первом случае виновата инфраструктура узла, во втором — память/процесс. Лечение: увеличить memoryOverhead, проверить сеть и лимиты, перезапустить NM.</p>""",
    ),
    _task(
        "yarn-queue-full",
        "yarn",
        "medium",
        "Очередь переполнена",
        "AM не стартует: в очереди default закончились ресурсы.",
        ["yarn_apps"],
        """<p>Новое приложение остаётся в ACCEPTED, хотя памяти на узле достаточно. Проверьте очередь default в RM UI и <code>capacity-scheduler.xml</code>. Что ограничивает запуск AM?</p>""",
        [
            "<code>yarn.scheduler.capacity.maximum-am-resource-percent</code> ограничивает долю ресурсов под AM.",
            "Проверьте <code>yarn.scheduler.capacity.root.default.capacity</code> и <code>maximum-capacity</code>.",
            "Посмотрите <code>yarn application -list -appStates RUNNING,ACCEPTED</code>.",
        ],
        """<pre><code class="language-bash">yarn application -list -appStates RUNNING,ACCEPTED
curl -s http://localhost:8088/ws/v1/cluster/scheduler | head -c 2000</code></pre>
<p>В <code>hadoop/conf/capacity-scheduler.xml</code>:</p>
<pre><code class="language-xml">&lt;property&gt;
  &lt;name&gt;yarn.scheduler.capacity.maximum-am-resource-percent&lt;/name&gt;
  &lt;value&gt;0.5&lt;/value&gt;
&lt;/property&gt;</code></pre>
<p><b>Почему:</b> AM-контейнеры тоже потребляют ресурсы очереди. Если лимит AM исчерпан или очередь заполнена, новые приложения ждут в ACCEPTED. Увеличьте лимит/ёмкость или дождитесь завершения текущих приложений.</p>""",
    ),
    _task(
        "yarn-wrong-master",
        "yarn",
        "basic",
        "Приложение не появилось в YARN",
        "Spark запущен с --master spark://, поэтому YARN о нём не знает.",
        ["yarn_apps"],
        """<p>Пользователь запустил job и ждёт его в YARN UI, но <code>yarn application -list</code> пуст. В логе Airflow видно <code>--master spark://spark-master:7077</code>. Объясните, почему приложения нет в YARN, и исправьте запуск.</p>""",
        [
            "Spark standalone и YARN — разные resource managers.",
            "Проверьте <code>Spark-Submit cmd</code> в логах Airflow.",
            "В стенде для YARN есть connection <code>spark_yarn</code> с host <code>yarn</code>.",
        ],
        """<pre><code class="language-bash"># в логах задачи
docker compose logs airflow-scheduler | grep "Spark-Submit cmd"</code></pre>
<pre><code class="language-python"># должно быть так
spark-submit --master yarn --deploy-mode client app.py</code></pre>
<p>В Airflow используйте connection <code>spark_yarn</code> (host=<code>yarn</code>, без порта) или DAG <code>spark_hdfs_demo_yarn</code>.</p>
<p><b>Почему:</b> <code>--master spark://...</code> отправляет приложение в standalone Master, а не в YARN ResourceManager; в YARN оно просто не создаётся. Проверять нужно фактическую команду spark-submit, а не UI.</p>""",
    ),
]
