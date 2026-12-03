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
        "rows": "5 000",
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
        "rows": "500",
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
        "rows": "90 000, 3 партиции dt",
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
        "rows": "200 000, 3 партиции dt",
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
        "rows": "200 000, 200 файлов",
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
        "tables": tables,
        "condition": condition,
        "hints": hints,
        "solution": solution,
    }


TASKS = [
    _task(
        "py-skew-join",
        "pyspark",
        "medium",
        "Перекос в join events × orders",
        "Один пользователь даёт 60% событий; join разваливается на одну долгую задачу.",
        ["events", "orders"],
        """<p>Соедините <code>events</code> и <code>orders</code> по <code>user_id</code>, посчитайте выручку по регионам. В <code>events</code> 60% строк принадлежат <code>user_id=1</code>, поэтому один partition/task сильно тяжелее остальных.</p>
<pre><code class="language-python">events = spark.read.parquet("hdfs://namenode:9000/data/tasks/events")
orders = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders")

joined = events.join(orders, "user_id").groupBy("region").sum("qty")
joined.show()</code></pre>
<p>Найдите перекос и сделайте join устойчивым. Замерьте max/median времени задач в Spark UI.</p>""",
        [
            "Посмотрите распределение: <code>events.groupBy(\"user_id\").count().orderBy(desc(\"count\")).show(5)</code>.",
            "В Spark 3.3 есть AQE skew join: <code>spark.sql.adaptive.enabled=true</code> и <code>spark.sql.adaptive.skewJoin.enabled=true</code>.",
            "Если AQE не помогает — засольте горячий ключ: добавьте salt к events и размножьте orders по salt.",
        ],
        """<p>Самый простой путь — включить AQE и skew join, затем проверить план и время задач:</p>
<pre><code class="language-python">spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "3")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "64m")

joined = (
    events.join(orders, "user_id")
          .groupBy("region")
          .sum("qty")
)
joined.show()</code></pre>
<p>Если перекос остаётся, соль:</p>
<pre><code class="language-python">from pyspark.sql import functions as F

SALT = 16
e = events.withColumn("salt", (F.rand() * SALT).cast("int"))
o = orders.withColumn("salt", F.explode(F.array([F.lit(i) for i in range(SALT)])))
res = e.join(o, ["user_id", "salt"]).groupBy("region").sum("qty")</code></pre>
<p>В Spark UI сравните max task time до/после: уходит одна задача на десятки минут, появляются равномерные задачи.</p>""",
    ),
    _task(
        "py-small-files",
        "pyspark",
        "medium",
        "200 мелких файлов → крупные",
        "events_small разбит на 200 файлов; нужно compaction без потери данных.",
        ["events_small"],
        """<p>Таблица <code>events_small</code> записана 200 файлами. Посчитайте количество файлов и средний размер, затем перезапишите данные ~8 файлами.</p>
<pre><code class="language-python">df = spark.read.parquet("hdfs://namenode:9000/data/tasks/events_small")
df.count()</code></pre>
<p>Сравните <code>repartition(8)</code> и <code>coalesce(8)</code>: чем отличаются план, shuffle и итоговое число файлов?</p>""",
        [
            "Количество файлов: <code>hdfs dfs -ls /data/tasks/events_small | grep -c part-</code>.",
            "<code>coalesce</code> — narrow transformation без полного shuffle; <code>repartition</code> — shuffle, но равномернее.",
            "Для записи в HDFS можно задать <code>spark.sql.files.maxRecordsPerFile</code> или просто уменьшить число партиций.",
        ],
        """<pre><code class="language-python">df = spark.read.parquet("hdfs://namenode:9000/data/tasks/events_small")

# shuffle + равномерное распределение
df.repartition(8).write.mode("overwrite").parquet(
    "hdfs://namenode:9000/data/tasks/events_compact"
)

# без shuffle, если партиций уже немного и нужно только уменьшить число файлов
# df.coalesce(8).write.mode("overwrite").parquet(...)</code></pre>
<p>Проверка:</p>
<pre><code class="language-bash">hdfs dfs -ls /data/tasks/events_compact | grep -c part-
hdfs dfs -cat /data/tasks/events_compact/part-00000 | wc -l</code></pre>
<p><b>Почему:</b> 200 файлов — это 200 задач на чтение и лишние открытия HDFS; 8 файлов по ~25 МБ читаются и планируются заметно быстрее. <code>coalesce</code> дешевле, но может оставить перекос; <code>repartition</code> дороже, зато ровнее.</p>""",
    ),
    _task(
        "py-broadcast-join",
        "pyspark",
        "basic",
        "Broadcast join для маленького users",
        "users — 5 000 строк; заставьте Spark разослать её на executors.",
        ["orders", "users"],
        """<p>Соедините <code>orders</code> (90 000) с <code>users</code> (5 000) и посчитайте заказы по сегментам. Добейтесь broadcast join и покажите это в плане.</p>
<pre><code class="language-python">orders.join(users, "user_id").groupBy("segment").count().show()</code></pre>""",
        [
            "Используйте <code>from pyspark.sql.functions import broadcast</code>.",
            "Проверьте <code>spark.conf.get(\"spark.sql.autoBroadcastJoinThreshold\")</code> (по умолчанию 10 МБ).",
            "В плане должен быть <code>BroadcastHashJoin</code>, а не <code>SortMergeJoin</code>.",
        ],
        """<pre><code class="language-python">from pyspark.sql.functions import broadcast

res = (
    orders.join(broadcast(users), "user_id")
          .groupBy("segment")
          .count()
)
res.show()
res.explain("formatted")  # ищем BroadcastHashJoin</code></pre>
<p>Если таблица чуть больше порога, но всё ещё маленькая, можно поднять порог:</p>
<pre><code class="language-python">spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 50 * 1024 * 1024)</code></pre>
<p><b>Почему:</b> broadcast убирает shuffle большой таблицы orders; каждая задача получает копию users. Слишком большая broadcast-таблица приводит к OOM на executors, поэтому порог не стоит задирать бездумно.</p>""",
    ),
    _task(
        "py-partition-pruning",
        "pyspark",
        "basic",
        "Partition pruning по dt",
        "orders партиционирован по dt; читается только одна партиция.",
        ["orders"],
        """<p>Посчитайте число заказов за <code>2024-01-02</code>, не читая остальные партиции. Докажите pruning через <code>EXPLAIN</code>.</p>
<pre><code class="language-python">orders = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders")
orders.where("dt = '2024-01-02'").count()</code></pre>""",
        [
            "Фильтр должен быть по самой партиционной колонке <code>dt</code>, а не по <code>to_date(ts)</code>.",
            "Смотрите <code>PartitionFilters</code> в <code>explain(True)</code>.",
            "Проверьте, что в плане <code>FileScan parquet</code> указан только один путь <code>dt=2024-01-02</code>.",
        ],
        """<pre><code class="language-python">orders = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders")

q = orders.where("dt = '2024-01-02'")
q.explain(True)
print(q.count())

# так pruning ломается: функция от partition-колонки
# orders.where("to_date(ts) = '2024-01-02'")</code></pre>
<p>В плане должно быть <code>PartitionFilters: [isnotnull(dt), (dt = 2024-01-02)]</code> и один путь в <code>FileScan</code>. Если завернуть <code>dt</code> в функцию, Spark прочитает все три партиции.</p>""",
    ),
    _task(
        "py-column-pruning",
        "pyspark",
        "basic",
        "Читать только нужные колонки",
        "Parquet колоночный; select до join уменьшает I/O.",
        ["orders"],
        """<p>Посчитайте выручку по регионам, используя только <code>region</code>, <code>qty</code>, <code>price</code>, <code>discount</code>. Сравните объём чтения с <code>select(\"*\")</code>.</p>""",
        [
            "Сначала <code>select</code>, потом <code>groupBy</code>.",
            "Сравните <code>spark.read.parquet(...).select(...).explain()</code> с чтением всех колонок.",
            "Parquet читает только те column chunks, которые нужны плану.",
        ],
        """<pre><code class="language-python">from pyspark.sql import functions as F

orders = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders")

res = (
    orders.select("region", "qty", "price", "discount")
          .withColumn("revenue", F.col("qty") * F.col("price") * (1 - F.col("discount")))
          .groupBy("region")
          .sum("revenue")
)
res.show()
res.explain("formatted")  # в Scan должны быть только 4 колонки</code></pre>
<p><b>Почему:</b> в Parquet каждая колонка хранится отдельно; <code>select</code> до join/aggregation уменьшает прочитанные байты и память. Особенно заметно на широких таблицах и при join.</p>""",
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
        """<pre><code class="language-python">from pyspark.sql import functions as F

res = (
    orders.select(F.upper(F.trim(F.col("region"))).alias("region"))
          .distinct()
)
res.show()
res.explain("formatted")  # не должно быть BatchEvalPython</code></pre>
<p><b>Почему:</b> встроенные функции работают внутри JVM и участвуют в code generation; Python UDF — сериализация строк в Python и обратно, плюс отдельный процесс на каждого executor. На 90 000 строк разница небольшая, на миллиардах — критичная.</p>""",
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
        """<pre><code class="language-python">from pyspark.sql import functions as F

orders = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders")
filtered = orders.where("dt = '2024-01-01'").cache()

print(filtered.count())

rev = filtered.withColumn("revenue", F.col("qty") * F.col("price") * (1 - F.col("discount")))
print(rev.agg(F.sum("revenue")).first()[0])

rev.groupBy("region").count().orderBy(F.desc("count")).show(5)

filtered.unpersist()</code></pre>
<p><b>Почему:</b> без cache каждый action заново читает HDFS и пересчитывает фильтр. Cache хранит результат в памяти/на диске executor-ов; для больших данных используйте <code>persist(StorageLevel.MEMORY_AND_DISK)</code>.</p>""",
    ),
    _task(
        "py-aqe-coalesce",
        "pyspark",
        "medium",
        "Слишком много shuffle-партиций",
        "200 партиций на маленький результат — много пустых задач.",
        ["events"],
        """<p>Сгруппируйте события по <code>event_type</code>. При <code>spark.sql.shuffle.partitions=200</code> большинство партиций почти пустые. Включите AQE coalesce и уменьшите число задач.</p>""",
        [
            "<code>spark.sql.adaptive.enabled=true</code> и <code>spark.sql.adaptive.coalescePartitions.enabled=true</code>.",
            "Посмотрите <code>spark.sql.adaptive.advisoryPartitionSizeInBytes</code> (по умолчанию 64 МБ).",
            "Сравните число задач в Spark UI до/после.",
        ],
        """<pre><code class="language-python">spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "64m")

events = spark.read.parquet("hdfs://namenode:9000/data/tasks/events")
events.groupBy("event_type").count().show()</code></pre>
<p>Если AQE выключен, число shuffle-партиций задаётся вручную:</p>
<pre><code class="language-python">spark.conf.set("spark.sql.shuffle.partitions", "8")</code></pre>
<p><b>Почему:</b> 200 партиций на 200 000 строк — это тысячи крошечных задач и overhead планировщика. AQE склеивает соседние партиции после shuffle по фактическому размеру.</p>""",
    ),
    _task(
        "py-join-order",
        "pyspark",
        "medium",
        "Порядок join и ранняя фильтрация",
        "orders × products × users: сначала фильтр и маленькие таблицы.",
        ["orders", "products", "users"],
        """<p>Посчитайте выручку по категориям за <code>2024-01-02</code>. Сейчас код соединяет всё до фильтрации. Перепишите так, чтобы фильтр по <code>dt</code> применялся до join, а маленькие справочники шли broadcast.</p>""",
        [
            "Сначала <code>where(dt=...)</code>, потом join.",
            "<code>products</code> (500) и <code>users</code> (5 000) — кандидаты на broadcast.",
            "Смотрите <code>explain</code>: <code>PartitionFilters</code> должны быть до join.",
        ],
        """<pre><code class="language-python">from pyspark.sql import functions as F
from pyspark.sql.functions import broadcast

orders = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders").where("dt = '2024-01-02'")
products = spark.read.parquet("hdfs://namenode:9000/data/tasks/products")
users = spark.read.parquet("hdfs://namenode:9000/data/tasks/users")

res = (
    orders.join(broadcast(products), "product_id")
          .join(broadcast(users), "user_id")
          .withColumn("revenue", F.col("qty") * F.col("price") * (1 - F.col("discount")))
          .groupBy("category")
          .sum("revenue")
)
res.show()</code></pre>
<p><b>Почему:</b> фильтр по партиции сокращает вход в 3 раза, broadcast убирает shuffle orders. Если сначала join, Spark прочитает все партиции и перемешает 90 000 строк.</p>""",
    ),
    _task(
        "py-repartition-coalesce",
        "pyspark",
        "basic",
        "repartition или coalesce перед записью",
        "Выберите правильную операцию под цель: ровные файлы или минимум shuffle.",
        ["orders"],
        """<p>Запишите заказы за один день в HDFS. Нужно получить 4 файла. Когда достаточно <code>coalesce(4)</code>, а когда нужен <code>repartition(4)</code>?</p>""",
        [
            "<code>coalesce</code> не делает полный shuffle и может оставить перекос.",
            "<code>repartition</code> делает shuffle и выравнивает размеры.",
            "Проверьте число и размеры файлов через <code>hdfs dfs -ls</code>.",
        ],
        """<pre><code class="language-python">df = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders").where("dt = '2024-01-02'")

# дешевле: только уменьшить число файлов
df.coalesce(4).write.mode("overwrite").parquet("hdfs://namenode:9000/data/tasks/orders_day_coalesce")

# ровнее: полный shuffle
df.repartition(4).write.mode("overwrite").parquet("hdfs://namenode:9000/data/tasks/orders_day_repartition")</code></pre>
<p><b>Почему:</b> <code>coalesce</code> — narrow, без обмена данными между executor-ами; после сильного перекоса файлы могут быть неравными. <code>repartition</code> — wide, зато 4 файла примерно одинакового размера.</p>""",
    ),
    _task(
        "py-collect-antipattern",
        "pyspark",
        "basic",
        "collect() на 200 000 строк",
        "Не тяните всю таблицу в драйвер; агрегируйте на кластере.",
        ["events"],
        """<p>Код ниже собирает 200 000 строк в драйвер, чтобы посчитать топ-5 типов событий. Перепишите без <code>collect()</code>.</p>
<pre><code class="language-python">rows = spark.read.parquet("hdfs://namenode:9000/data/tasks/events").collect()
from collections import Counter
Counter(r.event_type for r in rows).most_common(5)</code></pre>""",
        [
            "<code>groupBy(...).count().orderBy(desc(...)).limit(5)</code> выполняется на executor-ах.",
            "<code>take(5)</code> забирает только 5 строк, а не всю таблицу.",
            "Драйвер имеет ограниченную память; 200 000 строк могут её исчерпать.",
        ],
        """<pre><code class="language-python">from pyspark.sql import functions as F

events = spark.read.parquet("hdfs://namenode:9000/data/tasks/events")
(
    events.groupBy("event_type")
          .count()
          .orderBy(F.desc("count"))
          .limit(5)
          .show()
)</code></pre>
<p><b>Почему:</b> <code>collect()</code> перевозит все строки по сети в JVM драйвера и часто приводит к <code>OutOfMemoryError</code>. Агрегация выполняется распределённо, в драйвер приходят только 5 строк.</p>""",
    ),
    _task(
        "py-groupby-skew",
        "pyspark",
        "hard",
        "Перекос в groupBy по горячему ключу",
        "user_id=1 даёт 60% событий; одна задача groupBy тянет всё.",
        ["events"],
        """<p>Посчитайте число событий по <code>user_id</code>. Из-за <code>user_id=1</code> одна задача обрабатывает 120 000 строк, остальные — по ~30. Сделайте двухступенчатую агрегацию с солью.</p>""",
        [
            "Сначала добавьте случайную соль <code>0..15</code> к ключу.",
            "Сгруппируйте по <code>(user_id, salt)</code>, затем просуммируйте по <code>user_id</code>.",
            "AQE skew join не помогает для groupBy — нужна собственная схема.",
        ],
        """<pre><code class="language-python">from pyspark.sql import functions as F

events = spark.read.parquet("hdfs://namenode:9000/data/tasks/events")
SALT = 16

salted = events.withColumn("salt", (F.rand() * SALT).cast("int"))

partial = salted.groupBy("user_id", "salt").count()   # маленькие группы
final = partial.groupBy("user_id").agg(F.sum("count").alias("events"))

final.orderBy(F.desc("events")).show(5)</code></pre>
<p><b>Почему:</b> соль разбивает горячий ключ на 16 подгрупп, и агрегация распределяется по задачам. Вторая ступень суммирует 16 строк на пользователя — это дешево. Альтернатива — отдельно обработать горячий ключ и объединить результат.</p>""",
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
