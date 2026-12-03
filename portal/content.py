"""Контент портала: продукты, таблицы, задачи, подсказки и решения."""

PRODUCTS = [
    {
        "id": "airflow",
        "name": "Airflow",
        "role": "Оркестратор",
        "description": "DAG spark_hdfs_demo, spark_hdfs_demo_yarn и 6 инцидентов: логи, запуски, диагностика.",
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
        "rows": "60 000",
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
        "rows": "30 000 000, 3 партиции dt",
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
        "rows": "60 000 000, 3 партиции dt",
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
        "rows": "60 000 000, 200 файлов",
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
<p><b>Польза.</b> AQE skew join делит перекошенную партицию на более мелкие; salting — более грубо, но надёжно распределяет горячий ключ на N подгрупп.</p>
<p><b>Когда.</b> Только если join реально идёт через shuffle (<code>SortMergeJoin</code>/<code>ShuffledHashJoin</code>) и в Spark UI <code>max task time</code> в разы больше медианы. Если Spark выбрал <code>BroadcastHashJoin</code>, перекоса для AQE нет: маленькая сторона копируется на executors.</p>
<p><b>По умолчанию.</b> <code>spark.sql.adaptive.enabled</code> и <code>skewJoin.enabled</code> уже <code>true</code>, но skew join срабатывает только когда партиция больше <code>skewedPartitionThresholdInBytes</code> (256 МБ) и больше медианы в <code>skewedPartitionFactor</code> (5) раз. Salting — ручной приём, когда этих условий нет или AQE не вытягивает.</p>
<p><b>Подсказка.</b> Сначала проверьте <code>explain(\"formatted\")</code>: <code>BroadcastHashJoin</code> или <code>SortMergeJoin</code>. Для broadcast-плана AQE skew join не применим — увеличьте обе стороны или отключите auto-broadcast. Для sort-merge проверьте распределение ключей и порог 256 МБ; соль добавляйте только к большой стороне, а на второй ступени группируйте без неё.</p>
""",
    "py-small-files": """
<p><b>Что это.</b> Много файлов размером меньше блока HDFS: в стенде 200 файлов на 60 000 000 строк.</p>
<p><b>Зачем.</b> Каждый файл — отдельная задача чтения и открытие HDFS; метаданные и планирование начинают стоить больше самих данных.</p>
<p><b>Польза.</b> Compaction до нескольких крупных файлов уменьшает число задач и ускоряет чтение.</p>
<p><b>Когда.</b> Таблица собрана из сотен мелких файлов или пишется много партиций.</p>
<p><b>По умолчанию.</b> Само не происходит: <code>repartition</code>/<code>coalesce</code> или отдельная compaction-джоба.</p>
<p><b>Подсказка.</b> Уменьшайте число файлов под размер блока HDFS (~128 МБ), а не в один файл: <code>repartition(1)</code> соберёт всю запись в одну задачу и может упасть по памяти. Много мелких файлов ещё и нагружает NameNode.</p>
""",
    "py-broadcast-join": """
<p><b>Что это.</b> Broadcast join копирует маленькую таблицу на каждый executor и убирает shuffle большой таблицы.</p>
<p><b>Зачем.</b> Sort-merge join перемешивает обе стороны; для 1 000 000 users это лишняя работа.</p>
<p><b>Польза.</b> Меньше shuffle, быстрее join; цена — память на копию.</p>
<p><b>Когда.</b> Таблица заведомо влезает в память (обычно до 10 МБ); явный <code>broadcast()</code> — если статистика врёт или порог не сработал.</p>
<p><b>По умолчанию.</b> <code>autoBroadcastJoinThreshold</code> = 10 МБ, Spark выбирает сам; принудительный broadcast может привести к OOM.</p>
<p><b>Подсказка.</b> Broadcast копируется на драйвер и каждый executor, поэтому «маленькая» таблица должна влезать в память с запасом. При OOM уберите явный <code>broadcast()</code> или понизьте <code>autoBroadcastJoinThreshold</code>; AQE может сам заменить sort-merge на broadcast по фактическому размеру.</p>
""",
    "py-partition-pruning": """
<p><b>Что это.</b> Партиционирование раскладывает данные по каталогам (<code>dt=...</code>), pruning читает только нужные каталоги.</p>
<p><b>Зачем.</b> Без pruning запрос по одному дню читает все дни.</p>
<p><b>Польза.</b> Меньше I/O и задач; на больших таблицах — кратная экономия.</p>
<p><b>Когда.</b> Фильтр по колонке партиции, без функций над ней.</p>
<p><b>По умолчанию.</b> Работает автоматически, если фильтр по <code>dt</code>; <code>to_date(ts)</code> ломает pruning.</p>
<p><b>Подсказка.</b> Проверяйте <code>PartitionFilters</code> в <code>explain()</code>: <code>cast(dt as date)</code>, <code>to_date(ts)</code> и <code>where dt like ...</code> могут отключить pruning. Тысячи мелких каталогов-партиций тоже вредят — держите разумное число.</p>
""",
    "py-column-pruning": """
<p><b>Что это.</b> Parquet хранит колонки отдельно; column pruning читает только выбранные.</p>
<p><b>Зачем.</b> Тянуть все колонки — лишние байты и память.</p>
<p><b>Польза.</b> Меньше I/O, особенно на широких таблицах.</p>
<p><b>Когда.</b> Всегда выбирайте нужные колонки до join/агрегации.</p>
<p><b>По умолчанию.</b> Catalyst отсекает неиспользуемые колонки сам, если они не нужны плану; <code>select("*")</code> и RDD-путь тянут больше.</p>
<p><b>Подсказка.</b> Pruning работает для колоночных форматов (Parquet/ORC), но не для CSV/JSON. UDF, которым нужна вся строка, и <code>toPandas()</code> тоже тянут лишние колонки; смотрите <code>ReadSchema</code> в <code>explain("formatted")</code>.</p>
""",
    "py-udf-native": """
<p><b>Что это.</b> Python UDF выполняет функцию в Python-процессе, а не в JVM.</p>
<p><b>Зачем.</b> Catalyst не видит внутрь UDF и не может оптимизировать; каждая строка сериализуется.</p>
<p><b>Польза.</b> Встроенные <code>upper/trim/regexp</code> работают в JVM и участвуют в codegen.</p>
<p><b>Когда.</b> Если операцию можно выразить функциями <code>pyspark.sql.functions</code>.</p>
<p><b>По умолчанию.</b> UDF никогда не оптимизируется; это ручная замена.</p>
<p><b>Подсказка.</b> Если без Python не обойтись, используйте <code>pandas_udf</code> с Arrow (<code>spark.sql.execution.arrow.pyspark.enabled=true</code>) — она векторизована и быстрее обычной UDF. Всегда задавайте тип возврата и обрабатывайте <code>NULL</code>, иначе получите ошибку или потеряете строки.</p>
""",
    "py-cache-reuse": """
<p><b>Что это.</b> <code>cache()</code>/<code>persist()</code> сохраняет результат DataFrame в памяти/на диске executor-ов.</p>
<p><b>Зачем.</b> Повторные actions без cache заново читают HDFS и пересчитывают план.</p>
<p><b>Польза.</b> Второй и последующие проходы быстрее.</p>
<p><b>Когда.</b> DataFrame используется 2+ раза; данных хватает в памяти.</p>
<p><b>По умолчанию.</b> Выключено; первый action материализует cache, <code>unpersist()</code> освобождает.</p>
<p><b>Подсказка.</b> <code>cache()</code> ленивый: данные материализуются только на первом action. При нехватке памяти Spark вытесняет блоки, и повторный проход снова читает HDFS; смотрите Storage в Spark UI и не забывайте <code>unpersist()</code>.</p>
""",
    "py-aqe-coalesce": """
<p><b>Что это.</b> AQE перестраивает план после shuffle и склеивает мелкие партиции.</p>
<p><b>Зачем.</b> При <code>shuffle.partitions=200</code> на маленький результат появляются сотни почти пустых задач.</p>
<p><b>Польза.</b> Меньше задач и overhead планировщика.</p>
<p><b>Когда.</b> Много мелких партиций после shuffle; размер данных меняется от запуска к запуску.</p>
<p><b>По умолчанию.</b> <code>adaptive.enabled</code> и <code>coalescePartitions.enabled</code> уже <code>true</code>; выключать нужно только для baseline.</p>
<p><b>Подсказка.</b> AQE вмешивается только после shuffle; на первом scan и до обмена данными он не поможет. Смотрите <code>AdaptiveSparkPlan</code> и число задач в Spark UI; <code>advisoryPartitionSizeInBytes</code> (64 МБ) задаёт целевой размер склеенных партиций.</p>
""",
    "py-join-order": """
<p><b>Что это.</b> Pre-aggregation — свернуть большую таблицу до join, а не после.</p>
<p><b>Зачем.</b> В shuffle уходит меньше строк; join получает уже сжатый вход.</p>
<p><b>Польза.</b> Меньше сеть, память и время стадии.</p>
<p><b>Когда.</b> После join всё равно нужна агрегация, а ключей в разы меньше строк.</p>
<p><b>По умолчанию.</b> Само не делается: CBO и join reorder в Spark 3.3 выключены, шаг ручной.</p>
<p><b>Подсказка.</b> Сворачивать можно только разложимые агрегаты: <code>sum/count/min/max</code>. Для <code>avg</code> храните <code>sum</code> и <code>count</code>, а <code>countDistinct</code> так не обобщается. Фильтр по дате применяйте до join, иначе pre-aggregation потеряет смысл.</p>
""",
    "py-repartition-coalesce": """
<p><b>Что это.</b> <code>coalesce</code> уменьшает число партиций без shuffle, <code>repartition</code> — с shuffle; <code>spark.sql.shuffle.partitions</code> задаёт число партиций после groupBy/join.</p>
<p><b>Зачем.</b> Управлять числом файлов, равномерностью и параллелизмом shuffle.</p>
<p><b>Польза.</b> Coalesce дешевле; repartition даёт ровные файлы; меньше shuffle-партиций — меньше пустых задач.</p>
<p><b>Когда.</b> Перед записью, после сильного фильтра или при мелких партициях после shuffle.</p>
<p><b>По умолчанию.</b> <code>shuffle.partitions</code> = 200, AQE coalesce уже <code>true</code>; <code>repartition</code>/<code>coalesce</code> — ручной выбор.</p>
<p><b>Подсказка.</b> <code>coalesce</code> не умеет увеличивать число партиций и может оставить перекос; <code>repartition</code> делает полный shuffle. Для ровных файлов по диапазону есть <code>repartitionByRange</code>, а целевой размер файла — около 128 МБ.</p>
""",
    "py-parquet-vs-orc": """
<p><b>Что это.</b> Parquet и ORC — колоночные форматы хранения: данные лежат по колонкам, а не по строкам.</p>
<p><b>Зачем.</b> Читать только нужные колонки, хранить типы и статистику, сжимать данные; Spark и Hive умеют читать оба.</p>
<p><b>Польза.</b> Меньше I/O и лучший compression; на одних и тех же данных размер и скорость чтения различаются.</p>
<p><b>Когда.</b> Parquet — дефолт Spark и экосистемы Delta/Iceberg; ORC — если стек Hive или нужен меньший файл/другая компрессия. Выбор подтверждают замером на своих данных.</p>
<p><b>По умолчанию.</b> Spark пишет Parquet (<code>snappy</code>); ORC — только явным <code>.orc()</code>; автоматической конвертации между форматами нет.</p>
<p><b>Подсказка.</b> Сравнивайте при одинаковом кодеке: Parquet по умолчанию <code>snappy</code>, ORC — <code>zlib</code>; разница в размере может быть из-за компрессии, а не формата. Проверяйте также predicate pushdown, число файлов и поддержку в вашем стеке (Delta/Iceberg/Hive).</p>
""",
    "py-collect-antipattern": """
<p><b>Что это.</b> <code>collect()</code> выполняет job и собирает все строки результата в один массив в JVM драйвера; PySpark затем конвертирует его в Python-объекты.</p>
<p><b>Зачем.</b> Только для маленького результата, который действительно нужен локально. Драйвер — один процесс, а не распределённый кластер: весь объём едет по сети в одну JVM.</p>
<p><b>Польза.</b> Для 5–100 строк удобно. Для 60 000 000 строк — <code>OutOfMemoryError: Java heap space</code>, <code>GC overhead limit exceeded</code> или отказ по <code>spark.driver.maxResultSize</code> (по умолчанию 1 ГБ).</p>
<p><b>Когда.</b> Вместо <code>collect()</code>: <code>take(n)</code>/<code>show(n)</code>, <code>groupBy</code> + <code>limit</code>, запись результата в HDFS/Parquet. <code>toPandas()</code> тоже тянет все строки в драйвер и часто падает ещё раньше.</p>
<p><b>По умолчанию.</b> Защиты от объёма нет: <code>spark.driver.maxResultSize=1g</code> ограничивает суммарный сериализованный результат, но не спасает от OOM при конвертации в Python. <code>spark.driver.memory</code> — это JVM драйвера; в client mode она живёт в контейнере Airflow/Jupyter, а не на воркере.</p>
<p><b>Подсказка.</b> Увеличивать <code>spark.driver.memory</code> для 60 млн строк бессмысленно: результат всё равно не помещается в один процесс. Если нужен весь результат — пишите его в HDFS и читайте downstream-задачей, а в драйвер забирайте только агрегат или <code>take(n)</code>.</p>
""",
    "py-groupby-skew": """
<p><b>Что это.</b> Перекос ключей в <code>groupBy</code>: один ключ даёт большинство строк.</p>
<p><b>Зачем.</b> Одна задача обрабатывает hot key, остальные простаивают.</p>
<p><b>Польза.</b> Соль разбивает ключ на N подгрупп, вторая ступень суммирует.</p>
<p><b>Когда.</b> <code>max task time</code> сильно больше медианы в стадии агрегации.</p>
<p><b>По умолчанию.</b> AQE skew join помогает join, но не <code>groupBy</code>; salting — вручную.</p>
<p><b>Подсказка.</b> Salting двухступенчатый: <code>concat(key, salt)</code> → <code>groupBy</code> → <code>groupBy(key)</code>; соль не должна попасть в финальный ключ. <code>NULL</code> и пустые ключи часто и есть горячая партиция — их лучше отфильтровать или заменить случайным суффиксом.</p>
""",
    "py-session-config": """
<p><b>Что это.</b> Конфиги Spark-сессии: сколько executor-ов, по сколько ядер и памяти, сколько shuffle-партиций.</p>
<p><b>Зачем.</b> Один и тот же код на 2×1 ГБ и 1×2 ГБ работает по-разному: больше executor-ов — параллелизм, больше памяти — меньше spill.</p>
<p><b>Польза.</b> Под задачу выбирается баланс CPU/памяти; видно, когда воркер не может выделить запрошенное.</p>
<p><b>Когда.</b> Перед запуском тяжёлого job; после изменения размера данных.</p>
<p><b>По умолчанию.</b> <code>spark.executor.memory/cores/instances</code> — статические, только при создании SparkSession/spark-submit; <code>spark.sql.shuffle.partitions</code> и AQE — runtime, меняются через <code>spark.conf.set</code>. Воркер стенда — 4 ядра/4 ГБ; executor просит memory + overhead, поэтому 4×1 ГБ не влезут.</p>
<p><b>Подсказка.</b> В standalone число executor-ов ограничивают <code>spark.cores.max</code> и <code>spark.executor.cores</code>, а <code>spark.executor.instances</code> — настройка YARN. Память executor-а — это <code>spark.executor.memory</code> + <code>memoryOverhead</code>; драйверу в client mode нужен ещё <code>spark.driver.memory</code>.</p>
""",
    "yarn-app-accepted": """
<p><b>Что это.</b> ACCEPTED — RM принял приложение, но AM-контейнер ещё не выделен.</p>
<p><b>Зачем.</b> YARN ждёт ресурсы; это не падение, а очередь.</p>
<p><b>Польза.</b> Понимание, что чинить: лимит очереди, запрос памяти или AM-percent.</p>
<p><b>Когда.</b> Запрос больше <code>maximum-allocation-mb</code> или очередь заполнена.</p>
<p><b>По умолчанию.</b> CapacityScheduler, очередь <code>default</code>; лимиты в <code>yarn-site.xml</code>/<code>capacity-scheduler.xml</code>.</p>
<p><b>Подсказка.</b> Смотрите <code>yarn application -list -appStates ACCEPTED</code> и <code>yarn queue -status default</code>: причиной может быть не очередь, а запрос памяти больше <code>maximum-allocation-mb</code> или лимит AM-контейнеров.</p>
""",
    "yarn-memory-killed": """
<p><b>Что это.</b> Exit code 137 = SIGKILL, чаще всего YARN убил контейнер по памяти.</p>
<p><b>Зачем.</b> JVM+Python вышли за physical limit контейнера.</p>
<p><b>Польза.</b> Понять, что проблема в памяти, а не в коде/данных.</p>
<p><b>Когда.</b> <code>executor.memory + memoryOverhead</code> больше выделенного контейнера.</p>
<p><b>По умолчанию.</b> Проверка памяти включена; в стенде pmem-check выключен, но диагностика та же.</p>
<p><b>Подсказка.</b> 137 — это SIGKILL, 143 — SIGTERM; для PySpark память держат и JVM, и Python-воркеры. Смотрите <code>yarn logs -applicationId ... | grep -i -E "killed|memory"</code> и поднимайте <code>spark.executor.memoryOverhead</code>, а не только <code>executor.memory</code>.</p>
""",
    "yarn-am-exit-1": """
<p><b>Что это.</b> ApplicationMaster — контейнер, который запускает драйвер и просит ресурсы.</p>
<p><b>Зачем.</b> Если AM упал, приложение не стартует, даже если данные и код целы.</p>
<p><b>Польза.</b> Логи AM показывают причину: конфиг, classpath, права.</p>
<p><b>Когда.</b> <code>HADOOP_CONF_DIR</code> не проброшен или не найден <code>yarn-site.xml</code>.</p>
<p><b>По умолчанию.</b> AM запускает YARN; клиент должен передать конфиг и env.</p>
<p><b>Подсказка.</b> Причина видна в логах AM: <code>yarn logs -applicationId &lt;id&gt; | head -100</code>. Проверьте <code>HADOOP_CONF_DIR</code>, <code>spark.yarn.am.memory</code>, classpath и права на staging; клиент должен передать конфиг в контейнер.</p>
""",
    "yarn-staging-permission": """
<p><b>Что это.</b> Spark загружает jars и файлы приложения в HDFS staging-каталог.</p>
<p><b>Зачем.</b> Executors должны получить код и зависимости.</p>
<p><b>Польза.</b> Понять <code>Permission denied</code> до запуска задач.</p>
<p><b>Когда.</b> Каталог принадлежит другому пользователю или недоступен на запись.</p>
<p><b>По умолчанию.</b> Staging в <code>/user/&lt;user&gt;</code> или <code>spark.yarn.stagingDir</code>; права проверяются от имени запускающего.</p>
<p><b>Подсказка.</b> Проверьте владельца и права: <code>hdfs dfs -ls -d /user/&lt;user&gt; /tmp/spark-staging</code>. Каталог должен быть записываем для пользователя, от которого запускается приложение; <code>spark.yarn.stagingDir</code> задаёт другой путь.</p>
""",
    "yarn-node-unhealthy": """
<p><b>Что это.</b> NodeManager проверяет диски/память и может пометить узел UNHEALTHY.</p>
<p><b>Зачем.</b> RM перестаёт давать на нём контейнеры; приложение ждёт ресурсы.</p>
<p><b>Польза.</b> Логи NM показывают, что именно не так: место, local-dirs, процесс.</p>
<p><b>Когда.</b> Мало свободного места или ошибка health-checker.</p>
<p><b>По умолчанию.</b> Проверка включена; порог задаётся <code>disk-health-checker</code>.</p>
<p><b>Подсказка.</b> Узел и причину показывают <code>yarn node -list -states UNHEALTHY</code> и логи NodeManager; чаще всего кончилось место в <code>yarn.nodemanager.local-dirs</code>/<code>log-dirs</code> или сломались права на каталоги.</p>
""",
    "yarn-executor-lost": """
<p><b>Что это.</b> Executor потерян: контейнер умер или узел перестал отвечать.</p>
<p><b>Зачем.</b> Spark пересчитывает задачи, но время растёт; нужно понять причину.</p>
<p><b>Польза.</b> Различие <code>Node lost</code> (инфраструктура) и <code>ExecutorLostFailure</code> (контейнер/память).</p>
<p><b>Когда.</b> OOM, network, падение NM.</p>
<p><b>По умолчанию.</b> Spark ретраит задачи; диагностика — по NM logs и <code>yarn_containers</code>.</p>
<p><b>Подсказка.</b> Смотрите exit code контейнера: 137 — память/OOM kill, 143 — штатное завершение, потеря узла — инфраструктура. <code>yarn logs -applicationId ...</code> и <code>yarn_containers</code> помогают отличить память от сети.</p>
""",
    "yarn-queue-full": """
<p><b>Что это.</b> CapacityScheduler делит ресурсы очереди между приложениями.</p>
<p><b>Зачем.</b> Новые AM не стартуют, пока в очереди нет ресурсов.</p>
<p><b>Польза.</b> Настроить capacity/maximum-capacity и AM-percent.</p>
<p><b>Когда.</b> Очередь 100% или исчерпан лимит AM-контейнеров.</p>
<p><b>По умолчанию.</b> Очередь <code>default</code>; лимиты в <code>capacity-scheduler.xml</code>.</p>
<p><b>Подсказка.</b> <code>yarn queue -status default</code> показывает capacity/maximum-capacity и used. Если очередь свободна, проверьте лимит AM-контейнеров и <code>maximum-allocation-mb</code>: ждать или менять capacity — разные решения.</p>
""",
    "yarn-wrong-master": """
<p><b>Что это.</b> <code>--master</code> выбирает resource manager: standalone, YARN или local.</p>
<p><b>Зачем.</b> Приложение, отправленное в standalone, не появится в YARN.</p>
<p><b>Польза.</b> Искать приложение в правильном UI и не ждать его в чужом.</p>
<p><b>Когда.</b> В команде остался <code>spark://...</code>, а кластер YARN.</p>
<p><b>По умолчанию.</b> Master надо задавать явно; в Airflow connection <code>spark_yarn</code> с host <code>yarn</code>.</p>
<p><b>Подсказка.</b> Проверьте фактический master в логе Spark: <code>--master yarn</code> против <code>spark://...</code>. В Airflow connection host должен быть <code>yarn</code> без порта; после смены master ищите приложение в UI соответствующего менеджера.</p>
""",
    "airflow-oom": """
<p><b>Что это.</b> OOM (Out Of Memory) — процесс задачи упёрся в лимит памяти и был убит. В Airflow это чаще всего <code>Task exited with return code 137</code>, <code>Killed</code> или <code>MemoryError</code> в логе.</p>
<p><b>Зачем.</b> Airflow покажет только красный квадрат и failed; причину нужно искать в логе Task Instance и в памяти контейнера, где эта задача реально выполнялась.</p>
<p><b>Польза.</b> Понимание, кого именно убило: процесс задачи, JVM драйвера Spark или executor, — от этого зависит лечение.</p>
<p><b>Когда.</b> Задача читает/собирает слишком много данных, <code>collect()</code> тянет всё в драйвер, или Spark-исполнителю не хватает <code>memoryOverhead</code>.</p>
<p><b>По умолчанию.</b> В стенде LocalExecutor выполняет задачи внутри контейнера <code>airflow-scheduler</code>; отдельного memory-лимита на задачу нет. <code>execution_timeout</code> ограничивает время, но не память.</p>
<p><b>Подсказка.</b> Сначала откройте лог и найдите маркер <code>137</code>/<code>Killed</code>/<code>MemoryError</code>. Затем посмотрите <code>docker stats --no-stream $(docker compose ps -q airflow-scheduler)</code> и <code>docker compose logs airflow-scheduler</code>: если контейнер был убит целиком, это OOM хоста, а не только задачи.</p>
""",
    "airflow-skew": """
<p><b>Что это.</b> Перекос в Spark: один ключ (в стенде <code>user_id=1</code>) даёт большинство строк, поэтому одна задача стадии работает в разы дольше остальных.</p>
<p><b>Зачем.</b> Airflow-график покажет, что task идёт часы, но не покажет, какая именно Spark-стадия виновата; для этого нужен Spark UI.</p>
<p><b>Польза.</b> Видно разницу между «медленным кодом» и «перекосом»: max task time в разы больше медианы, а shuffle read одной задачи — почти весь объём.</p>
<p><b>Когда.</b> Долгая задача — Spark job, внутри <code>groupBy</code>/join по ключу с неравномерным распределением; помогают salting, pre-aggregation и настройки AQE.</p>
<p><b>По умолчанию.</b> <code>spark.sql.adaptive.enabled</code> и <code>skewJoin.enabled</code> уже <code>true</code>; AQE помогает join, но <code>groupBy</code> с одним горячим ключом всё равно требует salting.</p>
<p><b>Подсказка.</b> Смотрите не общее время, а Gantt и Spark UI: <code>max task time</code> против медианы и размер shuffle read. Если горячий ключ один, сначала попробуйте pre-aggregation, затем salting — увеличение памяти само перекос не лечит.</p>
""",
    "airflow-zombie": """
<p><b>Что это.</b> Zombie task — Task Instance, который числится <code>running</code>, но scheduler давно не получал от него heartbeat и помечает задачу потерянной.</p>
<p><b>Зачем.</b> Такая задача держит слот, а DAG выглядит зависшим; без диагностики её перезапускают вслепую и получают тот же эффект.</p>
<p><b>Польза.</b> Понять, умер ли worker/контейнер, потерялась ли сеть или задача просто не уложилась в <code>scheduler_zombie_task_threshold</code>.</p>
<p><b>Когда.</b> Задача висит в <code>running</code> дольше порога, в scheduler-логах есть <code>Task became zombie</code>, а в Task Instance нет свежего heartbeat.</p>
<p><b>По умолчанию.</b> Порог задаёт <code>[scheduler] scheduler_zombie_task_threshold</code> (обычно 300 секунд); при потере heartbeat scheduler переводит задачу в failed и освобождает слот.</p>
<p><b>Подсказка.</b> Смотрите <code>docker compose logs airflow-scheduler | grep -i zombie</code> и Task Instance Details. Лечите причину — <code>execution_timeout</code>, heartbeat, падение worker-а, — а не только нажимайте Clear.</p>
""",
    "airflow-retry": """
<p><b>Что это.</b> Retry — повторный запуск упавшей задачи по <code>retries</code>/<code>retry_delay</code>. Retry storm — когда одна и та же постоянная ошибка повторяется много раз и маскируется под «временный сбой».</p>
<p><b>Зачем.</b> Retries полезны для сети и временной недоступности, но бесполезны для OOM, ошибки кода и неверных данных.</p>
<p><b>Польза.</b> По номерам попыток и одинаковому логу видно, что проблема не исчезает; можно снизить число попыток и добавить backoff.</p>
<p><b>Когда.</b> В Task Instance <code>Try number</code> больше 1, а ошибка в логах повторяется слово в слово; или retries стоят «на всякий случай» без анализа.</p>
<p><b>По умолчанию.</b> <code>retries=0</code>; при включении работают <code>retry_delay</code>, <code>retry_exponential_backoff</code> и <code>max_retry_delay</code>. Task должна быть идемпотентной, иначе повторы создадут дубли.</p>
<p><b>Подсказка.</b> Сравните логи попыток 1–4: если текст одинаковый, retries не помогут. Оставьте 1–2 попытки с backoff, а постоянную ошибку чините в источнике; для OOM и skew retries только тратят время.</p>
""",
    "airflow-pool": """
<p><b>Что это.</b> Pool — именованный лимит слотов Airflow. Задачи с <code>pool="etl_slots"</code> не могут выполняться, пока в пуле нет свободного слота, и стоят в <code>queued</code>.</p>
<p><b>Зачем.</b> Пул защищает кластер от одновременного запуска слишком многих тяжёлых задач; но при неверном размере он выглядит как «зависший DAG».</p>
<p><b>Польза.</b> Понимание разницы: задача не упала и не выполняется — она ждёт ресурс. Это видно в Admin → Pools и в состоянии Task Instance.</p>
<p><b>Когда.</b> В пуле <code>slots=1</code>, а задач с этим пулом несколько; или <code>pool_slots</code> задачи больше свободного остатка.</p>
<p><b>По умолчанию.</b> Задачи без пула идут в <code>default_pool</code>; лимит параллелизма LocalExecutor задаёт <code>AIRFLOW__CORE__PARALLELISM</code> (в стенде 8), но пул — отдельное ограничение.</p>
<p><b>Подсказка.</b> Смотрите <code>airflow pools list</code> и <code>airflow tasks states-for-dag-run ...</code>: <code>queued</code> — это не ошибка. Увеличьте <code>slots</code>, уменьшите <code>pool_slots</code> или разнесите задачи по времени.</p>
""",
    "airflow-sla": """
<p><b>Что это.</b> SLA — обещание, к какому времени задача должна завершиться. Airflow фиксирует <code>SLA miss</code>, если Task Instance не успел, но <b>не останавливает</b> задачу.</p>
<p><b>Зачем.</b> Успешный статус задачи и нарушенный SLA — разные вещи; без просмотра SLA Misses можно не заметить, что отчёт опоздал.</p>
<p><b>Польза.</b> Видно, какие задачи систематически не укладываются, и можно настроить алерты через <code>sla_miss_callback</code>.</p>
<p><b>Когда.</b> Задача идёт дольше <code>sla</code>, upstream задержался или расписание поставлено нереалистично.</p>
<p><b>По умолчанию.</b> SLA задаётся у task через <code>sla=timedelta(...)</code>; проверка включается вместе с scheduler, а уведомления — только если настроен callback/email.</p>
<p><b>Подсказка.</b> Смотрите Browse → SLA Misses и Task Duration: сравните фактическое время с <code>sla</code>. Лечите причину задержки или ставьте реальный SLA; увеличивать <code>sla</code> до бесконечности — не диагностика.</p>
""",
}


TASKS = [
    _task(
        "py-skew-join",
        "pyspark",
        "medium",
        "Перекос в join: AQE включён, но нужен ли он",
        "Сначала проверьте, не стал ли join broadcast; если SortMergeJoin — измерьте перекос и условия срабатывания AQE.",
        ["events", "orders"],
        """<p>Соедините <code>events</code> и <code>orders</code> по <code>user_id</code>, посчитайте выручку по регионам. В <code>events</code> 60% строк — <code>user_id=1</code>.</p>
<p>Наивный сэмпл <b>1% events</b> (~600 000 строк) здесь ловушка: Spark видит маленькую сторону и выбирает <code>BroadcastHashJoin</code>. AQE skew join в таком плане не участвует — маленькая таблица копируется на executors, а не shuffle-ится. Поэтому сначала проверка:</p>
<ol>
<li>распределение ключей: <code>events.groupBy("user_id").count()</code>;</li>
<li>тип join в <code>explain("formatted")</code>: <code>BroadcastHashJoin</code> или <code>SortMergeJoin</code>;</li>
<li>если broadcast — увеличьте обе стороны (например, <code>events.sample(0.2)</code>, <code>orders.sample(0.1)</code>), чтобы получить настоящий shuffle-join.</li>
</ol>
<pre><code class="language-python">from pyspark.sql import functions as F

events = spark.read.parquet("hdfs://namenode:9000/data/tasks/events")
orders = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders")

events.groupBy("user_id").count().orderBy(F.desc("count")).show(5)

# ловушка: на 1% events Spark выберет BroadcastHashJoin
events.sample(0.01, seed=42).join(orders, "user_id").explain("formatted")

# рабочий вариант: обе стороны больше порога auto-broadcast
events_sample = events.sample(0.2, seed=42)
orders_sample = orders.sample(0.1, seed=42)
events_sample.join(orders_sample, "user_id").explain("formatted")</code></pre>""",
        [
            "Сначала посчитайте перекос: <code>max(count) / second_count</code> по <code>user_id</code>. Если горячий ключ один — перекос есть.",
            "Проверьте план: <code>BroadcastHashJoin</code> означает, что AQE skew join не применим; нужен <code>SortMergeJoin</code> с shuffle обеих сторон.",
            "AQE skew join срабатывает только при партиции > 256 МБ и > 5× медианы; на сэмпле порог часто не пройден — смотрите <code>isSkewJoin</code> в Spark UI.",
            "Если <code>isSkewJoin</code> так и не появился, для диагностики понизьте <code>skewedPartitionThresholdInBytes</code> до <code>16m</code> и <code>skewedPartitionFactor</code> до <code>2</code>, затем верните defaults.",
            "Salting — запасной вариант: <code>salt</code> к большой стороне, <code>explode</code> к маленькой; join по <code>user_id, salt</code>, вторая агрегация без соли.",
        ],
        """<p><b>1. Проверка перекоса.</b> Сначала убедитесь, что горячий ключ действительно один, а не «кажется».</p>
<pre><code class="language-python">import time
from pyspark.sql import functions as F

events = spark.read.parquet("hdfs://namenode:9000/data/tasks/events")
orders = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders")

keys = events.groupBy("user_id").count().orderBy(F.desc("count")).limit(5)
keys.show()
hot, second = [row["count"] for row in keys.limit(2).collect()]
print(f"hot={hot}, second={second}, ratio={hot / max(second, 1):.0f}x")</code></pre>
<p><b>2. Проверка плана — главный шаг.</b> На 1% events Spark выбирает <code>BroadcastHashJoin</code>: маленькая сторона копируется, а не shuffle-ится, поэтому AQE skew join просто не к чему применять.</p>
<pre><code class="language-python">events.sample(0.01, seed=42).join(orders, "user_id").explain("formatted")
# ищите BroadcastHashJoin — это ловушка, а не перекос</code></pre>
<p><b>3. Рабочий эксперимент.</b> Берём 20% events и 10% orders: обе стороны больше 10 МБ, Spark выбирает <code>SortMergeJoin</code>. <code>event_type</code> оставляем в агрегате, иначе column pruning сожмёт shuffle-партицию и перекос станет ещё менее заметным.</p>
<pre><code class="language-python">import time
from pyspark.sql import functions as F

events_sample = events.sample(0.2, seed=42)
orders_sample = orders.sample(0.1, seed=42)

def timed(label, action, repeat=3):
    samples = []
    for _ in range(repeat):
        start = time.perf_counter()
        action()
        samples.append(time.perf_counter() - start)
    print(f"{label}: min={min(samples):.2f}s, runs={[round(x, 2) for x in samples]}")

def run():
    return (events_sample.join(orders_sample, "user_id")
            .groupBy("region", "event_type")
            .agg(F.sum("qty").alias("revenue"))
            .count())

events_sample.join(orders_sample, "user_id").explain("formatted")  # SortMergeJoin

spark.conf.set("spark.sql.adaptive.enabled", "false")
timed("AQE off", run)

spark.conf.set("spark.sql.adaptive.enabled", "true")
timed("AQE on, defaults", run)</code></pre>
<p><b>4. Проверка условий AQE.</b> AQE skew join включается только если партиция больше <code>skewedPartitionThresholdInBytes</code> (256 МБ) и больше медианы в <code>skewedPartitionFactor</code> (5) раз. На сэмпле 20% порог по размеру часто не пройден, поэтому время может почти не меняться. Для диагностики временно понизьте порог и проверьте, появился ли <code>isSkewJoin=true</code> в Spark UI:</p>
<pre><code class="language-python">spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "16m")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "2")
timed("AQE on, low threshold", run)

# после эксперимента верните defaults
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256m")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")</code></pre>
<p><b>Что получилось на стенде.</b> Три прогона на 20% events / 10% orders: AQE off — min <b>6.81 с</b>, AQE on с defaults — <b>5.96 с</b>, с порогом 16 МБ — <b>5.89 с</b>. Разница небольшая: по времени нельзя понять, сработал ли именно skew join. Смотрите Spark UI → SQL → physical plan: если <code>SortMergeJoin</code> остался с <code>isSkewJoin=false</code>, значит порог не пройден, и AQE просто склеил партиции, а не разбил горячую.</p>
<p><b>Salting, если перекос остаётся.</b> Соль добавляется к большой стороне, маленькая размножается через <code>explode</code>; во второй агрегации соль уже не нужна. Это следующий шаг после проверки плана, а не замена ей.</p>
<pre><code class="language-python">SALT = 8

def run_salted():
    e = (events_sample
         .withColumn("salt", (F.rand(seed=42) * SALT).cast("int")))
    o = (orders.sample(0.02, seed=42)
         .withColumn("salt", F.explode(F.array([F.lit(i) for i in range(SALT)]))))
    return (e.join(o, ["user_id", "salt"])
             .groupBy("region", "event_type")
             .agg(F.sum("qty").alias("revenue"))
             .count())

timed("AQE + salting", run_salted)</code></pre>
<p><b>Почему:</b> «AQE включён» не значит «skew join сработал». Сначала проверяют тип join и распределение ключей, затем размер партиции и порог, и только потом добавляют соль. На 1% events оптимизировать нечего: Spark уже выбрал broadcast.</p>""",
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
<p><b>Почему:</b> 200 файлов — это 200 задач на чтение и лишние open/seek в HDFS; 8 файлов планируются быстрее. <code>coalesce</code> дешевле (без shuffle), но может оставить перекос; <code>repartition</code> дороже, зато ровнее. На 60 000 000 строк разница уже заметна, но число задач и метаданных уменьшается в 25 раз.</p>""",
    ),
    _task(
        "py-broadcast-join",
        "pyspark",
        "basic",
        "Broadcast join: автоматический и принудительный",
        "users — 1 000 000 строк, Spark уже broadcast-ит её сам; проверьте это и сравните с выключенным auto-broadcast.",
        ["orders", "users"],
        """<p>Соедините <code>orders</code> (30 000 000) с <code>users</code> (1 000 000). Сначала <b>не</b> добавляйте <code>broadcast()</code> и посмотрите план: Spark должен сам выбрать <code>BroadcastHashJoin</code>, потому что <code>users</code> меньше порога <code>spark.sql.autoBroadcastJoinThreshold</code> (10 МБ).</p>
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
<p><b>Что смотреть.</b> В плане <code>BroadcastHashJoin</code> + <code>BroadcastExchange</code> против <code>SortMergeJoin</code> + <code>Exchange</code>. На 30 000 000 строк разница уже заметна (несколько секунд); надёжнее смотреть на shuffle read/write в Spark UI и на повторяемость min из трёх прогонов.</p>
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
<p><b>Почему время может не улучшиться.</b> На 30 000 000 строк (около 570 МБ) полный скан и фильтр укладываются в 0.5–1.2 с: запуск задач и codegen стоят дороже, чем чтение двух лишних партиций. В замере вышло ~1.15 с против ~0.54 с, но в отдельном прогоне <code>pruned</code> может оказаться даже медленнее. Pruning — про объём чтения, а не про wall-clock на небольших данных.</p>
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
<p><b>Что смотреть.</b> С UDF в плане есть <code>BatchEvalPython</code>; с <code>upper/trim</code> — только Catalyst-выражения и code generation. На 30 000 000 строк разница уже заметна, на миллионах — кратной.</p>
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
<p><b>Что смотреть.</b> В Spark UI с выключенным AQE — 200 задач, большинство почти пустые; с AQE — меньшее число более крупных задач. На 60 000 000 строк разница уже заметна, но накладные расходы на планирование видны по числу задач.</p>
<p><b>Почему:</b> AQE пересчитывает план после shuffle и склеивает мелкие партиции до <code>advisoryPartitionSizeInBytes</code>. Ручной <code>shuffle.partitions=8</code> тоже работает, но это статическая догадка; AQE подстраивается под фактический размер данных.</p>""",
    ),
    _task(
        "py-join-order",
        "pyspark",
        "medium",
        "Pre-aggregation: свернуть большую сторону",
        "Сначала свернуть events по user_id, потом join с orders — меньше shuffle.",
        ["orders", "events"],
        """<p>Соедините <code>events</code> (60 000 000) и <code>orders</code> (30 000 000) по <code>user_id</code>, посчитайте выручку по регионам.</p>
<p>Для замера берём <b>один день</b> <code>dt = '2024-01-02'</code>: ~20 млн events и ~10 млн orders. Полный join 60 × 30 млн дал бы ~1.8 млрд пар и не влез бы в воркер.</p>
<p>Baseline соединяет сырые таблицы и агрегирует после join. Оптимизация — сначала свернуть <b>большую</b> сторону, <code>events</code>, до одного ряда на <code>user_id</code>, затем join с orders: на shuffle уходит ~1 млн строк вместо 20 млн.</p>
<pre><code class="language-python">events = spark.read.parquet("hdfs://namenode:9000/data/tasks/events").where("dt = '2024-01-02'")
orders = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders").where("dt = '2024-01-02'")

events.join(orders, "user_id").groupBy("region").sum("qty").count()</code></pre>
<p>На стенде это <b>11.7 с против 4.25 с</b> (один прогон, 30 млн orders / 60 млн events). Важно: свернуть orders по <code>(user_id, region)</code> — плохая идея, кардинальность остаётся высокой; на меньшем объёме такой вариант был медленнее baseline.</p>""",
        [
            "Сворачивайте большую сторону по ключу join: <code>events.groupBy(\"user_id\").count()</code>.",
            "Фильтр по <code>dt</code> применяйте до join и агрегации — это уменьшает вход.",
            "Сравните <code>Exchange</code> и shuffle read/write в плане и Spark UI.",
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

events = spark.read.parquet("hdfs://namenode:9000/data/tasks/events").where("dt = '2024-01-02'")
orders = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders").where("dt = '2024-01-02'")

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
<p><b>Что смотреть.</b> В плане baseline <code>Exchange</code> перевозит 20 000 000 событий за выбранный день; после pre-aggregation — ~1 000 000 строк <code>(user_id, count)</code>. В Spark UI сравните shuffle read/write и размер стадии join.</p>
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
<p><b>Что смотреть.</b> <code>coalesce</code> пишет без полного shuffle — быстрее, но файлы могут быть неравными; <code>repartition</code> делает shuffle и даёт ровные файлы. <code>shuffle.partitions=8</code> меняет число задач после groupBy, но не число файлов на диске. На дне в 10 млн строк разница уже видна; на реальных объёмах важен и write, и чтение.</p>
<p><b>Почему:</b> <code>coalesce</code> — narrow, без обмена данными между executor-ами; <code>repartition</code> — wide. <code>spark.sql.shuffle.partitions</code> задаёт число партиций для shuffle-операций; AQE может склеить их после факта. Три настройки решают разные задачи: раскладка файлов, равномерность и параллелизм shuffle.</p>""",
    ),
    _task(
        "py-parquet-vs-orc",
        "pyspark",
        "basic",
        "Parquet vs ORC: размер и чтение",
        "Один день orders в двух форматах: сравните размер, запись и чтение.",
        ["orders"],
        """<p>Возьмите заказы за <code>2024-01-02</code> (10 млн строк), запишите их в Parquet и ORC в два новых каталога и сравните:</p>
<ol>
<li>размер на диске;</li>
<li>время записи;</li>
<li>время чтения и одинаковость результата.</li>
</ol>
<p>На стенде один прогон дал: Parquet <b>190.2 МБ</b>, ORC <b>160.6 МБ</b>; запись 5.20 против 5.26 с; чтение 0.55 против 1.07 с. ORC компактнее, но в этом прогоне читался медленнее — результат зависит от данных, компрессии и версии, поэтому не считайте его универсальным.</p>""",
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
        "collect() на 60 000 000 строк",
        "Не тяните всю таблицу в драйвер; агрегируйте на кластере.",
        ["events"],
        """<p>Полная таблица — 60 000 000 строк. Для эксперимента берём <b>1%</b> (~600 000), иначе <code>collect()</code> почти наверняка уронит драйвер. Перепишите без <code>collect()</code>.</p>
<pre><code class="language-python">events = spark.read.parquet("hdfs://namenode:9000/data/tasks/events").sample(0.01, seed=42)
rows = events.collect()
from collections import Counter
Counter(r.event_type for r in rows).most_common(5)</code></pre>""",
        [
            "<code>groupBy(...).count().orderBy(desc(...)).limit(5)</code> выполняется на executor-ах.",
            "<code>take(5)</code> забирает только 5 строк, а не всю таблицу.",
            "Драйвер имеет ограниченную память; 60 000 000 строк collect() не переживёт.",
            "<code>collect()</code> едет в JVM драйвера, а PySpark ещё и конвертирует строки в Python-объекты — память расходуется дважды.",
            "<code>spark.driver.maxResultSize</code> (1 ГБ) может упасть раньше OOM: <code>Total size of serialized results ... is bigger than ...</code>.",
            "Увеличивать <code>spark.driver.memory</code> для 60 млн строк — не решение: результат не помещается в один процесс.",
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
<p><b>Что смотреть.</b> В первом варианте все ~600 000 строк из <code>sample(0.01)</code> едут в JVM драйвера и конвертируются в Python; во втором по сети приходят 3–5 агрегированных строк. Уже на этом сэмпле видна разница по памяти, а полные 60 000 000 строк дадут <code>OutOfMemoryError</code> драйвера или ошибку <code>maxResultSize</code>.</p>
<p><b>Почему:</b> <code>collect()</code> — барьер, который стягивает весь результат в драйвер. Агрегация <code>groupBy</code> выполняется распределённо, а <code>limit(5)</code> забирает только верхушку. Если нужно посмотреть данные — <code>take(5)</code>/<code>show(5)</code>, а не <code>collect()</code>.</p>""",
    ),
    _task(
        "py-groupby-skew",
        "pyspark",
        "hard",
        "Перекос в groupBy по горячему ключу",
        "user_id=1 даёт 60% событий; одна задача groupBy тянет всё.",
        ["events"],
        """<p>Посчитайте число событий по <code>user_id</code>. Из-за <code>user_id=1</code> одна задача обрабатывает 36 000 000 строк, остальные — по ~24. Сделайте двухступенчатую агрегацию с солью.</p>""",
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
<p><b>Что смотреть.</b> В Spark UI у <code>groupBy raw</code> одна задача обрабатывает ~36 000 000 строк, остальные — десятки. После соли задачи выравниваются, появляется вторая маленькая агрегация. На 60 000 000 строк общее время может почти не измениться; смысл — убрать одну «тяжёлую» задачу, которая на реальных объёмах определяет длительность стадии.</p>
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
    _task(
        "airflow-oom",
        "airflow",
        "basic",
        "Task упал с exit code 137: OOM",
        "В DAG уже есть исторический запуск: найдите лог, определите, что убило задачу, и что менять.",
        [],
        """<p>DAG <code>airflow_oom_incident</code> уже содержит исторический запуск <code>manual__2026-12-03T06:00:00+00:00</code>: задача <code>run_memory_hungry_job</code> упала. Ждать выполнения не нужно.</p>
<p>Откройте Grid, найдите упавший task и прочитайте его лог. Ответьте: это OOM процесса задачи, JVM драйвера Spark или ошибка кода? Что нужно изменить, чтобы задача перестала падать?</p>""",
        [
            "UI: <code>http://localhost:8080/dags/airflow_oom_incident/grid</code> → красный квадрат → Logs.",
            "CLI: <code>docker compose exec airflow-scheduler cat /opt/airflow/logs/dag_id=airflow_oom_incident/run_id=manual__2026-12-03T06:00:00+00:00/task_id=run_memory_hungry_job/attempt=1.log</code>.",
            "Ищите в логе <code>137</code>, <code>Killed</code>, <code>MemoryError</code>; проверьте память контейнера <code>docker stats --no-stream $(docker compose ps -q airflow-scheduler)</code>.",
        ],
        """<p><b>1. Куда перейти.</b> Откройте <code>http://localhost:8080/dags/airflow_oom_incident/grid</code>. В строке запуска <code>manual__2026-12-03T06:00:00+00:00</code> нажмите на красный квадрат <code>run_memory_hungry_job</code> → <b>Logs</b>. Там же <b>Task Instance Details</b>: State, Try Number, Duration, Hostname.</p>
<p><b>2. Что смотреть.</b> В логе должны быть маркеры <code>MemoryError</code>, <code>Killed</code> и <code>Task exited with return code 137</code>. Это не «временная ошибка»: процессу не хватило памяти.</p>
<pre><code class="language-bash">docker compose exec airflow-scheduler airflow tasks states-for-dag-run \\
  airflow_oom_incident manual__2026-12-03T06:00:00+00:00
docker compose exec airflow-scheduler cat \\
  "/opt/airflow/logs/dag_id=airflow_oom_incident/run_id=manual__2026-12-03T06:00:00+00:00/task_id=run_memory_hungry_job/attempt=1.log" \\
  | tail -40
docker stats --no-stream $(docker compose ps -q airflow-scheduler)</code></pre>
<p><b>3. Что изменить.</b> Для этой задачи — не тянуть 60 млн строк в один процесс: читать агрегат, брать <code>sample</code> или писать результат в HDFS. Для реального Spark-джоба проверьте <code>spark.driver.memory</code> и <code>spark.executor.memoryOverhead</code>; для тяжёлых задач увеличьте память контейнера или вынесите выполнение в YARN. <code>retries</code> здесь не помогут: повтор снова упрётся в тот же лимит.</p>
<p><b>Почему:</b> 137 — код SIGKILL, а не обычное исключение Python. Airflow лишь фиксирует failed; причину нужно искать в логе и в памяти процесса/контейнера.</p>""",
    ),
    _task(
        "airflow-skew",
        "airflow",
        "medium",
        "Task идёт 1 ч 52 мин: skew в Spark",
        "Найдите перекошенную стадию в Spark UI и объясните, почему увеличение памяти не помогает.",
        [],
        """<p>В DAG <code>airflow_skew_incident</code> задача <code>skewed_groupby</code> в историческом запуске шла <b>1 ч 52 мин</b>, хотя median task time на стадии — десятки секунд. Запуск уже есть, ждать не нужно.</p>
<p>Откройте Grid → Gantt/Task Duration, затем Spark UI. Найдите стадию и ключ, которые дают перекос, и предложите изменение в <code>/opt/jobs/airflow_skew_job.py</code>.</p>""",
        [
            "В UI Airflow: DAG → Grid → запуск → Gantt; сравните длительности задач.",
            "В Spark UI: <code>http://localhost:8081</code> → приложение <code>airflow-skew-incident</code> → Stages; смотрите max task time и shuffle read.",
            "В <code>events</code> ключ <code>user_id=1</code> даёт 60% строк; <code>groupBy</code> по нему — одна горячая партиция.",
        ],
        """<p><b>1. Куда перейти.</b> В Airflow откройте <code>http://localhost:8080/dags/airflow_skew_incident/grid</code>, выберите запуск <code>manual__2026-12-03T04:00:00+00:00</code> и вкладку <b>Gantt</b>. Видно, что <code>skewed_groupby</code> занимает почти всё время, а <code>publish_result</code> — секунды.</p>
<p><b>2. Что смотреть.</b> В Spark UI <code>http://localhost:8081</code> откройте приложение <code>airflow-skew-incident</code> и стадию <code>groupBy</code>. Сравните <b>max task time</b> с медианой и посмотрите размер shuffle read: одна задача читает ~36 млн строк, остальные — десятки. Это перекос, а не нехватка памяти.</p>
<pre><code class="language-bash">docker compose exec airflow-scheduler cat \\
  "/opt/airflow/logs/dag_id=airflow_skew_incident/run_id=manual__2026-12-03T04:00:00+00:00/task_id=skewed_groupby/attempt=1.log" \\
  | grep -E "Stage|task|shuffle|groupBy" | tail -30</code></pre>
<p><b>3. Что изменить.</b> В <code>jobs/airflow_skew_job.py</code> добавьте salting большой стороны и вторую агрегацию:</p>
<pre><code class="language-python">from pyspark.sql import functions as F

events = spark.read.parquet("hdfs://namenode:9000/data/tasks/events")
salted = (events
          .withColumn("salt", (F.rand(seed=42) * 8).cast("int"))
          .groupBy("user_id", "salt").count())
result = salted.groupBy("user_id").agg(F.sum("count").alias("count"))
result.write.mode("overwrite").parquet(OUT)</code></pre>
<p>Дополнительно проверьте <code>spark.sql.adaptive.skewJoin.enabled</code> (для join) и <code>spark.sql.shuffle.partitions</code>; но именно <code>groupBy</code> с одним горячим ключом лечится salting/pre-aggregation, а не добавлением памяти.</p>
<p><b>Почему:</b> память не делит 36 млн строк на несколько задач. Salting создаёт несколько подгрупп горячего ключа, и вторая ступень суммирует уже маленькие результаты.</p>""",
    ),
    _task(
        "airflow-zombie",
        "airflow",
        "medium",
        "Task завис в running: zombie",
        "Scheduler пометил задачу zombie. Найдите причину в логах и верните DAG в рабочее состояние.",
        [],
        """<p>В DAG <code>airflow_zombie_incident</code> задача <code>stuck_sensor</code> в историческом запуске висела 25 минут, после чего scheduler пометил её <b>zombie</b> и перевёл в failed.</p>
<p>Откройте Task Instance Details и лог scheduler. Объясните, что означает zombie, какой порог сработал и что нужно исправить, чтобы задача не зависала.</p>""",
        [
            "UI: Grid → <code>stuck_sensor</code> → Task Instance Details; состояние и длительность.",
            "CLI: <code>docker compose logs airflow-scheduler | grep -i zombie | tail -20</code>.",
            "Порог: <code>airflow config get-value scheduler scheduler_zombie_task_threshold</code>.",
        ],
        """<p><b>1. Куда перейти.</b> Откройте <code>http://localhost:8080/dags/airflow_zombie_incident/grid</code>, запуск <code>manual__2026-12-03T03:00:00+00:00</code>. Нажмите на <code>stuck_sensor</code> → <b>Task Instance Details</b> и <b>Logs</b>. В логе будет <code>Task became zombie</code> и <code>No heartbeat</code>.</p>
<p><b>2. Что смотреть.</b> Проверьте состояние задачи и время: она числилась running, но scheduler не получал heartbeat дольше порога.</p>
<pre><code class="language-bash">docker compose exec airflow-scheduler airflow tasks states-for-dag-run \\
  airflow_zombie_incident manual__2026-12-03T03:00:00+00:00
docker compose logs airflow-scheduler | grep -i -E "zombie|heartbeat" | tail -30
docker compose exec airflow-scheduler airflow config get-value scheduler scheduler_zombie_task_threshold</code></pre>
<p><b>3. Что изменить.</b> Для реальной задачи задайте <code>execution_timeout</code>, чтобы она не висела бесконечно; проверьте, что worker/контейнер не падал и heartbeat доходит. Если задача просто долгая — увеличьте порог осознанно или разбейте её. После исправления сделайте <b>Clear</b> Task Instance в UI (или <code>airflow tasks clear</code>), чтобы она перезапустилась.</p>
<p><b>Почему:</b> zombie — это не отдельная ошибка кода, а признак потерянной связи. Перезапуск без устранения причины приведёт к тому же состоянию.</p>""",
    ),
    _task(
        "airflow-retry",
        "airflow",
        "basic",
        "Retry storm: четыре попытки одного task",
        "Разберитесь, помогают ли retries, и настройте их так, чтобы они не маскировали постоянную ошибку.",
        [],
        """<p>В DAG <code>airflow_retry_incident</code> задача <code>flaky_load</code> падала четыре раза с одинаковой ошибкой <code>connection reset by peer</code>. В DAG стоит <code>retries=5</code> и фиксированная задержка.</p>
<p>Откройте Task Instance, посмотрите Try number и логи попыток. Определите, это временный сбой или постоянная ошибка, и измените настройки retry.</p>""",
        [
            "Task Instance → <b>Try number</b>; логи попыток лежат в <code>attempt=1.log</code> … <code>attempt=4.log</code>.",
            "Сравните текст ошибки на всех попытках: если он одинаковый, retry не лечит.",
            "Настройки: <code>retries</code>, <code>retry_delay</code>, <code>retry_exponential_backoff</code>, <code>max_retry_delay</code>.",
        ],
        """<p><b>1. Куда перейти.</b> Откройте <code>http://localhost:8080/dags/airflow_retry_incident/grid</code>, запуск <code>manual__2026-12-03T02:00:00+00:00</code>. Нажмите <code>flaky_load</code> → <b>Task Instance Details</b>: Try number 4 из 6. В логах — четыре одинаковых <code>connection reset by peer</code>.</p>
<pre><code class="language-bash">for n in 1 2 3 4; do
  echo "--- try $n ---"
  docker compose exec airflow-scheduler cat \\
    "/opt/airflow/logs/dag_id=airflow_retry_incident/run_id=manual__2026-12-03T02:00:00+00:00/task_id=flaky_load/attempt=$n.log" \\
    | tail -5
done</code></pre>
<p><b>2. Что смотреть.</b> Одинаковый текст ошибки и одинаковое место падения означают постоянную проблему: недоступный источник, неверный DSN, сломанный код. Retries лишь растягивают время и создают нагрузку.</p>
<p><b>3. Что изменить.</b> Почините источник/сеть; оставьте 1–2 retry с backoff и таймаутом:</p>
<pre><code class="language-python">flaky_load = BashOperator(
    task_id="flaky_load",
    bash_command="...",
    retries=2,
    retry_delay=timedelta(seconds=30),
    retry_exponential_backoff=True,
    max_retry_delay=timedelta(minutes=5),
    execution_timeout=timedelta(minutes=10),
)</code></pre>
<p>Для OOM и skew retries бесполезны: повтор снова упрётся в тот же лимит/перекос. Делайте задачу идемпотентной, иначе повторы создадут дубли.</p>
<p><b>Почему:</b> retry — инструмент для временных сбоев, а не замена диагностике. Четыре одинаковых лога — прямой признак, что проблема не временная.</p>""",
    ),
    _task(
        "airflow-pool",
        "airflow",
        "medium",
        "Две задачи стоят в queued: закончились слоты пула",
        "Одна задача занимает единственный слот etl_slots, две другие ждут. Найдите пул и расширьте его.",
        [],
        """<p>В DAG <code>airflow_pool_incident</code> три задачи используют пул <code>etl_slots</code> с одним слотом. В историческом запуске <code>load_orders</code> выполняется, а <code>load_events</code> и <code>load_products</code> стоят в <code>queued</code>.</p>
<p>Откройте Admin → Pools и Grid. Объясните, почему задачи не падают, но и не выполняются, и как дать им ресурс.</p>""",
        [
            "UI: <code>http://localhost:8080/pool/list/</code> → <code>etl_slots</code>: slots, used, queued.",
            "CLI: <code>airflow pools list</code> и <code>airflow tasks states-for-dag-run ...</code>.",
            "Состояние <code>queued</code> означает ожидание слота, а не ошибку задачи.",
        ],
        """<p><b>1. Куда перейти.</b> Откройте <code>http://localhost:8080/pool/list/</code> (Admin → Pools). У пула <code>etl_slots</code> стоит <code>slots=1</code>, <code>used=1</code>, <code>queued=2</code>. В Grid запуска <code>manual__2026-12-03T01:00:00+00:00</code> одна задача running, две — queued.</p>
<pre><code class="language-bash">docker compose exec airflow-scheduler airflow pools list
docker compose exec airflow-scheduler airflow tasks states-for-dag-run \\
  airflow_pool_incident manual__2026-12-03T01:00:00+00:00</code></pre>
<p><b>2. Что смотреть.</b> Сравните <code>slots</code> пула с <code>pool_slots</code> задач. Если <code>slots=1</code>, а каждая задача просит 1 слот, одновременно может работать только одна; остальные ждут, пока слот освободится.</p>
<p><b>3. Что изменить.</b> Расширьте пул, если ресурсов хватает:</p>
<pre><code class="language-bash">docker compose exec airflow-scheduler airflow pools set etl_slots 3 "Учебный пул: три слота"</code></pre>
<p>Или уменьшите параллелизм DAG/задач, разнесите их по времени, уменьшите <code>pool_slots</code>. Проверьте также <code>AIRFLOW__CORE__PARALLELISM</code> (в стенде 8): пул не может дать больше слотов, чем позволяет общий parallelism.</p>
<p><b>Почему:</b> queued — это нормальное ожидание ресурса. Паника и перезапуск DAG не помогут, пока в пуле нет свободного слота.</p>""",
    ),
    _task(
        "airflow-sla",
        "airflow",
        "medium",
        "SLA miss: задача успешна, но отчёт опоздал",
        "Найдите запись SLA Miss, сравните длительность с порогом и объясните, почему задача не остановилась.",
        [],
        """<p>В DAG <code>airflow_sla_incident</code> задача <code>daily_rollup</code> завершилась успешно, но в Airflow есть <b>SLA miss</b>: задача шла два часа при SLA 30 минут.</p>
<p>Откройте Browse → SLA Misses и Task Duration. Объясните, чем SLA отличается от <code>execution_timeout</code>, и что изменить.</p>""",
        [
            "UI: Browse → SLA Misses (<code>http://localhost:8080/slamiss/list/</code>).",
            "Сравните фактическую длительность task с <code>sla=timedelta(...)</code> в DAG.",
            "SLA не убивает задачу; для остановки нужен <code>execution_timeout</code>.",
        ],
        """<p><b>1. Куда перейти.</b> Откройте <code>http://localhost:8080/slamiss/list/</code> (Browse → SLA Misses). В записи <code>airflow_sla_incident.daily_rollup</code> видно execution date и описание просрочки. В Grid запуска <code>manual__2026-12-03T00:00:00+00:00</code> задача зелёная, но duration — два часа.</p>
<pre><code class="language-bash">docker compose exec postgres psql -U airflow -d airflow \\
  -c "select dag_id, task_id, execution_date, timestamp, description from sla_miss;"</code></pre>
<p><b>2. Что смотреть.</b> В DAG у задачи стоит <code>sla=timedelta(minutes=30)</code>, а фактическое время — 2 часа. Airflow создал <code>SlaMiss</code>, но не прервал task: SLA — это уведомление/метрика, а не таймаут.</p>
<p><b>3. Что изменить.</b> Если 30 минут — реальное обещание, чините причину задержки (upstream, объём данных, ресурсы) и добавьте <code>execution_timeout=timedelta(minutes=45)</code>, чтобы задача не шла бесконечно. Если SLA нереалистичен — поставьте достижимый и настройте <code>sla_miss_callback</code>/алерты.</p>
<pre><code class="language-python">daily_rollup = BashOperator(
    task_id="daily_rollup",
    bash_command="...",
    sla=timedelta(minutes=30),
    execution_timeout=timedelta(minutes=45),
)</code></pre>
<p><b>Почему:</b> успешный task и соблюдённый SLA — разные статусы. Без просмотра SLA Misses опоздание отчёта останется незамеченным.</p>""",
    ),
]
