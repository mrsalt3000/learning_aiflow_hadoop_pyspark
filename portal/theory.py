"""Учебная теория портала: архитектура, выполнение, HDFS, runtime, практики, термины."""

from __future__ import annotations

from typing import Any

THEORY_PAGES: list[dict[str, Any]] = [
    {
        "slug": "architecture",
        "kicker": "система",
        "title": "Архитектура стенда",
        "summary": "Кто с кем разговаривает: браузер, портал, Airflow, Jupyter, Spark, YARN и HDFS.",
        "read": "8 мин",
        "toc": [
            ("scheme", "Схема"),
            ("components", "Компоненты"),
            ("flow", "Путь запроса"),
            ("modes", "Режимы запуска"),
        ],
        "body": """
<section id="scheme">
<h2>Схема</h2>
<p>Стенд повторяет корпоративную схему: есть edge node для разработки, оркестратор, кластерный менеджер ресурсов и распределённое хранилище. Браузер работает только с опубликованными портами, а контейнеры общаются между собой по именам docker-сети.</p>
<svg class="diagram" viewBox="0 0 980 500" role="img" aria-label="Схема стенда: браузер, портал, Airflow, Jupyter, Spark, YARN и HDFS">
  <defs>
    <marker id="arrow-arch" markerWidth="10" markerHeight="10" refX="8" refY="3" orient="auto">
      <path d="M0,0 L0,6 L9,3 z" fill="#5eead4"/>
    </marker>
  </defs>
  <rect x="20" y="45" width="165" height="86" rx="14" fill="#0f1b2d" stroke="#334155"/>
  <text x="102" y="78" text-anchor="middle" fill="#e2e8f0" font-size="15" font-weight="700">Браузер</text>
  <text x="102" y="101" text-anchor="middle" fill="#94a3b8" font-size="11">localhost:порты</text>

  <rect x="245" y="45" width="185" height="86" rx="14" fill="#0f1b2d" stroke="#38bdf8"/>
  <text x="337" y="77" text-anchor="middle" fill="#e2e8f0" font-size="15" font-weight="700">Портал :8090</text>
  <text x="337" y="100" text-anchor="middle" fill="#94a3b8" font-size="11">FastAPI · задачник · теория</text>

  <rect x="245" y="190" width="185" height="86" rx="14" fill="#0f1b2d" stroke="#38bdf8"/>
  <text x="337" y="222" text-anchor="middle" fill="#e2e8f0" font-size="15" font-weight="700">Airflow :8080</text>
  <text x="337" y="245" text-anchor="middle" fill="#94a3b8" font-size="11">webserver + scheduler</text>

  <rect x="245" y="335" width="185" height="86" rx="14" fill="#0f1b2d" stroke="#a78bfa"/>
  <text x="337" y="367" text-anchor="middle" fill="#e2e8f0" font-size="15" font-weight="700">Jupyter :8889</text>
  <text x="337" y="390" text-anchor="middle" fill="#94a3b8" font-size="11">edge node · client mode</text>

  <rect x="520" y="45" width="185" height="86" rx="14" fill="#0f1b2d" stroke="#34d399"/>
  <text x="612" y="77" text-anchor="middle" fill="#e2e8f0" font-size="15" font-weight="700">NameNode :9870</text>
  <text x="612" y="100" text-anchor="middle" fill="#94a3b8" font-size="11">метаданные HDFS</text>
  <rect x="755" y="45" width="185" height="86" rx="14" fill="#0f1b2d" stroke="#34d399"/>
  <text x="847" y="77" text-anchor="middle" fill="#e2e8f0" font-size="15" font-weight="700">DataNode</text>
  <text x="847" y="100" text-anchor="middle" fill="#94a3b8" font-size="11">блоки и реплики</text>

  <rect x="520" y="190" width="185" height="86" rx="14" fill="#0f1b2d" stroke="#fbbf24"/>
  <text x="612" y="222" text-anchor="middle" fill="#e2e8f0" font-size="15" font-weight="700">Spark Master :8081</text>
  <text x="612" y="245" text-anchor="middle" fill="#94a3b8" font-size="11">standalone</text>
  <rect x="755" y="190" width="185" height="86" rx="14" fill="#0f1b2d" stroke="#fbbf24"/>
  <text x="847" y="222" text-anchor="middle" fill="#e2e8f0" font-size="15" font-weight="700">Spark Worker</text>
  <text x="847" y="245" text-anchor="middle" fill="#94a3b8" font-size="11">4 cores · 4 GB</text>

  <rect x="520" y="335" width="185" height="86" rx="14" fill="#0f1b2d" stroke="#fb7185"/>
  <text x="612" y="367" text-anchor="middle" fill="#e2e8f0" font-size="15" font-weight="700">YARN RM :8088</text>
  <text x="612" y="390" text-anchor="middle" fill="#94a3b8" font-size="11">очередь default</text>
  <rect x="755" y="335" width="185" height="86" rx="14" fill="#0f1b2d" stroke="#fb7185"/>
  <text x="847" y="367" text-anchor="middle" fill="#e2e8f0" font-size="15" font-weight="700">NodeManager</text>
  <text x="847" y="390" text-anchor="middle" fill="#94a3b8" font-size="11">контейнеры</text>

  <path d="M185 88 H245" stroke="#5eead4" stroke-width="2" marker-end="url(#arrow-arch)"/>
  <path d="M337 131 V190" stroke="#5eead4" stroke-width="2" marker-end="url(#arrow-arch)"/>
  <path d="M337 276 V335" stroke="#5eead4" stroke-width="2" marker-end="url(#arrow-arch)"/>
  <path d="M430 233 H520" stroke="#5eead4" stroke-width="2" marker-end="url(#arrow-arch)"/>
  <path d="M430 378 H520" stroke="#5eead4" stroke-width="2" marker-end="url(#arrow-arch)"/>
  <path d="M705 233 H755" stroke="#5eead4" stroke-width="2" marker-end="url(#arrow-arch)"/>
  <path d="M705 378 H755" stroke="#5eead4" stroke-width="2" marker-end="url(#arrow-arch)"/>
  <path d="M612 131 V190" stroke="#5eead4" stroke-width="2" marker-end="url(#arrow-arch)"/>
  <path d="M847 276 V335" stroke="#5eead4" stroke-width="2" marker-end="url(#arrow-arch)"/>
  <text x="445" y="222" fill="#94a3b8" font-size="10">submit</text>
  <text x="445" y="367" fill="#94a3b8" font-size="10">submit</text>
  <text x="615" y="316" fill="#94a3b8" font-size="10">HDFS I/O</text>
</svg>
<p class="diagram-caption">Зелёные стрелки — управление и передача данных. Портал не считает данные: он только показывает состояние и учебные материалы.</p>
</section>

<section id="components">
<h2>Компоненты</h2>
<table class="theory-table">
<thead><tr><th>Компонент</th><th>Роль</th><th>Что важно помнить</th></tr></thead>
<tbody>
<tr><td><b>Портал</b></td><td>Единая точка входа, задачник, теория, статусы</td><td>Не хранит большие данные; прогресс — в SQLite volume.</td></tr>
<tr><td><b>Airflow</b></td><td>Оркестрация DAG, расписания, retries, SLA</td><td>Не считает данные сам: запускает задачи и следит за состоянием.</td></tr>
<tr><td><b>Jupyter</b></td><td>Edge node для разработки и отладки</td><td>Драйвер Spark живёт здесь, если запускать ноутбук; это client mode.</td></tr>
<tr><td><b>Spark</b></td><td>Распределённая обработка DataFrame/SQL</td><td>Драйвер строит план, executor-ы выполняют задачи.</td></tr>
<tr><td><b>YARN</b></td><td>Менеджер ресурсов Hadoop</td><td>Выдаёт контейнеры приложениям; альтернатива Spark standalone.</td></tr>
<tr><td><b>HDFS</b></td><td>Распределённое хранилище</td><td>NameNode хранит метаданные, DataNode — блоки и реплики.</td></tr>
</tbody>
</table>
</section>

<section id="flow">
<h2>Путь запроса</h2>
<ol class="steps">
<li><b>Пользователь</b> открывает портал или Jupyter и отправляет запрос.</li>
<li><b>Airflow/Jupyter</b> создаёт SparkSession и отправляет приложение в standalone Master или YARN RM.</li>
<li><b>Cluster manager</b> выделяет executor-ы; драйвер строит DAG и раздаёт задачи.</li>
<li><b>Executor-ы</b> читают блоки из HDFS, считают и обмениваются данными через shuffle.</li>
<li><b>Результат</b> пишется обратно в HDFS или возвращается драйверу; UI показывает статусы.</li>
</ol>
</section>

<section id="modes">
<h2>Режимы запуска</h2>
<table class="theory-table">
<thead><tr><th>Режим</th><th>Где драйвер</th><th>Когда использовать</th></tr></thead>
<tbody>
<tr><td><code>local[*]</code></td><td>В одном JVM, без кластера</td><td>Быстрая отладка небольших данных; не для стенда с HDFS.</td></tr>
<tr><td><code>spark://spark-master:7077</code></td><td>В контейнере Airflow/Jupyter (client mode)</td><td>Учебный standalone-кластер; просто и наглядно.</td></tr>
<tr><td><code>yarn</code></td><td>В контейнере приложения на YARN (client или cluster)</td><td>Общий кластер, очереди, несколько приложений и пользователей.</td></tr>
</tbody>
</table>
<p class="note"><b>Главное:</b> «master» — это не «главный компьютер», а менеджер, который решает, где запускать executor-ы. В стенде их два: Spark standalone и YARN.</p>
</section>
""",
    },
    {
        "slug": "execution",
        "kicker": "spark",
        "title": "Как Spark выполняет запрос",
        "summary": "Read → prune → shuffle → join → groupBy → write: порядок шагов и что проверять на каждом.",
        "read": "10 мин",
        "toc": [
            ("pipeline", "Конвейер"),
            ("stages", "Stage и shuffle"),
            ("join", "Join"),
            ("groupby", "GroupBy"),
            ("checklist", "Чек-лист"),
        ],
        "body": """
<section id="pipeline">
<h2>Конвейер решения задачи</h2>
<p>Почти любая аналитическая задача на Spark раскладывается в один и тот же порядок. Думайте не «какой код написать», а «что происходит с данными на каждом переходе».</p>
<div class="flow" role="img" aria-label="Порядок шагов: чтение, фильтрация и pruning, pre-aggregation, shuffle, join, groupBy, запись">
  <div class="flow-step"><b>1. Read</b><span>Parquet, только нужные файлы</span></div>
  <span class="flow-arrow">→</span>
  <div class="flow-step"><b>2. Prune / filter</b><span>колонки, партиции, ранний WHERE</span></div>
  <span class="flow-arrow">→</span>
  <div class="flow-step"><b>3. Pre-aggregate</b><span>свернуть большую сторону до join</span></div>
  <span class="flow-arrow">→</span>
  <div class="flow-step wide"><b>4. Shuffle</b><span>обмен по ключу</span></div>
  <span class="flow-arrow">→</span>
  <div class="flow-step"><b>5. Join</b><span>broadcast или sort-merge</span></div>
  <span class="flow-arrow">→</span>
  <div class="flow-step"><b>6. GroupBy</b><span>агрегация на кластере</span></div>
  <span class="flow-arrow">→</span>
  <div class="flow-step"><b>7. Write</b><span>файлы целевого размера</span></div>
</div>
<p>Порядок не случайный: чем раньше вы уменьшили объём, тем меньше строк попадёт в shuffle — самую дорогую часть. Фильтр после join почти всегда хуже фильтра до join.</p>
</section>

<section id="stages">
<h2>Stage, task и shuffle</h2>
<p>Драйвер строит <b>DAG</b> из операций. Узкие преобразования (<code>select</code>, <code>filter</code>, <code>withColumn</code>) выполняются в одном stage; широкие (<code>join</code>, <code>groupBy</code>, <code>repartition</code>) требуют <b>shuffle</b> и создают новый stage. Stage делится на <b>task</b>-и — по одной на партицию.</p>
<div class="stage-diagram" role="img" aria-label="Stage 1: чтение и фильтр, shuffle, Stage 2: join и агрегация">
  <div class="stage-box"><span class="stage-label">Stage 1 · narrow</span><b>read → filter → project</b><small>каждая партиция обрабатывается локально</small></div>
  <div class="shuffle-bar"><span>SHUFFLE</span><small>запись на диск · сеть · сортировка</small></div>
  <div class="stage-box"><span class="stage-label">Stage 2 · wide</span><b>join → groupBy → write</b><small>данные уже разложены по ключу</small></div>
</div>
<p><b>Что смотреть в Spark UI:</b> число stage, shuffle read/write, max task time против медианы и число задач. Если одна задача в 10 раз дольше остальных — это перекос, а не «мало памяти».</p>
</section>

<section id="join">
<h2>Join: сначала выберите стратегию</h2>
<table class="theory-table">
<thead><tr><th>Стратегия</th><th>Когда выбирается</th><th>Риск</th></tr></thead>
<tbody>
<tr><td><code>BroadcastHashJoin</code></td><td>Одна сторона меньше <code>autoBroadcastJoinThreshold</code> (10 МБ по умолчанию)</td><td>Копия на каждый executor; OOM при недооценке размера.</td></tr>
<tr><td><code>SortMergeJoin</code></td><td>Обе стороны большие; нужен shuffle и сортировка по ключу</td><td>Дорогой shuffle; перекос по горячему ключу.</td></tr>
<tr><td><code>ShuffledHashJoin</code></td><td>Одна сторона помещается в память, но больше порога broadcast</td><td>Может упасть по памяти на executor-е.</td></tr>
</tbody>
</table>
<p>Проверяйте <code>explain("formatted")</code>. Если видите <code>BroadcastHashJoin</code>, AQE skew join не участвует: маленькая таблица копируется, а не shuffle-ится. Если <code>SortMergeJoin</code> — смотрите распределение ключей и размер партиций.</p>
</section>

<section id="groupby">
<h2>GroupBy и агрегации</h2>
<p><code>groupBy(key).agg(...)</code> — широкое преобразование: строки с одним ключом должны попасть в одну партицию. Поэтому группа с миллионами строк становится одной тяжёлой задачей.</p>
<ul class="checklist">
<li>Сначала уменьшайте вход: <code>filter</code>, <code>select</code>, pre-aggregation.</li>
<li>Проверяйте <code>spark.sql.shuffle.partitions</code>: слишком мало — перекос и OOM, слишком много — мелкие задачи.</li>
<li>Для <code>groupBy</code> с горячим ключом AQE skew join не помогает; нужен salting или pre-aggregation.</li>
<li>Для <code>avg</code> храните <code>sum</code> и <code>count</code>; <code>countDistinct</code> плохо сворачивается заранее.</li>
</ul>
</section>

<section id="checklist">
<h2>Чек-лист перед запуском</h2>
<ol class="steps">
<li>Прочитать только нужные колонки и партиции; проверить <code>PartitionFilters</code> и <code>ReadSchema</code>.</li>
<li>Применить фильтры до join и агрегации.</li>
<li>Свернуть большую сторону, если итоговая метрика разложима.</li>
<li>Понять, будет ли broadcast или sort-merge; при необходимости отключить auto-broadcast для эксперимента.</li>
<li>Оценить объём shuffle и выбрать число партиций под 128–200 МБ на задачу.</li>
<li>Проверить skew: max task time, размер партиции, горячие ключи.</li>
<li>Писать результат файлами целевого размера, а не тысячами мелких.</li>
<li>Мерить минимум 3 прогона и смотреть план/UI, а не одно число.</li>
</ol>
</section>
""",
    },
    {
        "slug": "pyspark-elements",
        "kicker": "pyspark",
        "title": "Основные элементы PySpark",
        "summary": "SparkSession, DataFrame, драйвер, executor, lazy DAG, партиции и общие переменные — mental model перед задачами.",
        "read": "11 мин",
        "toc": [
            ("stack", "Слои PySpark"),
            ("session", "SparkSession и DataFrame"),
            ("lazy", "Lazy DAG"),
            ("runtime", "Драйвер и executor"),
            ("shared", "Cache, broadcast, accumulator"),
            ("cheatsheet", "Шпаргалка"),
        ],
        "body": """
<section id="stack">
<h2>Слои PySpark</h2>
<p>PySpark — это Python-API поверх JVM-Spark. Ваш Python-код выполняется в драйвере, а тяжёлая работа идёт в JVM executor-ов. Между ними стоит py4j-мост: он передаёт команды и результаты, но не тащит все данные в Python без явного <code>collect()</code>.</p>
<svg class="diagram" viewBox="0 0 920 300" role="img" aria-label="Слои PySpark: Python-код в драйвере, py4j, JVM SparkSession, Catalyst, задачи на executor-ах и HDFS">
  <defs>
    <marker id="arrow-py" markerWidth="10" markerHeight="10" refX="8" refY="3" orient="auto">
      <path d="M0,0 L0,6 L9,3 z" fill="#5eead4"/>
    </marker>
  </defs>
  <rect x="25" y="35" width="180" height="95" rx="12" fill="#0f1b2d" stroke="#38bdf8"/>
  <text x="115" y="65" text-anchor="middle" fill="#e2e8f0" font-size="14" font-weight="700">Python-код</text>
  <text x="115" y="87" text-anchor="middle" fill="#94a3b8" font-size="11">SparkSession · DataFrame</text>
  <text x="115" y="108" text-anchor="middle" fill="#94a3b8" font-size="11">выполняется в драйвере</text>

  <rect x="260" y="45" width="125" height="75" rx="10" fill="#0f1b2d" stroke="#a78bfa"/>
  <text x="322" y="77" text-anchor="middle" fill="#e2e8f0" font-size="13" font-weight="700">py4j</text>
  <text x="322" y="98" text-anchor="middle" fill="#94a3b8" font-size="10">мост Python ↔ JVM</text>

  <rect x="440" y="30" width="190" height="105" rx="12" fill="#0f1b2d" stroke="#fbbf24"/>
  <text x="535" y="58" text-anchor="middle" fill="#e2e8f0" font-size="14" font-weight="700">JVM SparkSession</text>
  <text x="535" y="80" text-anchor="middle" fill="#94a3b8" font-size="11">Catalyst · DAG Scheduler</text>
  <text x="535" y="101" text-anchor="middle" fill="#94a3b8" font-size="11">Tungsten · SQL</text>
  <text x="535" y="121" text-anchor="middle" fill="#5eead4" font-size="10">строит план, не считает данные</text>

  <rect x="685" y="25" width="210" height="75" rx="12" fill="#0f1b2d" stroke="#34d399"/>
  <text x="790" y="53" text-anchor="middle" fill="#e2e8f0" font-size="13" font-weight="700">Executor · JVM</text>
  <text x="790" y="74" text-anchor="middle" fill="#94a3b8" font-size="10">task slots · cache · shuffle</text>
  <rect x="685" y="130" width="210" height="75" rx="12" fill="#0f1b2d" stroke="#34d399"/>
  <text x="790" y="158" text-anchor="middle" fill="#e2e8f0" font-size="13" font-weight="700">HDFS</text>
  <text x="790" y="179" text-anchor="middle" fill="#94a3b8" font-size="10">блоки · реплики</text>

  <path d="M205 82 H260" stroke="#5eead4" stroke-width="2" marker-end="url(#arrow-py)"/>
  <path d="M385 82 H440" stroke="#5eead4" stroke-width="2" marker-end="url(#arrow-py)"/>
  <path d="M630 82 H685" stroke="#5eead4" stroke-width="2" marker-end="url(#arrow-py)"/>
  <path d="M790 100 V130" stroke="#5eead4" stroke-width="2" marker-end="url(#arrow-py)"/>
  <text x="215" y="72" fill="#94a3b8" font-size="10">вызовы</text>
  <text x="400" y="72" fill="#94a3b8" font-size="10">JVM API</text>
  <text x="640" y="72" fill="#94a3b8" font-size="10">tasks</text>
</svg>
<p class="diagram-caption">Код на Python живёт в драйвере; executor-ы выполняют JVM-задачи. Если вернуть все строки в Python, они поедут через py4j в память драйвера.</p>
</section>

<section id="session">
<h2>SparkSession и DataFrame</h2>
<table class="theory-table">
<thead><tr><th>Элемент</th><th>Что делает</th><th>Практика</th></tr></thead>
<tbody>
<tr><td><b>SparkSession</b></td><td>Точка входа: конфиги, SQL, чтение/запись, catalog.</td><td>Один на приложение; создавайте через <code>SparkSession.builder</code>.</td></tr>
<tr><td><b>SparkContext</b></td><td>Низкоуровневый контекст connection к кластеру; доступен как <code>spark.sparkContext</code>.</td><td>Обычно напрямую не нужен; не создавайте второй в одном JVM.</td></tr>
<tr><td><b>DataFrame</b></td><td>Таблица со схемой; оптимизируется Catalyst.</td><td>Основной выбор для ETL и аналитики.</td></tr>
<tr><td><b>Column</b></td><td>Выражение над колонкой: <code>df.user_id</code>, <code>F.col("qty")</code>.</td><td>Используйте встроенные функции вместо Python UDF.</td></tr>
<tr><td><b>Row</b></td><td>Одна строка результата, обычно после <code>collect()</code>/<code>first()</code>.</td><td>Не собирайте миллионы Row в драйвер.</td></tr>
<tr><td><b>functions</b></td><td><code>pyspark.sql.functions</code>: <code>sum</code>, <code>when</code>, <code>regexp_replace</code>.</td><td>Дают Catalyst и codegen; UDF — крайний случай.</td></tr>
<tr><td><b>RDD</b></td><td>Низкоуровневый распределённый набор без схемы и оптимизатора.</td><td>Только когда DataFrame не выражает задачу; иначе теряете Catalyst.</td></tr>
<tr><td><b>Catalog / temp view</b></td><td>Имена таблиц и SQL-представлений в сессии.</td><td><code>createOrReplaceTempView</code> для <code>spark.sql</code>.</td></tr>
</tbody>
</table>
<pre><code class="language-python">from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder
         .appName("demo")
         .config("spark.sql.shuffle.partitions", "64")
         .getOrCreate())

orders = spark.read.parquet("hdfs://namenode:9000/data/tasks/orders")
result = (orders
          .where("dt = '2024-01-02'")
          .groupBy("region")
          .agg(F.sum("qty").alias("qty")))
result.show(5)</code></pre>
</section>

<section id="lazy">
<h2>Lazy DAG: трансформации и действия</h2>
<p>DataFrame ленивый. <code>select</code>, <code>filter</code>, <code>join</code>, <code>groupBy</code> только строят план; работа начинается на <b>action</b>: <code>show</code>, <code>count</code>, <code>collect</code>, <code>write</code>. Поэтому ошибка в схеме может всплыть не там, где вы написали преобразование, а на первом действии.</p>
<table class="theory-table">
<thead><tr><th>Трансформации</th><th>Действия</th></tr></thead>
<tbody>
<tr><td><code>select</code>, <code>filter</code>, <code>withColumn</code>, <code>join</code>, <code>groupBy</code>, <code>repartition</code></td><td><code>show</code>, <code>count</code>, <code>collect</code>, <code>first</code>, <code>write</code>, <code>foreach</code></td></tr>
</tbody>
</table>
<p>Один action запускает <b>job</b>; job делится на <b>stage</b>-и по границам shuffle; stage — на <b>task</b>-и по партициям. В Spark UI смотрите Jobs → Stages → Tasks: там видно, где shuffle и какая task тормозит.</p>
</section>

<section id="runtime">
<h2>Драйвер и executor</h2>
<p><b>Драйвер</b> выполняет ваш Python-код и JVM-планировщик: создаёт SparkSession, строит DAG, общается с cluster manager, держит Spark UI и собирает результаты actions. <b>Executor</b> — JVM на воркере, которая выполняет task-и, хранит cache и shuffle-файлы.</p>
<ul class="checklist">
<li>Драйвер — одна JVM: <code>collect()</code> и <code>toPandas()</code> едут в его память.</li>
<li>Executor-ов много; их память делится между task-ами, cache и shuffle.</li>
<li>Cluster manager (standalone Master или YARN RM) только выдаёт ресурсы, а не считает данные.</li>
<li>Подробнее о standalone/YARN и контейнерах — в разделе <a href="/theory/spark-runtime?from=/theory/pyspark-elements">«Драйвер, executor и resource manager»</a>.</li>
</ul>
</section>

<section id="shared">
<h2>Cache, broadcast и accumulator</h2>
<table class="theory-table">
<thead><tr><th>Механизм</th><th>Когда использовать</th><th>Ограничение</th></tr></thead>
<tbody>
<tr><td><code>cache()</code>/<code>persist()</code></td><td>DataFrame нужен 2+ раза; повторный расчёт дорогой.</td><td>Ленивый; память вытесняется; нужен <code>unpersist()</code>.</td></tr>
<tr><td><code>broadcast(df)</code></td><td>Маленький справочник в join.</td><td>Копия на каждый executor; риск OOM.</td></tr>
<tr><td><code>accumulator</code></td><td>Счётчики/метрики во время job.</td><td>Только сложение; не для больших данных.</td></tr>
<tr><td><code>checkpoint()</code></td><td>Длинные lineage/streaming; обрезка плана.</td><td>Пишет в надёжное хранилище; не бесплатно.</td></tr>
</tbody>
</table>
</section>

<section id="cheatsheet">
<h2>Шпаргалка</h2>
<pre><code class="language-python"># 1. Создать сессию и прочитать только нужное
spark = SparkSession.builder.appName("etl").getOrCreate()
df = spark.read.parquet(path).where("dt = '2024-01-02'").select("user_id", "qty")

# 2. Построить ленивый план
joined = df.join(other, "user_id")
joined.explain("formatted")       # BroadcastHashJoin или SortMergeJoin?

# 3. Запустить действие и посмотреть метрики
joined.groupBy("region").count().show()

# 4. Записать результат файлами целевого размера
(joined.write.mode("overwrite").parquet(out))</code></pre>
<p class="note"><b>Правило:</b> сначала понять план и объём, потом менять конфиг. «Добавить памяти» — не первая оптимизация, а последняя, когда ясно, что дело в памяти.</p>
</section>
""",
    },
    {
        "slug": "storage",
        "kicker": "hdfs",
        "title": "HDFS: блоки, репликация и файлы",
        "summary": "Почему файл режется на блоки 128 МБ, зачем три реплики и как из этого выбирать формат и партиционирование.",
        "read": "9 мин",
        "toc": [
            ("blocks", "Блоки"),
            ("replication", "Репликация"),
            ("small-files", "Мелкие файлы"),
            ("formats", "Форматы и партиции"),
        ],
        "body": """
<section id="blocks">
<h2>Блоки</h2>
<p>HDFS не хранит файл одной лентой: он режет его на <b>блоки</b>. Размер по умолчанию в Hadoop 3.x — <b>128 МБ</b> (параметр <code>dfs.blocksize</code>). Блок — единица размещения и репликации; задача Spark обычно читает один или несколько блоков.</p>
<svg class="diagram" viewBox="0 0 900 300" role="img" aria-label="Файл 300 МБ делится на блоки 128, 128 и 44 МБ, каждый блок хранится в трёх репликах">
  <defs>
    <marker id="arrow-arch" markerWidth="10" markerHeight="10" refX="8" refY="3" orient="auto">
      <path d="M0,0 L0,6 L9,3 z" fill="#5eead4"/>
    </marker>
  </defs>
  <rect x="20" y="25" width="220" height="46" rx="8" fill="#0f1b2d" stroke="#38bdf8"/>
  <text x="130" y="54" text-anchor="middle" fill="#e2e8f0" font-size="14" font-weight="700">Файл 300 МБ</text>
  <path d="M240 48 H285" stroke="#5eead4" stroke-width="2" marker-end="url(#arrow-arch)"/>
  <rect x="290" y="20" width="180" height="56" rx="8" fill="#0f1b2d" stroke="#34d399"/>
  <text x="380" y="43" text-anchor="middle" fill="#e2e8f0" font-size="13" font-weight="700">Block A · 128 МБ</text>
  <text x="380" y="62" text-anchor="middle" fill="#94a3b8" font-size="11">offset 0</text>
  <rect x="290" y="90" width="180" height="56" rx="8" fill="#0f1b2d" stroke="#34d399"/>
  <text x="380" y="113" text-anchor="middle" fill="#e2e8f0" font-size="13" font-weight="700">Block B · 128 МБ</text>
  <text x="380" y="132" text-anchor="middle" fill="#94a3b8" font-size="11">offset 128 МБ</text>
  <rect x="290" y="160" width="180" height="56" rx="8" fill="#0f1b2d" stroke="#34d399"/>
  <text x="380" y="183" text-anchor="middle" fill="#e2e8f0" font-size="13" font-weight="700">Block C · 44 МБ</text>
  <text x="380" y="202" text-anchor="middle" fill="#94a3b8" font-size="11">offset 256 МБ</text>
  <text x="500" y="48" fill="#94a3b8" font-size="12">последний блок</text>
  <text x="500" y="66" fill="#94a3b8" font-size="12">может быть меньше</text>
  <text x="500" y="125" fill="#94a3b8" font-size="12">размер блока</text>
  <text x="500" y="143" fill="#94a3b8" font-size="12">не путать с размером файла</text>
</svg>
<p>Блоки дают параллелизм: 300 МБ файла можно читать тремя задачами. Слишком мелкие файлы дают слишком много задач и нагрузку на NameNode; слишком крупные — мало параллелизма.</p>
</section>

<section id="replication">
<h2>Репликация</h2>
<p><b>Replication factor</b> — сколько копий каждого блока хранит HDFS. В production обычно <b>3</b>: одна копия на другом узле стойки и ещё одна на третьем. В учебном стенде стоит <b>1</b>, чтобы не тратить диск: у нас один DataNode.</p>
<div class="replica-grid" role="img" aria-label="Три DataNode хранят по три реплики блоков">
  <div class="replica-node"><b>DataNode 1</b><span>A</span><span>B</span><span>C</span></div>
  <div class="replica-node"><b>DataNode 2</b><span>A</span><span>B</span></div>
  <div class="replica-node"><b>DataNode 3</b><span>B</span><span>C</span></div>
</div>
<p>При replication=3 файл 300 МБ занимает <b>900 МБ</b> сырого места (плюс небольшой overhead). При replication=1 — 300 МБ. Потеря узла с одной репликой означает потерю данных; с тремя HDFS переживёт два отказа при условии разных стоек.</p>
<p><b>Что смотреть:</b> <code>hdfs dfsadmin -report</code>, <code>hdfs fsck /path -files -blocks -locations</code>. В NameNode UI видно live/dead DataNode и under-replicated blocks.</p>
</section>

<section id="small-files">
<h2>Мелкие файлы</h2>
<p>Проблема не в «маленьком размере» как таком, а в количестве: каждый файл — отдельный объект метаданных в NameNode и отдельная задача чтения. 200 файлов по 3 МБ часто хуже, чем 5 файлов по 120 МБ.</p>
<ul class="checklist">
<li>Перед записью уменьшайте число файлов через <code>coalesce</code>/<code>repartition</code>, ориентир — 128–512 МБ на файл.</li>
<li>Не делайте <code>repartition(1)</code> на большом объёме: одна задача и риск OOM.</li>
<li>Партиционируйте по колонкам с небольшим числом значений (<code>dt</code>, <code>region</code>), а не по <code>user_id</code>.</li>
<li>Слишком много партиций-каталогов — тоже «мелкие файлы», только на уровне каталогов.</li>
</ul>
</section>

<section id="formats">
<h2>Форматы и партиции</h2>
<table class="theory-table">
<thead><tr><th>Выбор</th><th>Стартовая точка</th><th>Почему</th></tr></thead>
<tbody>
<tr><td>Формат</td><td>Parquet + Snappy</td><td>Колоночный, хорошо сжимается, поддерживает column pruning и predicate pushdown; дефолт Spark.</td></tr>
<tr><td>ORC</td><td>Если стек Hive или замер показал выигрыш</td><td>Тоже колоночный; размер и скорость зависят от кодека и данных, проверяйте на своих файлах.</td></tr>
<tr><td>Партиции</td><td><code>dt</code>, <code>region</code>, низкая кардинальность</td><td>Фильтр по колонке партиции даёт pruning; функции над колонкой его ломают.</td></tr>
<tr><td>Размер файла</td><td>128–512 МБ</td><td>Баланс между параллелизмом чтения и накладными расходами NameNode.</td></tr>
<tr><td>Репликация</td><td>3 в production, 1 в лаборатории</td><td>Отказоустойчивость против расхода диска.</td></tr>
</tbody>
</table>
</section>
""",
    },
    {
        "slug": "spark-runtime",
        "kicker": "runtime",
        "title": "Драйвер, executor и resource manager",
        "summary": "Кто строит план, кто считает, кто выдаёт ресурсы и почему в корпоративной среде выбирают YARN.",
        "read": "10 мин",
        "toc": [
            ("roles", "Роли"),
            ("scheme", "Схема"),
            ("standalone-vs-yarn", "Standalone vs YARN"),
            ("containers", "Контейнеры и очереди"),
        ],
        "body": """
<section id="roles">
<h2>Роли</h2>
<p class="note">Базовые объекты API — <code>SparkSession</code>, DataFrame, Column, lazy DAG — разобраны на странице <a href="/theory/pyspark-elements">«Основные элементы PySpark»</a>.</p>
<table class="theory-table">
<thead><tr><th>Роль</th><th>Что делает</th><th>Что настраивать</th></tr></thead>
<tbody>
<tr><td><b>Driver</b></td><td>Создаёт SparkSession, строит DAG, планирует задачи, собирает результаты, держит Spark UI.</td><td><code>spark.driver.memory</code>, <code>spark.driver.cores</code>; в client mode живёт в Airflow/Jupyter.</td></tr>
<tr><td><b>Executor</b></td><td>Выполняет task-и, хранит cache и shuffle-файлы, возвращает результат драйверу.</td><td><code>spark.executor.memory</code>, <code>cores</code>, <code>memoryOverhead</code>.</td></tr>
<tr><td><b>Cluster manager</b></td><td>Выдаёт ресурсы и запускает executor-ы: Spark standalone Master или YARN ResourceManager.</td><td>Standalone: cores/memory; YARN: очередь, container size, vcores.</td></tr>
<tr><td><b>ApplicationMaster</b></td><td>YARN-контейнер, который ведёт приложение и запрашивает контейнеры.</td><td><code>spark.yarn.am.memory</code>, <code>HADOOP_CONF_DIR</code>.</td></tr>
</tbody>
</table>
</section>

<section id="scheme">
<h2>Схема</h2>
<svg class="diagram" viewBox="0 0 920 390" role="img" aria-label="Драйвер, cluster manager и executor-ы: драйвер планирует задачи, менеджер выделяет контейнеры, executor-ы считают">
  <defs>
    <marker id="arrow-run" markerWidth="10" markerHeight="10" refX="8" refY="3" orient="auto">
      <path d="M0,0 L0,6 L9,3 z" fill="#5eead4"/>
    </marker>
  </defs>
  <rect x="30" y="120" width="220" height="150" rx="14" fill="#0f1b2d" stroke="#38bdf8"/>
  <text x="140" y="150" text-anchor="middle" fill="#e2e8f0" font-size="16" font-weight="700">Driver</text>
  <text x="140" y="174" text-anchor="middle" fill="#94a3b8" font-size="11">SparkSession · DAG · SQL</text>
  <text x="140" y="194" text-anchor="middle" fill="#94a3b8" font-size="11">планировщик · Spark UI</text>
  <text x="140" y="226" text-anchor="middle" fill="#5eead4" font-size="11">client mode: Airflow / Jupyter</text>

  <rect x="350" y="35" width="210" height="95" rx="14" fill="#0f1b2d" stroke="#fbbf24"/>
  <text x="455" y="65" text-anchor="middle" fill="#e2e8f0" font-size="14" font-weight="700">Standalone Master</text>
  <text x="455" y="88" text-anchor="middle" fill="#94a3b8" font-size="11">spark://...:7077</text>
  <text x="455" y="108" text-anchor="middle" fill="#94a3b8" font-size="11">воркеры и cores</text>

  <rect x="350" y="190" width="210" height="95" rx="14" fill="#0f1b2d" stroke="#fb7185"/>
  <text x="455" y="220" text-anchor="middle" fill="#e2e8f0" font-size="14" font-weight="700">YARN ResourceManager</text>
  <text x="455" y="243" text-anchor="middle" fill="#94a3b8" font-size="11">:8088 · очередь default</text>
  <text x="455" y="263" text-anchor="middle" fill="#94a3b8" font-size="11">контейнеры и vcores</text>

  <rect x="660" y="35" width="220" height="95" rx="14" fill="#0f1b2d" stroke="#34d399"/>
  <text x="770" y="64" text-anchor="middle" fill="#e2e8f0" font-size="14" font-weight="700">Executor 1</text>
  <text x="770" y="87" text-anchor="middle" fill="#94a3b8" font-size="11">task slots · cache · shuffle</text>
  <rect x="660" y="190" width="220" height="95" rx="14" fill="#0f1b2d" stroke="#34d399"/>
  <text x="770" y="219" text-anchor="middle" fill="#e2e8f0" font-size="14" font-weight="700">Executor 2</text>
  <text x="770" y="242" text-anchor="middle" fill="#94a3b8" font-size="11">task slots · cache · shuffle</text>

  <path d="M250 175 H350" stroke="#5eead4" stroke-width="2" marker-end="url(#arrow-run)"/>
  <path d="M250 215 H350 V220" stroke="#5eead4" stroke-width="2" marker-end="url(#arrow-run)"/>
  <path d="M560 82 H660" stroke="#5eead4" stroke-width="2" marker-end="url(#arrow-run)"/>
  <path d="M560 238 H660" stroke="#5eead4" stroke-width="2" marker-end="url(#arrow-run)"/>
  <text x="275" y="164" fill="#94a3b8" font-size="10">register / request</text>
  <text x="575" y="70" fill="#94a3b8" font-size="10">launch</text>
  <text x="575" y="226" fill="#94a3b8" font-size="10">launch</text>
</svg>
<p class="diagram-caption">Драйвер не считает данные: он строит план и координирует. Executor-ы выполняют task-и; cluster manager только выделяет ресурсы.</p>
</section>

<section id="standalone-vs-yarn">
<h2>Почему YARN, а не только standalone</h2>
<table class="theory-table">
<thead><tr><th>Критерий</th><th>Spark standalone</th><th>YARN</th></tr></thead>
<tbody>
<tr><td>Назначение</td><td>Выделенный Spark-кластер</td><td>Общий кластер Hadoop для многих приложений</td></tr>
<tr><td>Ресурсы</td><td>Фиксированные воркеры и cores</td><td>Контейнеры памяти/vcores, очереди Capacity/Fair</td></tr>
<tr><td>Многопользовательность</td><td>Ограниченная</td><td>Очереди, лимиты, приоритеты, изоляция приложений</td></tr>
<tr><td>Экосистема</td><td>Только Spark</td><td>Spark, Hive, MapReduce, Tez и другие</td></tr>
<tr><td>Отказоустойчивость</td><td>Зависит от Master/worker</td><td>RM HA, несколько NodeManager-ов</td></tr>
<tr><td>Сложность</td><td>Низкая: проще запустить и понять</td><td>Выше: конфиги, очереди, контейнеры, логи</td></tr>
<tr><td>Когда выбирать</td><td>Учебный стенд, отдельный Spark-кластер</td><td>Корпоративный кластер с общими ресурсами</td></tr>
</tbody>
</table>
<p>В корпоративной среде YARN часто уже есть: он обслуживает Hive, Spark и другие движки, умеет делить ресурсы между командами и не требует отдельного Spark-кластера. Цена — больше настроек и диагностики.</p>
</section>

<section id="containers">
<h2>Контейнеры и очереди</h2>
<p>В YARN executor — это <b>контейнер</b>: память + vcores на NodeManager. Приложение просит контейнеры у ResourceManager; если очередь заполнена или запрос больше <code>maximum-allocation-mb</code>, приложение ждёт в <code>ACCEPTED</code>.</p>
<ul class="checklist">
<li><code>executor.memory + memoryOverhead</code> должны влезать в контейнер.</li>
<li>Проверяйте <code>yarn queue -status default</code>, <code>yarn application -list -appStates ALL</code>, <code>yarn node -list</code>.</li>
<li>Exit 137 — память/OOM kill, 143 — штатное завершение; смотрите логи контейнера.</li>
<li>В standalone аналог — cores/memory воркера; в стенде 4 cores / 4 GB.</li>
</ul>
</section>
""",
    },
    {
        "slug": "best-practices",
        "kicker": "практика",
        "title": "Лучшие практики и конфиги",
        "summary": "Стартовые значения для Spark-сессии, партиций, файлов, executor-ов и HDFS-репликации — с формулами и оговорками.",
        "read": "12 мин",
        "toc": [
            ("session", "Сессия"),
            ("sizing", "Executor и драйвер"),
            ("partitions", "Партиции и shuffle"),
            ("storage", "Файлы и HDFS"),
            ("checklist", "Чек-лист"),
        ],
        "body": """
<section id="session">
<h2>Шаблон Spark-сессии</h2>
<p>Это <b>стартовые</b>, а не универсальные значения. Их проверяют на своих данных: размер, ширина строк, skew и железо меняют ответ.</p>
<pre><code class="language-python">spark = (SparkSession.builder
    .appName("etl")
    .config("spark.executor.memory", "4g")
    .config("spark.executor.memoryOverhead", "1g")
    .config("spark.executor.cores", "4")
    .config("spark.executor.instances", "4")          # YARN; в standalone — spark.cores.max
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "64")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128m")
    .config("spark.sql.files.maxPartitionBytes", "128m")
    .config("spark.sql.autoBroadcastJoinThreshold", "10m")
    .config("spark.sql.parquet.compression.codec", "snappy")
    .getOrCreate())</code></pre>
<p class="note"><b>Static vs runtime:</b> memory/cores/instances задаются при создании сессии или в <code>spark-submit</code>; <code>shuffle.partitions</code> и AQE можно менять через <code>spark.conf.set</code> до действия. На standalone <code>spark.executor.instances</code> не рулит — используйте <code>spark.cores.max</code> и <code>spark.executor.cores</code>.</p>
</section>

<section id="sizing">
<h2>Executor и драйвер</h2>
<table class="theory-table">
<thead><tr><th>Параметр</th><th>Стартовое значение</th><th>Почему</th></tr></thead>
<tbody>
<tr><td><code>executor.cores</code></td><td>4–5</td><td>Больше cores на executor — меньше параллельных JVM, но выше конкуренция за память и GC.</td></tr>
<tr><td><code>executor.memory</code></td><td>4–8 ГБ</td><td>Слишком мало — spill/OOM; слишком много — длинный GC и неэффективное использование.</td></tr>
<tr><td><code>memoryOverhead</code></td><td>10–20% от memory, минимум 384 МБ</td><td>Python-воркеры, off-heap, native-библиотеки; при exit 137 увеличивают в первую очередь её.</td></tr>
<tr><td><code>executor.instances</code></td><td>По числу узлов/очереди</td><td>YARN запускает контейнеры; в standalone ограничивайте <code>spark.cores.max</code>.</td></tr>
<tr><td><code>driver.memory</code></td><td>2–4 ГБ</td><td>Драйвер держит план, UI и результаты <code>collect()</code>; для больших результатов не спасает.</td></tr>
</tbody>
</table>
<p><b>Оценка:</b> если узлу нужно 16 параллельных task-ов по 1 core, то 4 executor-а × 4 cores = 16 слотов. Память контейнера = <code>executor.memory + memoryOverhead</code>; она должна влезать в лимит YARN.</p>
</section>

<section id="partitions">
<h2>Партиции и shuffle</h2>
<table class="theory-table">
<thead><tr><th>Что</th><th>Ориентир</th><th>Как считать</th></tr></thead>
<tbody>
<tr><td>Размер partition/task</td><td>128–200 МБ</td><td>Не делайте тысячи крошечных задач и одну гигантскую.</td></tr>
<tr><td><code>shuffle.partitions</code></td><td>64–200 для стенда; 2–3× cores</td><td>Или <code>ceil(shuffle_bytes / 128 МБ)</code>, затем проверьте AQE coalesce.</td></tr>
<tr><td>Число файлов</td><td>128–512 МБ на файл</td><td>Меньше файлов — меньше метаданных; не сваливайте всё в один файл.</td></tr>
<tr><td>Партиции таблицы</td><td>Низкая кардинальность</td><td><code>dt</code>, <code>region</code>; не <code>user_id</code> с миллионами значений.</td></tr>
</tbody>
</table>
<p><code>repartition(N)</code> делает полный shuffle и выравнивает партиции; <code>coalesce(N)</code> только склеивает соседние и дешевле, но может оставить перекос. <code>repartitionByRange</code> полезен для диапазонов. После shuffle AQE может склеить мелкие партиции, ориентируясь на <code>advisoryPartitionSizeInBytes</code>.</p>
</section>

<section id="storage">
<h2>Файлы, HDFS и репликация</h2>
<table class="theory-table">
<thead><tr><th>Решение</th><th>Стартовое значение</th><th>Оговорка</th></tr></thead>
<tbody>
<tr><td>HDFS block size</td><td>128 МБ</td><td>Меняется <code>dfs.blocksize</code>; слишком мелкий блок — много задач и метаданных.</td></tr>
<tr><td>Replication</td><td>3 в production, 1 в лаборатории</td><td>3 копии переживают отказ узлов; 1 экономит диск, но данные не защищены.</td></tr>
<tr><td>Формат</td><td>Parquet + Snappy</td><td>Колоночный, дефолт Spark; ORC сравнивайте на своих данных.</td></tr>
<tr><td>Compression</td><td>Snappy для скорости, Zstd для размера</td><td>Проверяйте CPU и совместимость с потребителями.</td></tr>
<tr><td>Cache</td><td>Только для 2+ использований</td><td><code>cache()</code> ленивый; при нехватке памяти блоки вытесняются.</td></tr>
</tbody>
</table>
</section>

<section id="checklist">
<h2>Чек-лист выбора конфига</h2>
<ol class="steps">
<li>Оцените объём входа и ширину строк — от этого зависит число партиций и памяти.</li>
<li>Начните с 4 cores / 4–8 ГБ на executor и 10–20% overhead.</li>
<li>Поставьте целевой размер task 128–200 МБ; проверьте фактический в Spark UI.</li>
<li>Включите AQE, но не считайте, что он лечит любой skew; проверяйте <code>isSkewJoin</code>.</li>
<li>Пишите файлами 128–512 МБ; не создавайте тысячи мелких файлов.</li>
<li>Для production-данных — replication 3; для учебного стенда — 1.</li>
<li>Меряйте минимум 3 прогона, смотрите план, shuffle и max/median task time.</li>
</ol>
<p class="note"><b>Не копируйте конфиг вслепую.</b> Один и тот же набор параметров на разных данных даёт разный результат; «лучшая практика» — это стартовая гипотеза для замера.</p>
</section>
""",
    },
    {
        "slug": "glossary",
        "kicker": "словарь",
        "title": "Основные термины",
        "summary": "Короткий словарь понятий, которые встречаются в задачах, схемах и разборах.",
        "read": "7 мин",
        "toc": [("terms", "Термины")],
        "body": """
<section id="terms">
<h2>Термины</h2>
<table class="theory-table term-table">
<thead><tr><th>Термин</th><th>Что это</th><th>Где проявляется</th></tr></thead>
<tbody>
<tr><td><b>Driver</b></td><td>Процесс, который строит план, планирует задачи и собирает результат.</td><td>Airflow/Jupyter в client mode; <code>spark.driver.memory</code>.</td></tr>
<tr><td><b>Executor</b></td><td>JVM на воркере, выполняющая task-и и хранящая cache/shuffle.</td><td>Spark UI → Executors; <code>executor.memory/cores</code>.</td></tr>
<tr><td><b>Cluster manager</b></td><td>Сервис, выдающий ресурсы: standalone Master или YARN RM.</td><td><code>spark://...</code> или <code>--master yarn</code>.</td></tr>
<tr><td><b>Application</b></td><td>Один запуск Spark-программы со своим драйвером и executor-ами.</td><td>YARN application, Spark UI.</td></tr>
<tr><td><b>Job</b></td><td>Работа, запущенная одним action (<code>count</code>, <code>write</code>).</td><td>Spark UI → Jobs.</td></tr>
<tr><td><b>Stage</b></td><td>Часть job между shuffle-границами.</td><td>Spark UI → Stages.</td></tr>
<tr><td><b>Task</b></td><td>Единица работы над одной партицией внутри stage.</td><td>Число task-ов, max/median task time.</td></tr>
<tr><td><b>Partition</b></td><td>Часть данных, обрабатываемая одной task-ой.</td><td><code>repartition</code>, <code>coalesce</code>, <code>getNumPartitions()</code>.</td></tr>
<tr><td><b>Shuffle</b></td><td>Обмен данными между партициями по ключу; дорогая операция.</td><td>Shuffle read/write, <code>Exchange</code> в плане.</td></tr>
<tr><td><b>Narrow / Wide</b></td><td>Narrow не требует обмена (select/filter), wide требует (join/groupBy).</td><td>Границы stage.</td></tr>
<tr><td><b>DAG</b></td><td>Граф зависимостей операций и задач.</td><td>Spark DAG, Airflow DAG.</td></tr>
<tr><td><b>DataFrame / RDD</b></td><td>DataFrame — таблица со схемой и Catalyst; RDD — ниже уровнем, без оптимизатора.</td><td>Предпочитайте DataFrame/SQL.</td></tr>
<tr><td><b>Catalyst</b></td><td>Оптимизатор планов Spark: pruning, predicate pushdown, join selection, codegen.</td><td><code>explain("formatted")</code>.</td></tr>
<tr><td><b>AQE</b></td><td>Adaptive Query Execution: перестраивает план после shuffle.</td><td><code>AdaptiveSparkPlan</code>, coalesce, skew join.</td></tr>
<tr><td><b>Broadcast join</b></td><td>Маленькая таблица копируется на executor-ы вместо shuffle.</td><td><code>BroadcastHashJoin</code>, порог 10 МБ.</td></tr>
<tr><td><b>Skew</b></td><td>Один ключ даёт большинство строк; одна task тянет всё.</td><td>max task time ≫ median; salting.</td></tr>
<tr><td><b>Salting</b></td><td>Добавление случайной соли к горячему ключу и вторая агрегация.</td><td>Ручное лечение skew в groupBy/join.</td></tr>
<tr><td><b>Partition pruning</b></td><td>Чтение только нужных каталогов-партиций.</td><td>Фильтр по <code>dt</code>, <code>PartitionFilters</code>.</td></tr>
<tr><td><b>Column pruning</b></td><td>Чтение только нужных колонок из Parquet/ORC.</td><td><code>ReadSchema</code>, <code>select</code>.</td></tr>
<tr><td><b>Predicate pushdown</b></td><td>Перенос фильтра ближе к источнику данных.</td><td><code>PushedFilters</code> в плане.</td></tr>
<tr><td><b>Cache / persist</b></td><td>Материализация DataFrame в памяти/на диске executor-ов.</td><td><code>cache()</code>, Storage в Spark UI, <code>unpersist()</code>.</td></tr>
<tr><td><b>HDFS block</b></td><td>Кусок файла размером обычно 128 МБ; единица хранения и репликации.</td><td><code>dfs.blocksize</code>, <code>hdfs fsck</code>.</td></tr>
<tr><td><b>Replication</b></td><td>Число копий каждого блока HDFS.</td><td>3 в production, 1 в стенде; <code>dfs.replication</code>.</td></tr>
<tr><td><b>NameNode / DataNode</b></td><td>NameNode хранит метаданные, DataNode — блоки.</td><td>HDFS UI :9870, <code>hdfs dfsadmin -report</code>.</td></tr>
<tr><td><b>Container</b></td><td>Единица ресурсов YARN: память + vcores на NodeManager.</td><td>Exit 137/143, <code>yarn_containers</code>.</td></tr>
<tr><td><b>Queue</b></td><td>Очередь YARN с capacity/maximum-capacity.</td><td><code>yarn queue -status default</code>.</td></tr>
<tr><td><b>Slot</b></td><td>Слот пула Airflow или ядро executor-а, доступное для task.</td><td>Admin → Pools, Spark UI.</td></tr>
</tbody>
</table>
</section>
""",
    },
]

THEORY_BY_SLUG = {page["slug"]: page for page in THEORY_PAGES}

TASK_THEORY = {
    "py-skew-join": ["pyspark-elements", "execution", "spark-runtime", "best-practices"],
    "py-small-files": ["pyspark-elements", "storage", "execution", "best-practices"],
    "py-broadcast-join": ["pyspark-elements", "execution", "spark-runtime", "best-practices"],
    "py-partition-pruning": ["pyspark-elements", "storage", "execution"],
    "py-column-pruning": ["pyspark-elements", "storage", "execution"],
    "py-udf-native": ["pyspark-elements", "execution", "spark-runtime"],
    "py-cache-reuse": ["pyspark-elements", "execution", "spark-runtime"],
    "py-aqe-coalesce": ["pyspark-elements", "execution", "spark-runtime", "best-practices"],
    "py-join-order": ["pyspark-elements", "execution", "best-practices"],
    "py-repartition-coalesce": ["pyspark-elements", "execution", "storage", "best-practices"],
    "py-parquet-vs-orc": ["pyspark-elements", "storage", "best-practices"],
    "py-collect-antipattern": ["pyspark-elements", "spark-runtime", "best-practices"],
    "py-groupby-skew": ["pyspark-elements", "execution", "best-practices"],
    "py-session-config": ["pyspark-elements", "spark-runtime", "best-practices"],
    "yarn-app-accepted": ["spark-runtime", "architecture", "best-practices"],
    "yarn-memory-killed": ["spark-runtime", "best-practices"],
    "yarn-am-exit-1": ["spark-runtime", "architecture"],
    "yarn-staging-permission": ["spark-runtime", "architecture"],
    "yarn-node-unhealthy": ["spark-runtime", "architecture"],
    "yarn-executor-lost": ["spark-runtime", "architecture", "best-practices"],
    "yarn-queue-full": ["spark-runtime", "architecture"],
    "yarn-wrong-master": ["spark-runtime", "architecture"],
    "airflow-oom": ["architecture", "spark-runtime", "best-practices"],
    "airflow-skew": ["execution", "architecture", "best-practices"],
    "airflow-zombie": ["architecture", "spark-runtime"],
    "airflow-retry": ["architecture", "best-practices"],
    "airflow-pool": ["architecture", "spark-runtime", "best-practices"],
    "airflow-sla": ["architecture", "best-practices"],
}

DEFAULT_THEORY = {
    "pyspark": ["pyspark-elements", "execution", "spark-runtime"],
    "yarn": ["spark-runtime", "architecture"],
    "airflow": ["architecture", "best-practices"],
}


def pages_for_task(task: dict[str, Any]) -> list[dict[str, Any]]:
    slugs = TASK_THEORY.get(task["id"]) or DEFAULT_THEORY.get(task["topic"], [])
    return [THEORY_BY_SLUG[slug] for slug in slugs if slug in THEORY_BY_SLUG]


def tasks_for_page(slug: str, tasks: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [task for task in tasks if slug in TASK_THEORY.get(task["id"], DEFAULT_THEORY.get(task["topic"], []))]


def missing_task_theory(task_ids: list[str]) -> list[str]:
    return [
        task_id
        for task_id in task_ids
        if not any(slug in THEORY_BY_SLUG for slug in TASK_THEORY.get(task_id, []))
    ]
