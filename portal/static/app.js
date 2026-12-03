async function refreshStatuses() {
  try {
    const response = await fetch("/api/status", { headers: { Accept: "application/json" } });
    if (!response.ok) throw new Error("HTTP " + response.status);
    const data = await response.json();
    for (const service of data.services) {
      const dot = document.querySelector(`[data-status-for="${service.id}"]`);
      if (dot) {
        dot.className = "dot " + service.status;
        dot.title = service.detail;
      }
      const detail = document.querySelector(`[data-detail-for="${service.id}"]`);
      if (detail) detail.textContent = service.detail;
    }
  } catch (error) {
    document.querySelectorAll("[data-status-for]").forEach((dot) => {
      dot.className = "dot down";
      dot.title = "portal: " + error.message;
    });
  }
}

refreshStatuses();
setInterval(refreshStatuses, 15000);

const FILTER_STORAGE_KEY = "hadoop-lab.task-filters";
const FILTER_VALUES = {
  topic: ["all", "pyspark", "yarn", "airflow"],
  difficulty: ["all", "basic", "medium", "hard"],
  status: ["all", "unsolved", "solved"],
};
const filterState = { topic: "all", difficulty: "all", status: "all" };

function loadFilterState() {
  try {
    const stored = JSON.parse(window.localStorage.getItem(FILTER_STORAGE_KEY) || "{}");
    for (const type of Object.keys(filterState)) {
      if (FILTER_VALUES[type].includes(stored[type])) filterState[type] = stored[type];
    }
  } catch (error) {
    // localStorage may be unavailable or contain broken JSON; defaults are fine.
  }
}

function saveFilterState() {
  try {
    window.localStorage.setItem(FILTER_STORAGE_KEY, JSON.stringify(filterState));
  } catch (error) {
    // private mode / disabled storage: filters still work for the current page.
  }
}

function syncFilterButtons() {
  for (const type of Object.keys(filterState)) {
    document.querySelectorAll(`[data-filter="${type}"]`).forEach((button) => {
      button.classList.toggle("active", button.dataset.value === filterState[type]);
    });
  }
}

function applyFilters() {
  const cards = Array.from(document.querySelectorAll(".task-card"));
  let visible = 0;
  for (const card of cards) {
    const topicOk = filterState.topic === "all" || card.dataset.topic === filterState.topic;
    const difficultyOk =
      filterState.difficulty === "all" || card.dataset.difficulty === filterState.difficulty;
    let statusOk = true;
    if (filterState.status === "solved") statusOk = card.dataset.solved === "1";
    if (filterState.status === "unsolved") statusOk = card.dataset.solved === "0";
    const show = topicOk && difficultyOk && statusOk;
    card.hidden = !show;
    if (show) visible += 1;
  }
  const empty = document.getElementById("task-empty");
  if (empty) empty.hidden = visible > 0;
}

loadFilterState();
syncFilterButtons();
applyFilters();

document.querySelectorAll("[data-filter]").forEach((button) => {
  button.addEventListener("click", () => {
    const type = button.dataset.filter;
    filterState[type] = button.dataset.value;
    syncFilterButtons();
    applyFilters();
    saveFilterState();
  });
});

const solveButton = document.getElementById("solve-btn");
if (solveButton) {
  solveButton.addEventListener("click", async () => {
    const solved = solveButton.dataset.solved !== "true";
    solveButton.disabled = true;
    try {
      const response = await fetch(`/api/tasks/${solveButton.dataset.taskId}/solved`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ solved }),
      });
      if (!response.ok) throw new Error("HTTP " + response.status);
      window.location.reload();
    } catch (error) {
      solveButton.disabled = false;
      window.alert("Не удалось сохранить прогресс: " + error.message);
    }
  });
}

function fallbackCopy(text) {
  const area = document.createElement("textarea");
  area.value = text;
  area.setAttribute("readonly", "");
  area.style.position = "fixed";
  area.style.opacity = "0";
  document.body.appendChild(area);
  area.select();
  let ok = false;
  try {
    ok = document.execCommand("copy");
  } catch (error) {
    ok = false;
  }
  document.body.removeChild(area);
  return ok;
}

async function copyCode(text) {
  if (navigator.clipboard && window.isSecureContext) {
    try {
      await navigator.clipboard.writeText(text);
      return true;
    } catch (error) {
      // fall through to execCommand
    }
  }
  return fallbackCopy(text);
}

function addCopyButtons() {
  document.querySelectorAll("pre").forEach((pre) => {
    if (pre.dataset.copyReady) return;
    const code = pre.querySelector("code");
    if (!code) return;
    pre.dataset.copyReady = "1";

    const button = document.createElement("button");
    button.type = "button";
    button.className = "copy-btn";
    button.textContent = "Копировать";
    button.setAttribute("aria-label", "Скопировать код");
    button.addEventListener("click", async (event) => {
      event.preventDefault();
      event.stopPropagation();
      const ok = await copyCode(code.innerText);
      button.textContent = ok ? "Скопировано" : "Не удалось";
      button.classList.toggle("copied", ok);
      window.setTimeout(() => {
        button.textContent = "Копировать";
        button.classList.remove("copied");
      }, 1600);
    });

    const wrapper = document.createElement("div");
    wrapper.className = "code-wrap";
    pre.parentNode.insertBefore(wrapper, pre);
    wrapper.appendChild(pre);
    wrapper.appendChild(button);
  });
}

addCopyButtons();

const GLOSSARY = {
  "aqe": {
    title: "AQE — Adaptive Query Execution",
    what: "Перестраивает план после shuffle: склеивает мелкие партиции и разбивает перекошенные.",
    onByDefault: "Включён в Spark 3.3 по умолчанию (spark.sql.adaptive.enabled=true).",
    when: "Помогает на join/groupBy с неравномерными партициями; перекос в groupBy сам не лечит.",
  },
  "aqe skew join": {
    title: "AQE skew join",
    what: "Адаптивное разбиение перекошенной стороны join на более мелкие задачи.",
    onByDefault: "Включён вместе с AQE (spark.sql.adaptive.skewJoin.enabled=true).",
    when: "Когда один ключ даёт огромную партицию в join; для groupBy нужен salting.",
  },
  "skew": {
    title: "Skew (перекос)",
    what: "Один ключ даёт большинство строк, и одна задача тянет почти весь объём.",
    onByDefault: "Как явление не лечится; AQE skew join включён, salting — вручную.",
    when: "Если max task time в разы больше медианы и один ключ доминирует.",
  },
  "broadcast join": {
    title: "Broadcast join",
    what: "Маленькая таблица копируется на каждый executor, большая не перемешивается.",
    onByDefault: "Автоматически до 10 МБ (autoBroadcastJoinThreshold).",
    when: "Маленький справочник в join; принудительно — если статистика врёт, но есть риск OOM.",
  },
  "broadcast": {
    title: "Broadcast",
    what: "Копирование небольшой таблицы на все executor-ы вместо shuffle.",
    onByDefault: "Порог 10 МБ, Spark решает сам.",
    when: "Для маленьких справочников; явный broadcast() — когда авто-выбор не сработал.",
  },
  "partition pruning": {
    title: "Partition pruning",
    what: "Чтение только тех каталогов-партиций, которые подходят под фильтр.",
    onByDefault: "Работает автоматически, если фильтр по колонке партиции (например, dt).",
    when: "Партиционированные таблицы и фильтр по дате/региону; функция над колонкой ломает pruning.",
  },
  "column pruning": {
    title: "Column pruning",
    what: "Parquet/ORC читают только те колонки, которые нужны плану.",
    onByDefault: "Да, если Catalyst видит select нужных колонок.",
    when: "Широкие таблицы; select нужных колонок до join/агрегации уменьшает I/O.",
  },
  "shuffle": {
    title: "Shuffle",
    what: "Перераспределение строк между партициями для join/groupBy.",
    onByDefault: "Число партиций — spark.sql.shuffle.partitions=200; AQE может склеить их.",
    when: "Дорогая операция; уменьшайте вход, включайте AQE, подбирайте число партиций.",
  },
  "executor": {
    title: "Executor",
    what: "JVM-процесс на воркере, который выполняет задачи и хранит данные.",
    onByDefault: "Размер задаётся spark.executor.memory/cores/instances.",
    when: "Настройка параллелизма и памяти; в стенде воркер 4 ядра/4 ГБ.",
  },
  "driver": {
    title: "Driver",
    what: "Процесс, который создаёт SparkSession, строит план и управляет задачами.",
    onByDefault: "В client mode работает в контейнере Airflow/Jupyter.",
    when: "Его память важна для collect(), UI и планирования; не тяните большие данные в драйвер.",
  },
  "udf": {
    title: "UDF — User-Defined Function",
    what: "Пользовательская функция, обычно Python, выполняемая вне JVM.",
    onByDefault: "Не оптимизируется Catalyst и требует сериализации строк.",
    when: "Только если нет встроенной функции; иначе теряете code generation.",
  },
  "cache": {
    title: "Cache / persist",
    what: "Материализует DataFrame в памяти или на диске executor-ов.",
    onByDefault: "Выключено; cache()/persist() вызываются вручную.",
    when: "DataFrame используется 2+ раза; после работы нужен unpersist().",
  },
  "coalesce": {
    title: "Coalesce",
    what: "Уменьшает число партиций без полного shuffle.",
    onByDefault: "Вручную; AQE умеет склеивать партиции после shuffle.",
    when: "После фильтра или перед записью, когда нужно меньше файлов без обмена данными.",
  },
  "repartition": {
    title: "Repartition",
    what: "Перераспределяет данные в N партиций через shuffle.",
    onByDefault: "Вручную; число shuffle-партиций задаётся отдельно.",
    when: "Нужны ровные файлы или равномерная нагрузка; дороже coalesce.",
  },
  "parquet": {
    title: "Parquet",
    what: "Колоночный формат хранения с типами, статистикой и сжатием.",
    onByDefault: "Формат по умолчанию для записи в Spark (snappy).",
    when: "Дефолт Spark/Delta/Iceberg; хорошо работает с column pruning и predicate pushdown.",
  },
  "orc": {
    title: "ORC",
    what: "Колоночный формат, популярный в Hive-стеке.",
    onByDefault: "Только явным .orc(); автоматической конвертации нет.",
    when: "Hive-стек или выигрыш по размеру/чтению на ваших данных; проверяйте замером.",
  },
  "hdfs": {
    title: "HDFS",
    what: "Распределённая файловая система Hadoop: NameNode + DataNode.",
    onByDefault: "Хранилище стенда, fs.defaultFS=hdfs://namenode:9000.",
    when: "Хранение таблиц и результатов; пути вида /data/tasks/<table>.",
  },
  "yarn": {
    title: "YARN",
    what: "Resource manager Hadoop: ResourceManager выдаёт контейнеры, NodeManager их запускает.",
    onByDefault: "В стенде RM :8088, очередь default, воркер 4 ГБ/4 vCPU.",
    when: "Запуск Spark на YARN; диагностика ACCEPTED, exit 137 и очередей.",
  },
  "dag": {
    title: "DAG — Directed Acyclic Graph",
    what: "Граф задач Airflow с зависимостями и расписанием.",
    onByDefault: "DAG-и лежат в ./dags и подхватываются scheduler-ом.",
    when: "Оркестрация put → Spark → проверка; запуск по расписанию или вручную.",
  },
  "shuffle partitions": {
    title: "Shuffle partitions",
    what: "Число партиций, на которое делятся данные после shuffle.",
    onByDefault: "spark.sql.shuffle.partitions=200; AQE coalesce включён.",
    when: "Много мелких партиций — уменьшайте; слишком мало — не хватает параллелизма.",
  },
  "executor memory": {
    title: "Executor memory",
    what: "Память JVM executor-а; к ней добавляется memoryOverhead.",
    onByDefault: "Задаётся spark.executor.memory при создании сессии.",
    when: "Мало памяти — spill/OOM; больше памяти не всегда быстрее, важен баланс с ядрами.",
  },
  "memoryoverhead": {
    title: "Memory overhead",
    what: "Дополнительная память контейнера сверх executor.memory (обычно 384 МБ).",
    onByDefault: "spark.executor.memoryOverhead; YARN учитывает её в контейнере.",
    when: "Exit 137 / killed for memory — увеличьте overhead или уменьшите executor.memory.",
  },
  "oom": {
    title: "OOM — Out Of Memory",
    what: "Процессу не хватило памяти; Linux OOM killer завершает его сигналом SIGKILL (exit 137).",
    onByDefault: "Само не проходит; retries не помогают.",
    when: "collect(), слишком большой executor или мало memoryOverhead — уменьшайте данные или добавляйте память.",
  },
  "sla": {
    title: "SLA — Service Level Agreement",
    what: "Обещание, к какому времени задача должна завершиться.",
    onByDefault: "Задаётся у task через sla=timedelta(...); проверяется scheduler-ом.",
    when: "Для отчётных задач; SLA miss — сигнал, но не остановка задачи.",
  },
  "sla miss": {
    title: "SLA miss",
    what: "Запись Airflow о том, что Task Instance не уложился в SLA.",
    onByDefault: "Видна в Browse → SLA Misses; уведомления — через sla_miss_callback.",
    when: "Задача успешна, но отчёт опоздал — смотрите фактическое время и причину задержки.",
  },
  "zombie task": {
    title: "Zombie task",
    what: "Task Instance числится running, но scheduler давно не получал heartbeat.",
    onByDefault: "Порог zombie_task_threshold (обычно 300 с); затем задача переводится в failed.",
    when: "Задача зависла, worker умер или потеряна сеть — лечите причину, а не только Clear.",
  },
  "pool": {
    title: "Pool",
    what: "Именованный лимит слотов Airflow для одновременных задач.",
    onByDefault: "Задачи без пула идут в default_pool; размер задаётся в Admin → Pools.",
    when: "Задачи в queued при свободном CPU — проверьте slots и pool_slots.",
  },
  "localexecutor": {
    title: "LocalExecutor",
    what: "Исполнитель Airflow, который запускает задачи в процессе scheduler-а (в стенде — в его контейнере).",
    onByDefault: "В стенде AIRFLOW__CORE__EXECUTOR=LocalExecutor.",
    when: "Нет изоляции памяти по задачам: OOM одной задачи может затронуть контейнер scheduler-а.",
  },
};

const termMap = new Map(Object.keys(GLOSSARY).map((key) => [key.toLowerCase(), key]));
const termPattern = new RegExp(
  `\\b(${Object.keys(GLOSSARY)
    .sort((a, b) => b.length - a.length)
    .map((key) => key.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"))
    .join("|")})\\b`,
  "gi"
);

function applyGlossary() {
  const roots = document.querySelectorAll(".rich");
  if (!roots.length) return;

  const seenByRoot = new Map();
  const walker = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT, {
    acceptNode(node) {
      const parent = node.parentElement;
      if (!parent) return NodeFilter.FILTER_REJECT;
      if (!parent.closest(".rich")) return NodeFilter.FILTER_REJECT;
      if (parent.closest("pre, code, a, button, summary, h1, h2, h3, h4, .term, .copy-btn")) {
        return NodeFilter.FILTER_REJECT;
      }
      if (!node.nodeValue.trim()) return NodeFilter.FILTER_REJECT;
      return NodeFilter.FILTER_ACCEPT;
    },
  });

  const nodes = [];
  while (walker.nextNode()) nodes.push(walker.currentNode);

  for (const node of nodes) {
    const root = node.parentElement.closest(".rich");
    if (!root) continue;
    if (!seenByRoot.has(root)) seenByRoot.set(root, new Set());
    const seen = seenByRoot.get(root);
    const text = node.nodeValue;
    let last = 0;
    let match;
    let fragment = null;
    termPattern.lastIndex = 0;

    while ((match = termPattern.exec(text)) !== null) {
      const key = termMap.get(match[0].toLowerCase());
      if (!key) continue;
      if (!fragment) fragment = document.createDocumentFragment();
      if (match.index > last) fragment.append(text.slice(last, match.index));
      if (seen.has(key)) {
        fragment.append(match[0]);
      } else {
        const span = document.createElement("span");
        span.className = "term";
        span.dataset.term = key;
        span.tabIndex = 0;
        span.textContent = match[0];
        fragment.append(span);
        seen.add(key);
      }
      last = match.index + match[0].length;
    }

    if (!fragment) continue;
    fragment.append(text.slice(last));
    node.parentNode.replaceChild(fragment, node);
  }
}

const tip = document.createElement("div");
tip.className = "term-tip";
tip.setAttribute("role", "tooltip");
tip.hidden = true;
document.body.appendChild(tip);

function hideTermTip() {
  tip.hidden = true;
}

function showTermTip(term) {
  const entry = GLOSSARY[term.dataset.term];
  if (!entry) return;
  tip.innerHTML = `
    <strong>${entry.title}</strong>
    <p>${entry.what}</p>
    <p><b>По умолчанию:</b> ${entry.onByDefault}</p>
    <p><b>Когда помогает:</b> ${entry.when}</p>
  `;
  tip.hidden = false;
  const rect = term.getBoundingClientRect();
  const maxLeft = window.innerWidth - tip.offsetWidth - 12;
  const left = Math.max(12, Math.min(rect.left, maxLeft));
  let top = rect.top - tip.offsetHeight - 10;
  if (rect.top < window.innerHeight / 2 || top < 10) {
    top = rect.bottom + 10;
  }
  if (top + tip.offsetHeight > window.innerHeight - 10) {
    top = Math.max(10, rect.top - tip.offsetHeight - 10);
  }
  tip.style.left = `${left}px`;
  tip.style.top = `${top}px`;
}

document.addEventListener("mouseover", (event) => {
  const term = event.target.closest(".term");
  if (term) showTermTip(term);
});
document.addEventListener("mouseout", (event) => {
  const term = event.target.closest(".term");
  if (term && !term.contains(event.relatedTarget)) hideTermTip();
});
document.addEventListener("focusin", (event) => {
  const term = event.target.closest(".term");
  if (term) showTermTip(term);
});
document.addEventListener("focusout", () => hideTermTip());
document.addEventListener("click", (event) => {
  if (!event.target.closest(".term")) hideTermTip();
});
window.addEventListener("scroll", hideTermTip, { passive: true });

applyGlossary();

const resetHdfsButton = document.getElementById("hdfs-reset");
if (resetHdfsButton) {
  const resetStatus = document.getElementById("hdfs-reset-status");
  resetHdfsButton.addEventListener("click", async () => {
    const answer = window.prompt(
      "Сброс HDFS удалит пользовательские каталоги в /data, кроме 7 исходных таблиц.\n" +
      "Введите RESET для подтверждения:"
    );
    if (answer === null) return;
    if (answer.trim() !== "RESET") {
      resetStatus.textContent = "Отменено: нужно ввести RESET.";
      return;
    }

    resetHdfsButton.disabled = true;
    resetStatus.textContent = "Удаляю пользовательские каталоги…";
    try {
      const response = await fetch("/api/hdfs/reset", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ confirm: "RESET" }),
      });
      const data = await response.json();
      if (!response.ok) throw new Error(data.detail || "HTTP " + response.status);
      const errorSuffix = data.errors.length ? `, ошибок: ${data.errors.length}` : "";
      resetStatus.textContent =
        `Удалено: ${data.deleted.length}. Защищено таблиц: ${data.kept.length}${errorSuffix}.`;
    } catch (error) {
      resetStatus.textContent = "Не удалось сбросить: " + error.message;
    } finally {
      resetHdfsButton.disabled = false;
    }
  });
}
