"""Портал учебного стенда: продукты, задачник, решебник, таблицы, прогресс."""

from __future__ import annotations

import json
import os
import sqlite3
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel

from content import PRODUCTS, TABLES, TASKS
from theory import (
    THEORY_BY_SLUG,
    THEORY_PAGES,
    missing_task_theory,
    pages_for_task,
    tasks_for_page,
)

APP_DIR = Path(__file__).resolve().parent
DB_PATH = os.getenv("PORTAL_DB", "/data/portal.db")

HDFS_WEB = os.getenv("HDFS_WEB", "http://namenode:9870/webhdfs/v1")
HDFS_USER = os.getenv("HDFS_WEB_USER", "root")
PROTECTED_TABLES = (
    "users",
    "products",
    "orders",
    "events",
    "events_small",
    "yarn_apps",
    "yarn_containers",
)

app = FastAPI(title="Hadoop Lab Portal", docs_url=None, redoc_url=None)
app.mount("/static", StaticFiles(directory=str(APP_DIR / "static")), name="static")
templates = Jinja2Templates(directory=str(APP_DIR / "templates"))

TASKS_BY_ID = {task["id"]: task for task in TASKS}
TOPIC_LABELS = {"pyspark": "PySpark", "yarn": "YARN", "airflow": "Airflow"}
DIFFICULTY_LABELS = {"basic": "базовая", "medium": "средняя", "hard": "сложная"}

STATUS_CACHE: tuple[float, list[dict[str, Any]]] | None = None
STATUS_TTL = 5.0


class SolvedPayload(BaseModel):
    solved: bool


class HdfsResetPayload(BaseModel):
    confirm: str


def db() -> sqlite3.Connection:
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    with db() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS progress (
                task_id TEXT PRIMARY KEY,
                solved INTEGER NOT NULL DEFAULT 0,
                updated_at TEXT NOT NULL
            )
            """
        )


def solved_ids() -> set[str]:
    with db() as conn:
        rows = conn.execute("SELECT task_id FROM progress WHERE solved = 1").fetchall()
    return {row["task_id"] for row in rows}


def progress_summary() -> dict[str, Any]:
    solved = solved_ids()
    by_topic = {}
    for topic in ("pyspark", "yarn", "airflow"):
        total = sum(1 for task in TASKS if task["topic"] == topic)
        done = sum(1 for task in TASKS if task["topic"] == topic and task["id"] in solved)
        by_topic[topic] = {"solved": done, "total": total}
    return {
        "solved": len(solved),
        "total": len(TASKS),
        "by_topic": by_topic,
        "solved_ids": solved,
    }


def _get_json(url: str, timeout: float = 2.5) -> Any:
    request = urllib.request.Request(url, headers={"User-Agent": "hadoop-lab-portal/1.0"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.loads(response.read(200_000).decode("utf-8"))


def _service_status(service_id: str) -> dict[str, str]:
    try:
        if service_id == "airflow":
            data = _get_json(os.getenv("AIRFLOW_HEALTH_URL", "http://airflow-webserver:8080/health"))
            scheduler = data.get("scheduler", {}).get("status", "?")
            metadata = data.get("metadatabase", {}).get("status", "?")
            return {
                "status": "up" if scheduler == "healthy" and metadata == "healthy" else "warn",
                "detail": f"scheduler: {scheduler}, db: {metadata}",
            }
        if service_id == "yarn":
            data = _get_json(os.getenv("YARN_HEALTH_URL", "http://resourcemanager:8088/ws/v1/cluster/info"))
            info = data.get("clusterInfo", {})
            state = info.get("state", "?")
            try:
                metrics = _get_json(
                    os.getenv(
                        "YARN_METRICS_URL",
                        "http://resourcemanager:8088/ws/v1/cluster/metrics",
                    )
                )
                nodes = metrics.get("clusterMetrics", {}).get("activeNodes", "?")
            except Exception:  # noqa: BLE001 - метрики не должны ломать статус
                nodes = "?"
            return {
                "status": "up" if state == "STARTED" else "warn",
                "detail": f"{state}, узлов: {nodes}",
            }
        if service_id == "jupyter":
            data = _get_json(os.getenv("JUPYTER_HEALTH_URL", "http://jupyter:8888/api"))
            return {"status": "up", "detail": f"Jupyter {data.get('version', '?')}"}
        if service_id == "spark":
            data = _get_json(os.getenv("SPARK_HEALTH_URL", "http://spark-master:8080/json/"))
            state = data.get("status", "?")
            workers = data.get("aliveworkers", 0)
            return {
                "status": "up" if state == "ALIVE" else "warn",
                "detail": f"{state}, воркеров: {workers}",
            }
        if service_id == "hdfs":
            url = os.getenv(
                "HDFS_HEALTH_URL",
                "http://namenode:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeStatus",
            )
            data = _get_json(url)
            beans = data.get("beans") or [{}]
            state = beans[0].get("State", "?")
            return {
                "status": "up" if str(state).lower() == "active" else "warn",
                "detail": f"NameNode: {state}",
            }
    except Exception as exc:  # noqa: BLE001 - статус должен показывать любую ошибку
        return {"status": "down", "detail": type(exc).__name__ + ": " + str(exc)[:90]}
    return {"status": "down", "detail": "нет проверки"}


def statuses() -> list[dict[str, Any]]:
    global STATUS_CACHE
    now = datetime.now(tz=timezone.utc).timestamp()
    if STATUS_CACHE and now - STATUS_CACHE[0] < STATUS_TTL:
        return STATUS_CACHE[1]
    result = []
    for product in PRODUCTS:
        check = _service_status(product["id"])
        result.append(
            {
                "id": product["id"],
                "status": check["status"],
                "detail": check["detail"],
                "checked_at": datetime.now().strftime("%H:%M:%S"),
            }
        )
    STATUS_CACHE = (now, result)
    return result


@app.on_event("startup")
def on_startup() -> None:
    init_db()
    missing = missing_task_theory([task["id"] for task in TASKS])
    if missing:
        raise RuntimeError(
            "У задач нет ссылок на теорию: " + ", ".join(missing)
        )


def _hdfs_request(method: str, path: str, params: dict[str, str] | None = None) -> Any:
    query = {"user.name": HDFS_USER}
    query.update(params or {})
    url = f"{HDFS_WEB}{path}?{urllib.parse.urlencode(query)}"
    request = urllib.request.Request(url, method=method)
    with urllib.request.urlopen(request, timeout=20) as response:
        return json.loads(response.read(200_000).decode("utf-8"))


def _hdfs_list(path: str) -> list[dict[str, Any]]:
    payload = _hdfs_request("GET", path, {"op": "LISTSTATUS"})
    return payload.get("FileStatuses", {}).get("FileStatus", [])


def _hdfs_delete(path: str) -> bool:
    payload = _hdfs_request("DELETE", path, {"op": "DELETE", "recursive": "true"})
    return bool(payload.get("boolean"))


@app.get("/")
def index(request: Request):
    progress = progress_summary()
    return templates.TemplateResponse(
        "index.html",
        {
            "request": request,
            "active": "index",
            "products": PRODUCTS,
            "stats": progress,
            "tables_count": len(TABLES),
        },
    )


@app.get("/theory")
def theory_index(request: Request):
    return templates.TemplateResponse(
        "theory/index.html",
        {
            "request": request,
            "active": "theory",
            "pages": THEORY_PAGES,
        },
    )


@app.get("/theory/{slug}")
def theory_page(request: Request, slug: str):
    page = THEORY_BY_SLUG.get(slug)
    if not page:
        raise HTTPException(status_code=404, detail="theory page not found")

    from_path = request.query_params.get("from", "")
    if not (from_path.startswith("/") and not from_path.startswith("//")):
        from_path = ""

    if from_path.startswith("/tasks/"):
        back_label = "← К задаче"
    elif from_path.startswith("/tasks"):
        back_label = "← К задачнику"
    elif from_path:
        back_label = "← Назад"
    else:
        from_path = "/theory"
        back_label = "← К теории"

    return templates.TemplateResponse(
        "theory/page.html",
        {
            "request": request,
            "active": "theory",
            "page": page,
            "pages": THEORY_PAGES,
            "back_url": from_path,
            "back_label": back_label,
            "from_path": from_path,
            "related_tasks": tasks_for_page(slug, TASKS),
            "topic_labels": TOPIC_LABELS,
        },
    )


@app.get("/tasks")
def tasks_page(request: Request):
    progress = progress_summary()
    counts = Counter(task["topic"] for task in TASKS)
    difficulties = Counter(task["difficulty"] for task in TASKS)
    return templates.TemplateResponse(
        "tasks.html",
        {
            "request": request,
            "active": "tasks",
            "tasks": TASKS,
            "stats": progress,
            "counts": counts,
            "difficulties": difficulties,
            "topic_labels": TOPIC_LABELS,
            "difficulty_labels": DIFFICULTY_LABELS,
        },
    )


@app.get("/tasks/{task_id}")
def task_page(request: Request, task_id: str):
    task = TASKS_BY_ID.get(task_id)
    if not task:
        raise HTTPException(status_code=404, detail="task not found")
    return templates.TemplateResponse(
        "task.html",
        {
            "request": request,
            "active": "tasks",
            "task": task,
            "solved": task_id in solved_ids(),
            "theory_links": pages_for_task(task),
            "topic_labels": TOPIC_LABELS,
            "difficulty_labels": DIFFICULTY_LABELS,
        },
    )


@app.get("/solutions")
def solutions_page(request: Request):
    groups = {
        "pyspark": [task for task in TASKS if task["topic"] == "pyspark"],
        "yarn": [task for task in TASKS if task["topic"] == "yarn"],
        "airflow": [task for task in TASKS if task["topic"] == "airflow"],
    }
    return templates.TemplateResponse(
        "solutions.html",
        {
            "request": request,
            "active": "solutions",
            "groups": groups,
            "topic_labels": TOPIC_LABELS,
            "difficulty_labels": DIFFICULTY_LABELS,
        },
    )


@app.get("/tables")
def tables_page(request: Request):
    return templates.TemplateResponse(
        "tables.html",
        {
            "request": request,
            "active": "tables",
            "tables": TABLES,
            "protected_tables": PROTECTED_TABLES,
        },
    )


@app.get("/api/status")
def api_status():
    return JSONResponse({"services": statuses()})


@app.get("/api/progress")
def api_progress():
    summary = progress_summary()
    return JSONResponse(
        {
            "solved": summary["solved"],
            "total": summary["total"],
            "by_topic": summary["by_topic"],
            "solved_ids": sorted(summary["solved_ids"]),
        }
    )


@app.post("/api/tasks/{task_id}/solved")
def api_set_solved(task_id: str, payload: SolvedPayload):
    if task_id not in TASKS_BY_ID:
        raise HTTPException(status_code=404, detail="task not found")
    with db() as conn:
        conn.execute(
            """
            INSERT INTO progress(task_id, solved, updated_at) VALUES (?, ?, ?)
            ON CONFLICT(task_id) DO UPDATE SET solved = excluded.solved, updated_at = excluded.updated_at
            """,
            (task_id, 1 if payload.solved else 0, datetime.now(tz=timezone.utc).isoformat()),
        )
    return {"task_id": task_id, "solved": payload.solved}


@app.post("/api/progress/reset")
def api_reset_progress():
    with db() as conn:
        conn.execute("DELETE FROM progress")
    return {"status": "reset"}


@app.post("/api/hdfs/reset")
def api_hdfs_reset(payload: HdfsResetPayload):
    if payload.confirm != "RESET":
        raise HTTPException(status_code=400, detail="confirmation must be RESET")

    try:
        root_items = _hdfs_list("/data")
        task_items = _hdfs_list("/data/tasks")
    except Exception as exc:  # noqa: BLE001 - WebHDFS errors go to the UI as-is
        raise HTTPException(status_code=502, detail=f"WebHDFS: {exc}") from exc

    existing_tables = {
        item.get("pathSuffix", "")
        for item in task_items
        if item.get("type") == "DIRECTORY"
    }
    missing = sorted(set(PROTECTED_TABLES) - existing_tables)
    if missing:
        raise HTTPException(
            status_code=409,
            detail="protected tables are missing, reset aborted: " + ", ".join(missing),
        )

    deleted: list[str] = []
    kept: list[str] = []
    errors: list[str] = []

    for item in root_items:
        name = item.get("pathSuffix", "")
        if not name or name == "tasks":
            continue
        path = f"/data/{name}"
        try:
            if _hdfs_delete(path):
                deleted.append(path)
        except Exception as exc:  # noqa: BLE001 - keep going, report per-path
            errors.append(f"{path}: {exc}")

    for item in task_items:
        name = item.get("pathSuffix", "")
        if name in PROTECTED_TABLES:
            kept.append(f"/data/tasks/{name}")
            continue
        path = f"/data/tasks/{name}"
        try:
            if _hdfs_delete(path):
                deleted.append(path)
        except Exception as exc:  # noqa: BLE001 - keep going, report per-path
            errors.append(f"{path}: {exc}")

    return {"deleted": deleted, "kept": kept, "errors": errors}
