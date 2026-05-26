"""
持久化存储层
使用 SQLite（MVP）- 生产环境替换为 PostgreSQL

设计原则：接口与存储引擎解耦，Worker 只调用抽象方法
"""
import json
import sqlite3
import logging
from datetime import datetime, timezone
from typing import Optional

from src.models import NotificationTask, TaskStatus

logger = logging.getLogger(__name__)

DB_PATH = "notifications.db"


def get_connection() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    """初始化数据库表结构"""
    with get_connection() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS notification_tasks (
                id TEXT PRIMARY KEY,
                target_url TEXT NOT NULL,
                method TEXT NOT NULL DEFAULT 'POST',
                headers TEXT NOT NULL DEFAULT '{}',
                body TEXT NOT NULL DEFAULT '',
                max_attempts INTEGER NOT NULL DEFAULT 5,
                status TEXT NOT NULL DEFAULT 'PENDING',
                attempt_count INTEGER NOT NULL DEFAULT 0,
                next_attempt_at TEXT NOT NULL,
                created_at TEXT NOT NULL,
                last_error TEXT
            )
        """)
        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_status_next_attempt
            ON notification_tasks (status, next_attempt_at)
        """)
        conn.commit()
    logger.info("Database initialized")


def save_task(task: NotificationTask):
    """持久化新任务"""
    with get_connection() as conn:
        conn.execute("""
            INSERT INTO notification_tasks
                (id, target_url, method, headers, body, max_attempts,
                 status, attempt_count, next_attempt_at, created_at, last_error)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            task.id,
            task.target_url,
            task.method,
            json.dumps(task.headers),
            task.body,
            task.max_attempts,
            task.status.value,
            task.attempt_count,
            task.next_attempt_at.isoformat(),
            task.created_at.isoformat(),
            task.last_error,
        ))
        conn.commit()


def get_task(task_id: str) -> Optional[NotificationTask]:
    """按 ID 查询任务"""
    with get_connection() as conn:
        row = conn.execute(
            "SELECT * FROM notification_tasks WHERE id = ?", (task_id,)
        ).fetchone()
    return _row_to_task(row) if row else None


def pull_pending_tasks(limit: int = 10) -> list[NotificationTask]:
    """
    拉取待投递任务（核心队列接口）
    
    只拉取：状态为 PENDING 且 next_attempt_at <= now 的任务
    同时将状态更新为 DELIVERING，防止多 Worker 重复消费
    （SQLite 单进程场景下无竞争；生产环境多进程需要行锁或 SELECT FOR UPDATE）
    """
    now = datetime.now(timezone.utc).isoformat()
    with get_connection() as conn:
        rows = conn.execute("""
            SELECT * FROM notification_tasks
            WHERE status = 'PENDING' AND next_attempt_at <= ?
            ORDER BY next_attempt_at ASC
            LIMIT ?
        """, (now, limit)).fetchall()

        if not rows:
            return []

        ids = [row["id"] for row in rows]
        placeholders = ",".join("?" * len(ids))
        conn.execute(f"""
            UPDATE notification_tasks
            SET status = 'DELIVERING'
            WHERE id IN ({placeholders})
        """, ids)
        conn.commit()

    return [_row_to_task(row) for row in rows]


def mark_success(task_id: str):
    """标记投递成功"""
    with get_connection() as conn:
        conn.execute("""
            UPDATE notification_tasks
            SET status = 'SUCCESS', last_error = NULL
            WHERE id = ?
        """, (task_id,))
        conn.commit()


def mark_retry(task: NotificationTask, error: str, next_attempt_at: datetime):
    """标记失败，安排下次重试"""
    with get_connection() as conn:
        conn.execute("""
            UPDATE notification_tasks
            SET status = 'PENDING',
                attempt_count = ?,
                next_attempt_at = ?,
                last_error = ?
            WHERE id = ?
        """, (task.attempt_count, next_attempt_at.isoformat(), error, task.id))
        conn.commit()


def mark_dead(task_id: str, error: str):
    """标记为死信"""
    with get_connection() as conn:
        conn.execute("""
            UPDATE notification_tasks
            SET status = 'DEAD', last_error = ?
            WHERE id = ?
        """, (error, task_id))
        conn.commit()
    logger.warning(f"Task {task_id} moved to dead letter queue. Error: {error}")


def reset_delivering_tasks():
    """
    服务重启时，将卡在 DELIVERING 状态的任务重置为 PENDING
    这些任务是上次 Worker 崩溃前正在处理的，需要重新投递
    """
    with get_connection() as conn:
        conn.execute("""
            UPDATE notification_tasks
            SET status = 'PENDING'
            WHERE status = 'DELIVERING'
        """)
        conn.commit()


def reset_dead_task(task_id: str) -> bool:
    """将死信任务重置为 PENDING（人工补投）"""
    with get_connection() as conn:
        result = conn.execute("""
            UPDATE notification_tasks
            SET status = 'PENDING',
                next_attempt_at = datetime('now'),
                last_error = NULL
            WHERE id = ? AND status = 'DEAD'
        """, (task_id,))
        conn.commit()
        return result.rowcount > 0


def _row_to_task(row: sqlite3.Row) -> NotificationTask:
    task = NotificationTask(
        target_url=row["target_url"],
        method=row["method"],
        headers=json.loads(row["headers"]),
        body=row["body"],
        max_attempts=row["max_attempts"],
    )
    task.id = row["id"]
    task.status = TaskStatus(row["status"])
    task.attempt_count = row["attempt_count"]
    task.next_attempt_at = datetime.fromisoformat(row["next_attempt_at"])
    task.created_at = datetime.fromisoformat(row["created_at"])
    task.last_error = row["last_error"]
    return task
