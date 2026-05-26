"""
HTTP API 层
业务系统通过此接口提交通知任务
"""
from datetime import timezone
from typing import Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, HttpUrl, field_validator

from src.models import NotificationTask
from src import storage

app = FastAPI(
    title="Notification Dispatcher",
    description="内部 Webhook 分发服务 - 接收业务系统提交的外部 HTTP 通知请求，可靠投递到目标地址",
    version="1.0.0",
)


# ─── Request / Response Schema ────────────────────────────────────────────────

class CreateTaskRequest(BaseModel):
    """创建通知任务的请求体"""
    target_url: str
    method: str = "POST"
    headers: dict = {}
    body: str = ""
    max_attempts: int = 5

    @field_validator("method")
    @classmethod
    def validate_method(cls, v):
        allowed = {"GET", "POST", "PUT", "PATCH", "DELETE"}
        if v.upper() not in allowed:
            raise ValueError(f"method must be one of {allowed}")
        return v.upper()

    @field_validator("max_attempts")
    @classmethod
    def validate_max_attempts(cls, v):
        if not (1 <= v <= 10):
            raise ValueError("max_attempts must be between 1 and 10")
        return v


class TaskResponse(BaseModel):
    """任务状态响应"""
    id: str
    target_url: str
    method: str
    status: str
    attempt_count: int
    max_attempts: int
    next_attempt_at: str
    created_at: str
    last_error: Optional[str]


# ─── Routes ───────────────────────────────────────────────────────────────────

@app.post("/tasks", status_code=202, response_model=TaskResponse)
def create_task(req: CreateTaskRequest):
    """
    提交通知任务

    立即返回 202 Accepted，实际投递在后台异步进行。
    业务系统可通过返回的 id 查询投递状态。
    """
    task = NotificationTask(
        target_url=req.target_url,
        method=req.method,
        headers=req.headers,
        body=req.body,
        max_attempts=req.max_attempts,
    )
    storage.save_task(task)
    return _task_to_response(task)


@app.get("/tasks/{task_id}", response_model=TaskResponse)
def get_task(task_id: str):
    """查询任务状态"""
    task = storage.get_task(task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    return _task_to_response(task)


@app.post("/tasks/{task_id}/retry", response_model=TaskResponse)
def retry_dead_task(task_id: str):
    """
    手动重新投递死信任务

    仅对 DEAD 状态的任务有效，用于人工处理长期失败的任务。
    """
    success = storage.reset_dead_task(task_id)
    if not success:
        task = storage.get_task(task_id)
        if not task:
            raise HTTPException(status_code=404, detail="Task not found")
        raise HTTPException(
            status_code=409,
            detail=f"Task is in status '{task.status.value}', only DEAD tasks can be retried"
        )
    task = storage.get_task(task_id)
    return _task_to_response(task)


@app.get("/health")
def health():
    """健康检查"""
    return {"status": "ok"}


# ─── Helpers ──────────────────────────────────────────────────────────────────

def _task_to_response(task: NotificationTask) -> TaskResponse:
    # 统一转换为 UTC isoformat
    def fmt(dt):
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.isoformat()

    return TaskResponse(
        id=task.id,
        target_url=task.target_url,
        method=task.method,
        status=task.status.value,
        attempt_count=task.attempt_count,
        max_attempts=task.max_attempts,
        next_attempt_at=fmt(task.next_attempt_at),
        created_at=fmt(task.created_at),
        last_error=task.last_error,
    )
