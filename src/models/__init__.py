"""
数据模型定义
"""
import uuid
from datetime import datetime, timezone
from enum import Enum
from typing import Optional
from dataclasses import dataclass, field


class TaskStatus(str, Enum):
    PENDING = "PENDING"           # 待投递（包括等待重试）
    DELIVERING = "DELIVERING"     # 投递中（Worker 正在处理）
    SUCCESS = "SUCCESS"           # 投递成功
    DEAD = "DEAD"                 # 死信（超过最大重试次数）


@dataclass
class NotificationTask:
    """通知投递任务"""
    target_url: str
    method: str = "POST"
    headers: dict = field(default_factory=dict)
    body: str = ""
    max_attempts: int = 5

    # 系统管理字段
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    status: TaskStatus = TaskStatus.PENDING
    attempt_count: int = 0
    next_attempt_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    last_error: Optional[str] = None

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "target_url": self.target_url,
            "method": self.method,
            "headers": self.headers,
            "body": self.body,
            "max_attempts": self.max_attempts,
            "status": self.status.value,
            "attempt_count": self.attempt_count,
            "next_attempt_at": self.next_attempt_at.isoformat(),
            "created_at": self.created_at.isoformat(),
            "last_error": self.last_error,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "NotificationTask":
        task = cls(
            target_url=data["target_url"],
            method=data.get("method", "POST"),
            headers=data.get("headers", {}),
            body=data.get("body", ""),
            max_attempts=data.get("max_attempts", 5),
        )
        task.id = data["id"]
        task.status = TaskStatus(data["status"])
        task.attempt_count = data["attempt_count"]
        task.next_attempt_at = datetime.fromisoformat(data["next_attempt_at"])
        task.created_at = datetime.fromisoformat(data["created_at"])
        task.last_error = data.get("last_error")
        return task
