"""
核心逻辑单测
测试重试策略、状态流转等关键路径
"""
import pytest
from datetime import datetime, timezone, timedelta
from unittest.mock import AsyncMock, MagicMock, patch

from src.models import NotificationTask, TaskStatus
from src.dispatcher import calc_next_attempt_delay, process_task, deliver_one


# ─── 重试延迟计算 ──────────────────────────────────────────────────────────────

def test_retry_delay_exponential_backoff():
    """指数退避延迟应按 30 * 2^(n-1) 增长，上限 3600s"""
    assert calc_next_attempt_delay(1) == 30       # 30s
    assert calc_next_attempt_delay(2) == 60       # 1min
    assert calc_next_attempt_delay(3) == 120      # 2min
    assert calc_next_attempt_delay(4) == 240      # 4min  (30 * 8)
    assert calc_next_attempt_delay(5) == 480      # 8min  (30 * 16)
    assert calc_next_attempt_delay(8) == 3600     # 上限 1h (30*128=3840 → 3600)
    assert calc_next_attempt_delay(20) == 3600    # 永远不超过上限


# ─── 投递成功路径 ──────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_deliver_success():
    """HTTP 2xx 应该返回成功"""
    import httpx

    task = NotificationTask(
        target_url="https://api.example.com/webhook",
        headers={"Content-Type": "application/json"},
        body='{"event": "user_registered"}',
    )

    mock_response = MagicMock()
    mock_response.is_success = True

    async with httpx.AsyncClient() as client:
        with patch.object(client, "request", return_value=mock_response) as mock_req:
            success, error = await deliver_one(client, task)

    assert success is True
    assert error == ""
    # 验证携带了幂等键 header
    call_kwargs = mock_req.call_args[1]
    assert "X-Notification-Id" in call_kwargs["headers"]
    assert call_kwargs["headers"]["X-Notification-Id"] == task.id


@pytest.mark.asyncio
async def test_deliver_http_error():
    """HTTP 5xx 应该返回失败并携带错误信息"""
    import httpx

    task = NotificationTask(target_url="https://api.example.com/webhook")

    mock_response = MagicMock()
    mock_response.is_success = False
    mock_response.status_code = 503
    mock_response.text = "Service Unavailable"

    async with httpx.AsyncClient() as client:
        with patch.object(client, "request", return_value=mock_response):
            success, error = await deliver_one(client, task)

    assert success is False
    assert "503" in error


@pytest.mark.asyncio
async def test_deliver_timeout():
    """请求超时应该返回失败"""
    import httpx

    task = NotificationTask(target_url="https://api.example.com/webhook")

    async with httpx.AsyncClient() as client:
        with patch.object(client, "request", side_effect=httpx.TimeoutException("timeout")):
            success, error = await deliver_one(client, task)

    assert success is False
    assert "timed out" in error


# ─── 状态流转 ──────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_process_task_success():
    """投递成功应调用 mark_success"""
    import httpx
    task = NotificationTask(target_url="https://api.example.com/webhook", max_attempts=3)

    with patch("src.dispatcher.deliver_one", return_value=(True, "")), \
         patch("src.dispatcher.storage") as mock_storage:
        async with httpx.AsyncClient() as client:
            await process_task(client, task)

    mock_storage.mark_success.assert_called_once_with(task.id)
    mock_storage.mark_retry.assert_not_called()
    mock_storage.mark_dead.assert_not_called()


@pytest.mark.asyncio
async def test_process_task_retry():
    """失败但未超过最大重试次数，应安排重试"""
    import httpx
    task = NotificationTask(target_url="https://api.example.com/webhook", max_attempts=3)
    task.attempt_count = 1  # 已失败 1 次

    with patch("src.dispatcher.deliver_one", return_value=(False, "503 error")), \
         patch("src.dispatcher.storage") as mock_storage:
        async with httpx.AsyncClient() as client:
            await process_task(client, task)

    mock_storage.mark_retry.assert_called_once()
    mock_storage.mark_dead.assert_not_called()


@pytest.mark.asyncio
async def test_process_task_dead_letter():
    """超过最大重试次数应进死信"""
    import httpx
    task = NotificationTask(target_url="https://api.example.com/webhook", max_attempts=3)
    task.attempt_count = 2  # 已失败 2 次，本次是第 3 次（最后一次）

    with patch("src.dispatcher.deliver_one", return_value=(False, "still failing")), \
         patch("src.dispatcher.storage") as mock_storage:
        async with httpx.AsyncClient() as client:
            await process_task(client, task)

    mock_storage.mark_dead.assert_called_once_with(task.id, "still failing")
    mock_storage.mark_retry.assert_not_called()


# ─── 数据模型 ──────────────────────────────────────────────────────────────────

def test_task_default_values():
    """任务默认值检查"""
    task = NotificationTask(target_url="https://example.com")
    assert task.method == "POST"
    assert task.max_attempts == 5
    assert task.attempt_count == 0
    assert task.status == TaskStatus.PENDING
    assert task.headers == {}
    assert task.body == ""


def test_task_serialization_roundtrip():
    """序列化/反序列化应该无损"""
    original = NotificationTask(
        target_url="https://example.com/hook",
        headers={"Authorization": "Bearer token"},
        body='{"key": "value"}',
        max_attempts=3,
    )
    original.attempt_count = 2
    original.last_error = "connection refused"

    restored = NotificationTask.from_dict(original.to_dict())

    assert restored.id == original.id
    assert restored.target_url == original.target_url
    assert restored.headers == original.headers
    assert restored.body == original.body
    assert restored.attempt_count == original.attempt_count
    assert restored.last_error == original.last_error
