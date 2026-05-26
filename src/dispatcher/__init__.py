"""
投递 Worker
核心职责：从队列拉取任务 → 发起 HTTP 请求 → 处理结果（成功/重试/死信）

重试策略：指数退避
  第 n 次失败后等待时间：min(30 * 2^(n-1), 3600) 秒
  n=1: 30s, n=2: 60s, n=3: 120s (2min), n=4: 480s (8min), n=5: 3600s (1h)
"""
import asyncio
import logging
from datetime import datetime, timezone, timedelta

import httpx

from src.models import NotificationTask
from src import storage

logger = logging.getLogger(__name__)

# 单次 HTTP 请求超时时间（秒）
REQUEST_TIMEOUT = 30

# Worker 轮询间隔（秒）
POLL_INTERVAL = 5

# 每次最多处理的任务数
BATCH_SIZE = 20

# 通知请求携带的系统标识 Header
SYSTEM_HEADERS = {
    "User-Agent": "NotificationDispatcher/1.0",
}


def calc_next_attempt_delay(attempt_count: int) -> int:
    """
    计算下次重试的等待秒数（指数退避）
    attempt_count 是已完成的尝试次数（包含本次失败）
    """
    return min(30 * (2 ** (attempt_count - 1)), 3600)


async def deliver_one(client: httpx.AsyncClient, task: NotificationTask) -> tuple[bool, str]:
    """
    投递单个任务
    返回 (成功与否, 错误信息或空字符串)
    """
    headers = {
        **SYSTEM_HEADERS,
        **task.headers,
        # 携带幂等键，外部系统可用于去重
        "X-Notification-Id": task.id,
        "X-Attempt-Count": str(task.attempt_count + 1),
    }

    try:
        response = await client.request(
            method=task.method,
            url=task.target_url,
            headers=headers,
            content=task.body.encode("utf-8") if task.body else None,
            timeout=REQUEST_TIMEOUT,
        )
        # 2xx 视为成功
        if response.is_success:
            return True, ""

        # 4xx 客户端错误：通常是配置问题，重试无意义
        # 但为了简单，V1 统一重试；V2 可以针对 4xx 直接进死信
        error = f"HTTP {response.status_code}: {response.text[:200]}"
        return False, error

    except httpx.TimeoutException:
        return False, "Request timed out"
    except httpx.ConnectError as e:
        return False, f"Connection error: {str(e)}"
    except Exception as e:
        return False, f"Unexpected error: {str(e)}"


async def process_task(client: httpx.AsyncClient, task: NotificationTask):
    """处理单个任务的完整生命周期"""
    task.attempt_count += 1
    logger.info(f"Delivering task {task.id} (attempt {task.attempt_count}/{task.max_attempts}) → {task.target_url}")

    success, error = await deliver_one(client, task)

    if success:
        storage.mark_success(task.id)
        logger.info(f"Task {task.id} delivered successfully")
        return

    # 投递失败
    logger.warning(f"Task {task.id} failed: {error}")

    if task.attempt_count >= task.max_attempts:
        # 超过最大重试次数，进死信
        storage.mark_dead(task.id, error)
        # TODO: V2 - 触发告警通知 oncall
        return

    # 安排下次重试
    delay = calc_next_attempt_delay(task.attempt_count)
    next_attempt_at = datetime.now(timezone.utc) + timedelta(seconds=delay)
    storage.mark_retry(task, error, next_attempt_at)
    logger.info(f"Task {task.id} scheduled for retry in {delay}s")


async def run_worker():
    """
    Worker 主循环
    轮询待投递任务并并发处理
    """
    logger.info("Dispatcher worker started")

    # 服务重启时恢复上次未完成的任务
    storage.reset_delivering_tasks()

    async with httpx.AsyncClient() as client:
        while True:
            tasks = storage.pull_pending_tasks(limit=BATCH_SIZE)

            if tasks:
                logger.info(f"Pulled {len(tasks)} tasks")
                # 并发处理本批任务
                await asyncio.gather(
                    *[process_task(client, task) for task in tasks],
                    return_exceptions=True,  # 单任务异常不影响其他任务
                )
            else:
                # 队列为空，等待
                await asyncio.sleep(POLL_INTERVAL)
