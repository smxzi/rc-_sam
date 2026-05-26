"""
服务入口
同一进程中启动 HTTP API 服务 和 Dispatcher Worker（使用 asyncio）

架构说明：
- API 服务（uvicorn + FastAPI）处理接收请求
- Worker 协程在后台轮询并投递任务
- 两者共享同一 SQLite 连接（单进程内无并发问题）

生产环境演进：
- API 和 Worker 可拆分为独立进程/容器，通过 PostgreSQL 共享状态
"""
import asyncio
import logging
import signal

import uvicorn

from src.api import app
from src.dispatcher import run_worker
from src import storage

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


async def main():
    # 初始化 DB
    storage.init_db()

    # 配置 uvicorn
    config = uvicorn.Config(app, host="0.0.0.0", port=8000, log_level="info")
    server = uvicorn.Server(config)

    # 并发运行 API 服务 和 Worker
    await asyncio.gather(
        server.serve(),
        run_worker(),
    )


if __name__ == "__main__":
    asyncio.run(main())
