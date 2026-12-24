"""MCP-сервер для Apache Kafka."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
from typing import Any

import mcp.types as types
from mcp.server import Server
from mcp.server.stdio import stdio_server

from mcp_kafka_server.config import AppConfig, load_config
from mcp_kafka_server.kafka_connector import KafkaConnector
from mcp_kafka_server.tools import get_all_handlers, get_all_tools

# ------------------------------------------------------------------
# Логирование
# ------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("mcp_kafka_server")


# ------------------------------------------------------------------
# Сервер
# ------------------------------------------------------------------

def create_server(config: AppConfig) -> Server:
    """Создать и настроить MCP-сервер."""
    app = Server("mcp-kafka-server")
    connect_url = os.environ.get("KAFKA_CONNECT_URL", "http://localhost:8083")
    connector = KafkaConnector(config, connect_url=connect_url)

    # Регистрируем все инструменты
    tools = get_all_tools(connector)
    handlers = get_all_handlers(connector)

    @app.list_tools()
    async def list_tools() -> list[types.Tool]:
        return tools

    @app.call_tool()
    async def call_tool(name: str, arguments: Any | None) -> list[types.TextContent]:
        handler = handlers.get(name)
        if handler is None:
            logger.warning("Tool '%s' finished: status=error (unknown tool)", name)
            return [types.TextContent(type="text", text=f"Unknown tool: {name}")]

        kwargs = arguments or {}
        logger.info("Calling tool '%s' with args=%s", name, kwargs)

        try:
            # Синхронный handler запускаем в потоке, чтобы не блокировать event loop
            result = await asyncio.get_event_loop().run_in_executor(
                None, lambda: handler(connector, **kwargs)
            )
            logger.info("Tool '%s' finished: status=success", name)
            payload = (
                json.dumps(result, ensure_ascii=False, default=str)
                if isinstance(result, (dict, list))
                else str(result)
            )
            return [types.TextContent(type="text", text=payload)]
        except Exception as e:
            logger.exception("Tool '%s' finished: status=error", name)
            return [types.TextContent(type="text", text=f"Error: {e}")]

    return app


# ------------------------------------------------------------------
# CLI
# ------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    """Парсинг аргументов командной строки."""
    parser = argparse.ArgumentParser(description="MCP Server for Apache Kafka")
    parser.add_argument(
        "--config",
        type=str,
        default=None,
        help="Path to config YAML file",
    )
    parser.add_argument(
        "--transport",
        type=str,
        choices=["stdio", "sse"],
        default=None,
        help="Server transport (overrides config)",
    )
    parser.add_argument(
        "--host",
        type=str,
        default=None,
        help="Server host for SSE transport",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=None,
        help="Server port for SSE transport",
    )
    return parser.parse_args()


def main() -> None:
    """Точка входа."""
    args = parse_args()
    config = load_config(args.config)

    # CLI аргументы переопределяют конфиг
    if args.transport:
        config.server.transport = args.transport
    if args.host:
        config.server.host = args.host
    if args.port:
        config.server.port = args.port

    logger.info(
        "Starting MCP Kafka Server (transport=%s, bootstrap=%s)",
        config.server.transport,
        config.kafka.bootstrap_servers,
    )

    app = create_server(config)

    if config.server.transport == "sse":
        import uvicorn
        from mcp.server.sse import SseServerTransport
        from starlette.applications import Starlette
        from starlette.responses import HTMLResponse, Response
        from starlette.routing import Mount, Route

        sse = SseServerTransport("/messages/")

        async def handle_sse(request):
            async with sse.connect_sse(
                request.scope, request.receive, request._send
            ) as (read_stream, write_stream):
                await app.run(
                    read_stream,
                    write_stream,
                    app.create_initialization_options(),
                )
            return Response()

        async def root(request):
            return HTMLResponse(
                "<h1>MCP Kafka Server</h1><p>Use SSE at <a href='/sse'>/sse</a></p>"
            )

        routes = [
            Route("/", endpoint=root),
            Route("/sse", endpoint=handle_sse),
            Mount("/messages/", app=sse.handle_post_message),
        ]
        starlette_app = Starlette(routes=routes)

        uvicorn.run(starlette_app, host=config.server.host, port=config.server.port)
    else:
        async def run_stdio():
            async with stdio_server() as (read_stream, write_stream):
                await app.run(
                    read_stream,
                    write_stream,
                    app.create_initialization_options(),
                )

        asyncio.run(run_stdio())


if __name__ == "__main__":
    main()
