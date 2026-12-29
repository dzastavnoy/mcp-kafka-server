"""MCP-сервер для Apache Kafka."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
from typing import Any

import mcp.types as types
from mcp.server import Server, ServerRequestContext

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

# Глобальные переменные для хранения state
_server_state: dict[str, Any] = {}


async def _list_tools(
    ctx: ServerRequestContext,
    params: types.PaginatedRequestParams | None,
) -> types.ListToolsResult:
    """Обработчик list/tools."""
    return types.ListToolsResult(tools=_server_state["tools"])


async def _call_tool(
    ctx: ServerRequestContext,
    params: types.CallToolRequestParams,
) -> types.CallToolResult:
    """Обработчик call/tool."""
    name = params.name
    arguments = params.arguments or {}
    handlers = _server_state["handlers"]
    connector = _server_state["connector"]

    handler = handlers.get(name)
    if handler is None:
        logger.warning("Tool '%s' finished: status=error (unknown tool)", name)
        return types.CallToolResult(
            content=[types.TextContent(type="text", text=f"Unknown tool: {name}")],
            isError=True,
        )

    logger.info("Calling tool '%s' with args=%s", name, arguments)

    try:
        # Синхронный handler запускаем в потоке, чтобы не блокировать event loop
        result = await asyncio.get_event_loop().run_in_executor(
            None, lambda: handler(connector, **arguments)
        )
        logger.info("Tool '%s' finished: status=success", name)
        payload = (
            json.dumps(result, ensure_ascii=False, default=str)
            if isinstance(result, (dict, list))
            else str(result)
        )
        return types.CallToolResult(content=[types.TextContent(type="text", text=payload)])
    except Exception as e:
        logger.exception("Tool '%s' finished: status=error", name)
        return types.CallToolResult(
            content=[types.TextContent(type="text", text=f"Error: {e}")],
            isError=True,
        )


def create_server(config: AppConfig) -> Server:
    """Создать и настроить MCP-сервер."""
    connect_url = os.environ.get("KAFKA_CONNECT_URL")
    connector = KafkaConnector(config, connect_url=connect_url)

    # Регистрируем все инструменты
    tools = get_all_tools(connector)
    handlers = get_all_handlers(connector)

    # Сохраняем state
    _server_state["tools"] = tools
    _server_state["handlers"] = handlers
    _server_state["connector"] = connector

    app = Server(
        "mcp-kafka-server",
        on_list_tools=_list_tools,
        on_call_tool=_call_tool,
    )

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
        from mcp.server.stdio import stdio_server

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
