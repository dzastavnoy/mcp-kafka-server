# GigaCode Configuration for MCP Kafka Server

## Project Overview

MCP Server for Apache Kafka integration using Python. Provides tools for Kafka topic management, message production, consumption, and cluster diagnostics via Model Context Protocol.

## Commands

### Development

```bash
# Install dependencies
pip install -e ".[dev]"

# Run linter
ruff check src/ tests/

# Run type checker
mypy src/

# Run tests
pytest tests/ -v

# Pre-commit
pre-commit run --all-files
```

### Running the Server

```bash
# Stdio transport (default)
python -m src.mcp_kafka_server.server

# SSE transport
python -m src.mcp_kafka_server.server --transport sse --port 8000

# With config file
python -m src.mcp_kafka_server.server --config config.yaml
```

## MCP Client Configuration

### GigaCode / Claude Desktop

```json
{
  "mcpServers": {
    "kafka": {
      "command": "python",
      "args": ["-m", "src.mcp_kafka_server.server"],
      "env": {
        "KAFKA_BOOTSTRAP_SERVERS": "localhost:9092"
      }
    }
  }
}
```

## File Structure

```
├── src/mcp_kafka_server/
│   ├── server.py          # MCP Server entry point
│   ├── config.py          # Configuration management
│   ├── kafka_connector.py # Kafka client wrapper
│   └── tools/             # MCP tool definitions
│       ├── topic_tools.py
│       ├── produce_tools.py
│       ├── consume_tools.py
│       └── admin_tools.py
├── tests/
│   ├── test_config.py
│   └── test_kafka_connector.py
├── pyproject.toml
├── docker-compose.yml         # KRaft + Connect + Debezium + UI
├── Dockerfile.kafka-connect   # Connect с Debezium плагинами
└── Dockerfile
```
