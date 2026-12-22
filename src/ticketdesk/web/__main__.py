"""CLI entrypoint to launch the live Dual-UI TicketDesk web server."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path

from ticketdesk.web.engine import LiveTicketDeskEngine
from ticketdesk.web.server import create_server


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m ticketdesk.web",
        description="Run the TicketDesk Dual-UI live agent and dbcore benchmark monitor.",
    )
    parser.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8080, help="Bind port (default: 8080)")
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path(".dbdata/web_live"),
        help="Persistent dbcore directory (default: .dbdata/web_live)",
    )
    parser.add_argument(
        "--eva-source",
        type=Path,
        default=Path("data"),
        help="EVA dataset directory to auto-load when database is empty (default: data)",
    )
    args = parser.parse_args(argv)

    engine = LiveTicketDeskEngine(args.data_dir, eva_source=args.eva_source)
    server = create_server(engine, host=args.host, port=args.port)
    actual_port = server.server_address[1]
    print(f"UI 1 (Agent Console):   http://{args.host}:{actual_port}/")
    print(f"UI 2 (Live DB Monitor): http://{args.host}:{actual_port}/monitor")
    print("Press Ctrl+C to stop.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down...")
    finally:
        server.server_close()
        engine.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
