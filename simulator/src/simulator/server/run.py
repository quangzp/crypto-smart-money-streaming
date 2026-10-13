"""Runner MỘT process cho cả hai plane — dùng chung một SimulatorState/VirtualClock.

Vì sao không chạy 2 process uvicorn: clock sống trong bộ nhớ của process; nếu
data plane (:8000) và control plane (:8001) là 2 process riêng thì seek/speed
gọi qua :8001 KHÔNG tác động lên đồng hồ của :8000 — demo/load test sẽ thấy head
trôi tự do ở 1x trong khi control báo 100x. Runner này neo cả hai server vào
cùng một state (control chạy ở background thread, data ở main thread bắt Ctrl+C).

Chạy:
    python -m simulator.server.run [--db simulator.db] [--host 0.0.0.0]
                                   [--data-port 8000] [--control-port 8001]
"""

from __future__ import annotations

import argparse
import sys
import threading

import uvicorn

from simulator.server.app import create_control_app, create_data_app, create_state


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default=None, help="đường dẫn SQLite (mặc định SIM_DB_PATH)")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--data-port", type=int, default=8000)
    parser.add_argument("--control-port", type=int, default=8001)
    args = parser.parse_args(argv)

    state = create_state(args.db)
    data_config = uvicorn.Config(
        create_data_app(state), host=args.host, port=args.data_port, log_level="info"
    )
    control_config = uvicorn.Config(
        create_control_app(state), host=args.host, port=args.control_port, log_level="info"
    )
    control_server = uvicorn.Server(control_config)
    control_thread = threading.Thread(target=control_server.run, daemon=True, name="control-plane")
    control_thread.start()

    try:
        # data plane ở main thread: giữ signal handler (Ctrl+C) và process sống.
        uvicorn.Server(data_config).run()
    except KeyboardInterrupt:
        pass
    finally:
        control_server.should_exit = True
        control_thread.join(timeout=5)
    return 0


if __name__ == "__main__":
    sys.exit(main())
