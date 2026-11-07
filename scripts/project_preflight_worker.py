from __future__ import annotations

import argparse
import asyncio
import socket
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import NoReturn

from app.config import Settings
from app.operations.preflight import (
    PreflightCollector,
    _ProductionServiceProbe,
)
from app.operations.preflight_rpc import (
    RPC_SEND_TIMEOUT_SECONDS,
    RpcCommandProbe,
    open_inherited_control_socket,
    send_final_report,
)


class _WorkerArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        del message
        raise ValueError("invalid preflight worker arguments")


class _StoreOnceAction(argparse.Action):
    def __call__(
        self,
        parser: argparse.ArgumentParser,
        namespace: argparse.Namespace,
        values: object,
        option_string: str | None = None,
    ) -> None:
        del option_string
        if getattr(namespace, self.dest, None) is not None:
            parser.error("duplicate preflight worker argument")
        setattr(namespace, self.dest, values)


def _parser() -> argparse.ArgumentParser:
    parser = _WorkerArgumentParser(add_help=False, allow_abbrev=False)
    parser.add_argument("--project-root", required=True, action=_StoreOnceAction)
    parser.add_argument(
        "--control-fd",
        required=True,
        type=int,
        action=_StoreOnceAction,
    )
    return parser


def _load_settings() -> Settings | None:
    try:
        return Settings()
    except Exception:
        # Any settings-construction failure (pydantic ValidationError,
        # pydantic-settings SettingsError, malformed env values) degrades to
        # "no settings" so the collector can report the misconfigured checks
        # instead of dying before the first RPC frame, which the supervisor
        # can only see as a closed socket.
        return None


def _run_cli(
    argv: Sequence[str] | None,
    *,
    settings_factory: Callable[[], Settings | None],
) -> int:
    control_socket: socket.socket | None = None
    exit_code = 0
    try:
        arguments = _parser().parse_args(argv)
        project_root = Path(arguments.project_root).resolve(strict=True)
        if not project_root.is_dir():
            raise ValueError("invalid project root")
        control_socket = open_inherited_control_socket(arguments.control_fd)
        settings = settings_factory()
        probe = RpcCommandProbe(control_socket)
        report = asyncio.run(
            PreflightCollector(
                command_probe=probe,
                service_probe=_ProductionServiceProbe(),
            ).collect(project_root=project_root, settings=settings)
        )
        send_final_report(
            control_socket,
            report,
            request_count=probe.request_count,
            deadline=time.monotonic() + RPC_SEND_TIMEOUT_SECONDS,
        )
        control_socket.shutdown(socket.SHUT_WR)
    except BaseException:
        exit_code = 1
    finally:
        if control_socket is not None:
            try:
                control_socket.close()
            except BaseException:
                exit_code = 1
    return exit_code


def main(argv: Sequence[str] | None = None) -> int:
    return _run_cli(
        argv,
        settings_factory=_load_settings,
    )


if __name__ == "__main__":
    raise SystemExit(main())
