"""Deadline and address checks shared by the read-only HTTP connectors."""

from collections.abc import Iterator
from concurrent.futures import Future, InvalidStateError, TimeoutError as FutureTimeoutError
from contextlib import contextmanager
from http.client import HTTPConnection, HTTPException
from ipaddress import ip_address
from socket import SHUT_RDWR, socket
from threading import Thread, Timer
from time import monotonic


def is_loopback(host: str) -> bool:
    try:
        return ip_address(host).is_loopback
    except ValueError:
        return host == "localhost"


def remaining_time(deadline: float) -> float:
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise TimeoutError
    return remaining


def connect_before_deadline(connection: HTTPConnection, deadline: float) -> HTTPConnection:
    remaining_time(deadline)
    result: Future[Exception | None] = Future()

    def connect() -> None:
        failure = None
        try:
            connection.connect()
        except Exception as error:
            connection.close()
            failure = error
        try:
            result.set_result(failure)
        except InvalidStateError:
            connection.close()

    # DNS and connection attempts across addresses can outlive a socket timeout.
    # The worker only connects. A connection that arrives late is closed without sending a GET.
    Thread(target=connect, daemon=True).start()
    try:
        failure = result.result(timeout=remaining_time(deadline))
    except (FutureTimeoutError, TimeoutError) as error:
        if not result.cancel():
            connection.close()
        raise TimeoutError from error
    if failure is not None:
        raise failure
    return connection


@contextmanager
def interrupt_at_deadline(sock: socket | None, deadline: float) -> Iterator[None]:
    remaining = remaining_time(deadline)
    if sock is None:
        yield
        return

    def interrupt() -> None:
        try:
            sock.shutdown(SHUT_RDWR)
        except OSError:
            pass

    # http.client may perform several reads for headers or chunk framing. Bound those waits together.
    timer = Timer(remaining, interrupt)
    timer.daemon = True
    timer.start()
    try:
        yield
    except (OSError, HTTPException) as error:
        if monotonic() >= deadline:
            raise TimeoutError from error
        raise
    finally:
        timer.cancel()
