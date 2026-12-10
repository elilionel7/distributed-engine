"""
Unit tests for the process entry point, engine/workers/__main__.py.

Nothing here touches the pytest process itself: the signal module,
threads, pools and run_worker() are replaced with mocks, so no
signal mask or disposition changes and no signal is sent. Real
signal delivery is tested in isolated subprocesses in milestone 9.

main() is checked through the SystemExit it raises; sys.exit()
itself is not mocked.
"""

import logging
import signal
import threading
import uuid
from typing import Any, Iterator, List, Optional, Type
from unittest.mock import MagicMock, call, patch

import pytest

from engine.config import DatabaseConfig, WorkerConfig
from engine.workers.__main__ import (
    SHUTDOWN_SIGNALS,
    _wait_for_shutdown_signal,
    generate_worker_id,
    install_signal_handlers,
    main,
)

MODULE = "engine.workers.__main__"
LOGGER = "engine.workers"

DATABASE_URL = "postgresql://worker@db.example/jobs"
WORKER_ID = "host-a-00000000-0000-0000-0000-000000000001"

UUID_1 = uuid.UUID("00000000-0000-0000-0000-000000000001")
UUID_2 = uuid.UUID("00000000-0000-0000-0000-000000000002")


def _records(
    caplog: pytest.LogCaptureFixture,
    level: int,
) -> List[logging.LogRecord]:
    return [
        record for record in caplog.records
        if record.name == LOGGER and record.levelno == level
    ]


# === Group A: worker identity =========================================


def test_worker_id_is_hostname_and_uuid() -> None:
    with patch(f"{MODULE}.socket.gethostname", return_value="host-a"), \
            patch(f"{MODULE}.uuid.uuid4", return_value=UUID_1):
        worker_id = generate_worker_id()

    assert worker_id == f"host-a-{UUID_1}"


def test_each_worker_id_uses_a_fresh_uuid() -> None:
    with patch(f"{MODULE}.socket.gethostname", return_value="host-a"), \
            patch(f"{MODULE}.uuid.uuid4", side_effect=[UUID_1, UUID_2]):
        first = generate_worker_id()
        second = generate_worker_id()

    # Same host, two processes: distinct ids from distinct UUIDs.
    assert first == f"host-a-{UUID_1}"
    assert second == f"host-a-{UUID_2}"


# === Group B: signal handling =========================================
#
# The module's `signal` and `threading` names are replaced, so the
# real mask and dispositions of the pytest process are untouched.
# Real signal constants are kept so the arguments can be checked.


class SignalHarness:
    def __init__(self) -> None:
        self.manager = MagicMock()
        self.stop_event = threading.Event()

        self.signal = MagicMock(name="signal")
        self.signal.SIG_BLOCK = signal.SIG_BLOCK
        self.signal.SIG_DFL = signal.SIG_DFL
        self.signal.SIGINT = signal.SIGINT
        self.signal.SIGTERM = signal.SIGTERM
        self.manager.attach_mock(
            self.signal.pthread_sigmask, "pthread_sigmask"
        )
        self.manager.attach_mock(self.signal.signal, "signal")

        self.threading = MagicMock(name="threading")
        self.thread = self.threading.Thread.return_value
        self.manager.attach_mock(self.threading.Thread, "Thread")
        self.manager.attach_mock(self.thread.start, "start")

    def install(self) -> Any:
        with patch(f"{MODULE}.signal", self.signal), \
                patch(f"{MODULE}.threading", self.threading):
            return install_signal_handlers(self.stop_event)

    def calls(self) -> List[str]:
        return [name for name, _, _ in self.manager.mock_calls]


def test_install_blocks_shutdown_signals() -> None:
    harness = SignalHarness()

    harness.install()

    harness.signal.pthread_sigmask.assert_called_once_with(
        signal.SIG_BLOCK, {signal.SIGINT, signal.SIGTERM}
    )


def test_install_resets_both_dispositions_to_default() -> None:
    harness = SignalHarness()

    harness.install()

    # An inherited SIG_IGN would make sigwait() wait forever.
    assert sorted(harness.signal.signal.call_args_list) == sorted(
        [
            call(signal.SIGINT, signal.SIG_DFL),
            call(signal.SIGTERM, signal.SIG_DFL),
        ]
    )


def test_install_blocks_before_resetting_and_starting_thread() -> None:
    harness = SignalHarness()

    harness.install()

    # Blocked first, so a signal arriving after the reset to SIG_DFL
    # stays pending instead of terminating the process; and before
    # the thread exists, so it inherits the mask.
    assert harness.calls() == [
        "pthread_sigmask",
        "signal",
        "signal",
        "Thread",
        "start",
    ]


def test_install_configures_signal_thread() -> None:
    harness = SignalHarness()

    harness.install()

    harness.threading.Thread.assert_called_once_with(
        target=_wait_for_shutdown_signal,
        args=(harness.stop_event,),
        name="signal-waiter",
        daemon=True,
    )


def test_install_starts_and_returns_thread() -> None:
    harness = SignalHarness()

    thread = harness.install()

    assert thread is harness.thread
    harness.thread.start.assert_called_once_with()


@pytest.mark.parametrize(
    "signum",
    [signal.SIGINT, signal.SIGTERM],
    ids=["SIGINT", "SIGTERM"],
)
def test_received_signal_requests_shutdown(
    caplog: pytest.LogCaptureFixture,
    signum: signal.Signals,
) -> None:
    stop_event = threading.Event()

    with patch(f"{MODULE}.signal.sigwait", return_value=signum) as wait, \
            caplog.at_level(logging.INFO, logger=LOGGER):
        _wait_for_shutdown_signal(stop_event)

    wait.assert_called_once_with(SHUTDOWN_SIGNALS)
    assert stop_event.is_set()
    [record] = _records(caplog, logging.INFO)
    assert signum.name in record.getMessage()


def test_shutdown_is_requested_before_logging(
    caplog: pytest.LogCaptureFixture,
) -> None:
    stop_event = threading.Event()
    logged_when_set: List[int] = []
    real_set = stop_event.set

    def observed_set() -> None:
        logged_when_set.append(len(_records(caplog, logging.INFO)))
        real_set()

    with patch(f"{MODULE}.signal.sigwait", return_value=signal.SIGTERM), \
            patch.object(stop_event, "set", side_effect=observed_set), \
            caplog.at_level(logging.INFO, logger=LOGGER):
        _wait_for_shutdown_signal(stop_event)

    # Nothing had been logged yet when shutdown was requested.
    assert logged_when_set == [0]
    assert len(_records(caplog, logging.INFO)) == 1


# === Group C: process lifecycle =======================================
#
# Configuration classes are real unless a test replaces them; the
# signal installer, pools, worker id and run_worker() are mocked.


class MainHarness:
    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        *,
        database_url: Optional[str] = DATABASE_URL,
    ) -> None:
        if database_url is None:
            monkeypatch.delenv("DATABASE_URL", raising=False)
        else:
            monkeypatch.setenv("DATABASE_URL", database_url)

        self.manager = MagicMock()

        self.install = MagicMock(name="install_signal_handlers")
        self.manager.attach_mock(self.install, "install")
        self.pools_class = MagicMock(name="DatabasePools")
        self.manager.attach_mock(self.pools_class, "DatabasePools")
        self.pools = self.pools_class.return_value
        self.run_worker = MagicMock(name="run_worker")
        self.manager.attach_mock(self.run_worker, "run_worker")
        self.worker_id = MagicMock(return_value=WORKER_ID)
        self.manager.attach_mock(self.worker_id, "generate_worker_id")

        self.worker_config_class: Any = WorkerConfig
        self.database_config_class: Any = DatabaseConfig

    def run(
        self,
        expect: Type[BaseException] = SystemExit,
    ) -> Any:
        """Run main(); return what it raised (SystemExit by default)."""
        with patch(f"{MODULE}.install_signal_handlers", self.install), \
                patch(f"{MODULE}.DatabasePools", self.pools_class), \
                patch(f"{MODULE}.run_worker", self.run_worker), \
                patch(f"{MODULE}.generate_worker_id", self.worker_id), \
                patch(f"{MODULE}.WorkerConfig", self.worker_config_class), \
                patch(
                    f"{MODULE}.DatabaseConfig", self.database_config_class
                ), \
                patch(f"{MODULE}.logging.basicConfig"), \
                pytest.raises(expect) as raised:
            main()
        return raised.value

    def stop_event(self) -> threading.Event:
        """The event main() created and handed to the installer."""
        [stop_event] = self.install.call_args.args
        return stop_event

    def calls(self) -> List[str]:
        return [name for name, _, _ in self.manager.mock_calls]


@pytest.fixture
def main_harness(monkeypatch: pytest.MonkeyPatch) -> Iterator[MainHarness]:
    yield MainHarness(monkeypatch)


@pytest.mark.parametrize("database_url", [None, ""], ids=["unset", "empty"])
def test_missing_database_url_exits_with_code_2(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    database_url: Optional[str],
) -> None:
    harness = MainHarness(monkeypatch, database_url=database_url)

    with caplog.at_level(logging.ERROR, logger=LOGGER):
        exit_status = harness.run()

    assert exit_status.code == 2
    harness.install.assert_not_called()
    harness.pools_class.assert_not_called()
    harness.run_worker.assert_not_called()
    [record] = _records(caplog, logging.ERROR)
    assert "DATABASE_URL" in record.getMessage()


@pytest.mark.parametrize(
    "invalid", ["worker_config_class", "database_config_class"]
)
def test_invalid_configuration_fails_before_opening_pools(
    main_harness: MainHarness,
    invalid: str,
) -> None:
    error = ValueError("lease_seconds must be a positive finite number")
    setattr(main_harness, invalid, MagicMock(side_effect=error))

    raised = main_harness.run(expect=ValueError)

    # Propagates as itself: a configuration bug, not a worker failure.
    assert raised is error
    main_harness.install.assert_not_called()
    main_harness.pools_class.assert_not_called()


def test_successful_run_exits_with_code_0(
    main_harness: MainHarness,
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.INFO, logger=LOGGER):
        exit_status = main_harness.run()

    assert exit_status.code == 0
    assert main_harness.pools.mock_calls == [call.open(), call.close()]
    assert "exit code 0" in _records(caplog, logging.INFO)[-1].getMessage()


def test_signal_handling_is_installed_before_pools_exist(
    main_harness: MainHarness,
) -> None:
    main_harness.run()

    # Pool threads must inherit the blocked signal mask.
    assert main_harness.calls() == [
        "generate_worker_id",
        "install",
        "DatabasePools",
        "DatabasePools().open",
        "run_worker",
        "DatabasePools().close",
    ]


def test_dependencies_are_wired_into_run_worker(
    main_harness: MainHarness,
) -> None:
    main_harness.run()

    main_harness.pools_class.assert_called_once_with(
        DATABASE_URL, DatabaseConfig()
    )
    stop_event = main_harness.stop_event()
    assert isinstance(stop_event, threading.Event)
    main_harness.run_worker.assert_called_once_with(
        main_harness.pools, WORKER_ID, WorkerConfig(), stop_event
    )
    # The event given to run_worker() is the one signals will set.
    assert main_harness.run_worker.call_args.args[3] is stop_event


@pytest.mark.parametrize("failing", ["open", "run_worker"])
def test_startup_or_runtime_failure_closes_pools_and_exits_1(
    main_harness: MainHarness,
    caplog: pytest.LogCaptureFixture,
    failing: str,
) -> None:
    error = RuntimeError(f"{failing} failed")
    if failing == "open":
        main_harness.pools.open.side_effect = error
    else:
        main_harness.run_worker.side_effect = error

    with caplog.at_level(logging.ERROR, logger=LOGGER):
        exit_status = main_harness.run()

    assert exit_status.code == 1
    main_harness.pools.close.assert_called_once_with()
    if failing == "open":
        main_harness.run_worker.assert_not_called()

    [record] = _records(caplog, logging.ERROR)
    assert record.exc_info[1] is error


def test_pool_close_failure_propagates_without_reporting_success(
    main_harness: MainHarness,
    caplog: pytest.LogCaptureFixture,
) -> None:
    error = RuntimeError("pool close failed")
    main_harness.pools.close.side_effect = error

    with caplog.at_level(logging.INFO, logger=LOGGER):
        raised = main_harness.run(expect=RuntimeError)

    # Not a SystemExit(0): the process exits unsuccessfully through
    # the uncaught exception, and "stopped" is never logged.
    assert raised is error
    assert not any(
        "stopped" in r.getMessage() for r in _records(caplog, logging.INFO)
    )


def test_shutdown_requested_during_startup_reaches_run_worker(
    main_harness: MainHarness,
) -> None:
    def signal_arrives_immediately(stop_event: threading.Event) -> None:
        stop_event.set()

    set_on_entry: List[bool] = []

    def record_event_on_entry(
        pools: Any,
        worker_id: str,
        config: WorkerConfig,
        stop_event: threading.Event,
    ) -> None:
        set_on_entry.append(stop_event.is_set())

    main_harness.install.side_effect = signal_arrives_immediately
    main_harness.run_worker.side_effect = record_event_on_entry

    exit_status = main_harness.run()

    # Already set when the runtime was entered, not only afterwards.
    assert set_on_entry == [True]
    assert exit_status.code == 0

