import pytest
from unittest.mock import MagicMock


from flamesdk.resources.utils.logging import FlameLogger
from flamesdk.resources.utils.constants import LogTypeLiteral


@pytest.fixture
def mock_po_client():
    return MagicMock()


@pytest.fixture
def flame_logger():
    return FlameLogger()


def test_add_po_client(flame_logger, mock_po_client):
    flame_logger.add_po_api(mock_po_client)
    assert flame_logger.po_api == mock_po_client


def test_set_runstatus(flame_logger):
    flame_logger.set_runstatus("executing")
    assert flame_logger.runstatus == "executing"


def test_new_log_without_po_client(flame_logger):
    flame_logger.new_log("Test log message", log_type=LogTypeLiteral.INFO.value)
    assert flame_logger.queue.empty() == False


def test_send_logs_from_queue(flame_logger, mock_po_client):
    flame_logger.new_log("Test log message", log_type=LogTypeLiteral.INFO.value)
    flame_logger.add_po_api(mock_po_client)

    flame_logger.send_logs_from_queue()
    assert flame_logger.queue.empty() == True


@pytest.fixture
def no_sleep(monkeypatch):
    monkeypatch.setattr("flamesdk.resources.utils.logging.time.sleep", lambda s: None)


def test_raise_error_forwards_message_but_not_hidden_detail(flame_logger, mock_po_client, no_sleep):
    flame_logger.add_po_api(mock_po_client)
    flame_logger.raise_error("generic error", hidden_error_msg="secret stack trace")

    assert flame_logger.runstatus == "failed"
    forwarded = [c.args[0] for c in mock_po_client.stream_logs.call_args_list]
    assert forwarded == ["generic error"]


def test_raise_error_after_terminal_state_is_not_forwarded(flame_logger, mock_po_client, no_sleep, caplog):
    flame_logger.add_po_api(mock_po_client)
    flame_logger.raise_error("first error", seconds=0)
    mock_po_client.stream_logs.reset_mock()

    flame_logger.raise_error("late error", hidden_error_msg="late stack trace")

    assert flame_logger.runstatus == "failed"
    mock_po_client.stream_logs.assert_not_called()
    assert "late error" in caplog.text
    assert "late stack trace" in caplog.text


def test_uncaught_exception_forwards_only_generic_error(flame_logger, mock_po_client, no_sleep, caplog):
    import sys
    from flamesdk.resources.utils.logging import _UNCAUGHT_EXCEPTION_MSG

    flame_logger.add_po_api(mock_po_client)
    try:
        raise RuntimeError("secret detail")
    except RuntimeError:
        sys.excepthook(*sys.exc_info())

    assert flame_logger.runstatus == "failed"
    forwarded = [c.args[0] for c in mock_po_client.stream_logs.call_args_list]
    assert forwarded == [_UNCAUGHT_EXCEPTION_MSG]
    assert "secret detail" in caplog.text  # stack trace stays in the local log


def test_uncaught_exception_in_thread_forwards_only_generic_error(flame_logger, mock_po_client, no_sleep):
    import threading
    from flamesdk.resources.utils.logging import _UNCAUGHT_EXCEPTION_MSG, _log_uncaught_in_thread

    flame_logger.add_po_api(mock_po_client)
    try:
        raise RuntimeError("secret detail")
    except RuntimeError as e:
        # pytest replaces threading.excepthook during tests, so call the SDK's thread hook directly
        _log_uncaught_in_thread(threading.ExceptHookArgs((type(e), e, e.__traceback__, None)), flame_logger)

    assert flame_logger.runstatus == "failed"
    forwarded = [c.args[0] for c in mock_po_client.stream_logs.call_args_list]
    assert forwarded == [_UNCAUGHT_EXCEPTION_MSG]
