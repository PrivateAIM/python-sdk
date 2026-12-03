"""Logging for analysis containers, with forwarding to the PO service."""

import string
import time
from typing import Union, Optional
import queue
import logging
import json
import sys
import threading
from collections.abc import Iterable

from flamesdk.resources.utils.constants import AnalysisStatus, LogTypeLiteral


class FlameLogger:
    """Writes analysis logs locally and forwards them to the PO service.

    The logger is constructed before any sidecar client exists, so logs made
    early are held in a queue; :meth:`add_po_api` attaches the PO service once
    it is up and the backlog is flushed on the next submission.

    Every log also carries the node's current run status and progress, which is
    why those are tracked here rather than by the caller.
    """

    def __init__(self, silent: bool = False) -> None:
        """
        Initialize the FlameLog class with a silent mode.
        :param silent: If True, logs will not be printed to console.
        """
        self.queue = queue.Queue()
        self.po_api = None  # Placeholder for PO_API instance
        self.silent = silent
        self.runstatus = AnalysisStatus.STARTING.value  # Default status for logs
        self.log_ph = ""
        self.progress = 0
        self.logger = _get_logger()
        _install_uncaught_hooks(self)

    def add_po_api(self, po_api) -> None:
        """
        Add a POAPI instance to the FlameLogger.
        :param po_api: An instance of POAPI.
        """
        self.po_api = po_api

    def set_runstatus(self, status: str) -> None:
        """
        Set the run status for the logger.
        :param status: The status to set (e.g., 'starting', 'executing', 'stopped', 'executed', 'failed').
        """
        if status not in [s.value for s in AnalysisStatus]:
            status = AnalysisStatus.FAILED.value
        if status == AnalysisStatus.STOPPED.value:
            self.new_log(
                msg="Analysis execution was stopped on another node.",
                log_type=LogTypeLiteral.INFO.value,
            )
        if self.runstatus not in [
            AnalysisStatus.EXECUTED.value,
            AnalysisStatus.STOPPED.value,
            AnalysisStatus.FAILED.value,
        ]:
            self.runstatus = status

    def set_progress(self, progress: Union[int, float]) -> None:
        """
        Set the analysis progress in the logger.
        :param progress:
        """
        if isinstance(progress, float):
            progress = int(progress)
        if not (0 <= progress <= 100):
            self.new_log(
                msg=f"Invalid progress: {progress} (should be a numeric value between 0 and 100).",
                log_type=LogTypeLiteral.WARNING.value,
            )
        elif self.progress > progress:
            self.new_log(
                msg="Progress value needs to be higher to current progress (i.e. only register progress, "
                "if actual progress has been made).",
                log_type=LogTypeLiteral.WARNING.value,
            )
        else:
            self.progress = progress

    def send_logs_from_queue(self) -> None:
        """
        Send all logs from the queue to the POAPI.
        """
        if self.po_api is None:
            self.raise_error(
                "Error: POAPI instance is not set. Use add_po_api() to set it before sending logs."
            )
        if not self.queue.empty():
            while not self.queue.empty():
                log_dict = self.queue.get()
                self.po_api.stream_logs(
                    log_dict["msg"],
                    log_dict["log_type"],
                    log_dict["status"],
                    log_dict["progress"],
                )
                self.queue.task_done()

    def new_log(
        self,
        msg: Union[str, bytes, Iterable],
        sep: str = "",
        end: str = "",
        log_type: str = LogTypeLiteral.INFO.value,
        append: bool = False,
        halt_submission: bool = False,
        hidden_error_msg: Optional[str] = None,
    ) -> None:
        """
        Print logs to console, if silent is set to False. May raise IOError, if append=False and log_type receives
        an invalid value.
        :param msg:
        :param sep:
        :param end:
        :param log_type:
        :param append:
        :param halt_submission:
        :param hidden_error_msg:
        :return:
        """
        log_type_literals = [lt.value for lt in LogTypeLiteral]
        if log_type not in log_type_literals:
            self.raise_error(
                f"When attempting to use logging function, this error occurred: Invalid log type given "
                f"to logging function (known log_types={log_type_literals}, "
                f"received log_type={log_type})."
            )

        if not self.silent:
            if isinstance(msg, bytes):
                msg = msg.decode("utf-8", errors="replace")
                log = "".join(filter(lambda x: x in string.printable, msg)) + end
            elif isinstance(msg, str):
                log = msg + end
            elif isinstance(msg, Iterable):
                log = sep.join(msg) + end
            else:
                self.raise_error(
                    f"Attempted to log msg of neither type str, bytes, or joinable iterable "
                    f"(type(msg)={type(msg)})."
                )
                return

            if hidden_error_msg is None:
                if log_type == LogTypeLiteral.DEBUG.value:
                    self.logger.debug(log)
                elif log_type == LogTypeLiteral.INFO.value:
                    self.logger.info(log)
                elif log_type == LogTypeLiteral.NOTICE.value:
                    self.logger.notice(log)
                elif log_type == LogTypeLiteral.WARNING.value:
                    self.logger.warning(log)
                elif log_type == LogTypeLiteral.ALERT.value:
                    self.logger.alert(log)
                elif log_type == LogTypeLiteral.EMERGENCY.value:
                    self.logger.emerg(log)
                elif log_type == LogTypeLiteral.ERROR.value:
                    self.logger.error(log)
                elif log_type == LogTypeLiteral.CRITICAL.value:
                    self.logger.critical(log)
                else:
                    pass  # Impossible to reach
            else:
                self.logger.error(log + hidden_error_msg)

            if halt_submission:
                self.log_ph = log
            else:
                if append:
                    log = self.log_ph + log
                    self.log_ph = ""
                self._submit_logs(log, log_type, self.runstatus)

    def raise_error(
        self, message: str, hidden_error_msg: Optional[str] = None, seconds: int = 1000
    ) -> None:
        """Report an unrecoverable error and then stall the caller.

        Despite the name this raises nothing and never returns within
        ``seconds``. It flips the run status to ``FAILED``, submits the message,
        and then sleeps, so the platform can collect the final logs and reap
        the container rather than the process dying first. Execution therefore
        does not resume at the call site - treat a call to this as terminal.

        A node already in a terminal state keeps the status it has, so a
        shutdown in progress is not overwritten by a late failure. Such a late
        error is not forwarded, but still written to the container's local log.

        :param message: the error reported to the analyst through the PO service
        :param hidden_error_msg: detail kept in the container's local log only,
            e.g. a stack trace that should not reach the analyst
        :param seconds: how long to stall before returning
        """
        if self.runstatus not in [
            AnalysisStatus.EXECUTED.value,
            AnalysisStatus.STOPPED.value,
            AnalysisStatus.FAILED.value,
        ]:
            self.new_log(message, log_type=LogTypeLiteral.ERROR.value)
            self.set_runstatus(AnalysisStatus.FAILED.value)
        else:
            self.logger.error(message)

        if hidden_error_msg is not None:
            self.logger.error(hidden_error_msg)

        time.sleep(seconds)

    def _submit_logs(self, log: str, log_type: str, status: str) -> None:
        """Forward one log to the PO service, queueing it if that is not possible.

        Logs made before :meth:`add_po_api` - or while submission is failing -
        are kept in the queue and retried with the next submission, so none are
        lost while the sidecars are still coming up.

        :param log: the log message
        :param log_type: severity, a :class:`LogTypeLiteral` value
        :param status: run status recorded alongside the log
        """
        if self.po_api is None:
            log_dict = {
                "msg": log,
                "log_type": log_type,
                "status": status,
                "progress": self.progress,
            }
            self.queue.put(log_dict)
        else:
            try:
                self.send_logs_from_queue()
                self.po_api.stream_logs(log, log_type, status, self.progress)
            except Exception as e:
                # If sending fails, we can still queue the log
                log_dict = {
                    "msg": log,
                    "log_type": log_type,
                    "status": status,
                    "progress": self.progress,
                }
                self.queue.put(log_dict)

                # But also create new error log for queue
                error_log_dict = {
                    "msg": "Failed to send log to POAPI",
                    "log_type": LogTypeLiteral.WARNING.value,
                    "status": status,
                    "progress": self.progress,
                }
                self.queue.put(error_log_dict)
                self.logger.error(f"Failed to send log to POAPI: {repr(e)}")


class JsonFormatter(logging.Formatter):
    """Emit each log record as a single JSON line for structured log ingestion."""

    def format(self, record: logging.LogRecord) -> str:
        """Serialize the log record as a single JSON object on one line.

        Always includes ``timestamp``, ``level``, ``logger``, ``module``, and
        ``msg`` fields. When the record carries exception info, a formatted
        traceback is added under ``error``.
        """
        log = {
            "timestamp": self.formatTime(record, "%Y-%m-%dT%H:%M:%S"),
            "level": record.levelname,
            "logger": record.name,
            "module": record.module,
            "msg": record.getMessage(),
        }

        if record.exc_info:
            log["error"] = self.formatException(record.exc_info)

        return json.dumps(log, default=str)  # for non-serializable msgs


def _get_logger() -> logging.Logger:
    """Return a process-wide logger configured for JSON output.

    Returns:
        A :class:`logging.Logger` ready for use.
    """
    # Standard Log Levels
    ## logging.NOTSET: 0
    ## logging.DEBUG: 10
    ## logging.INFO: 20
    _set_custom_log_level(25, LogTypeLiteral.NOTICE.value.upper())
    ## logging.WARNING: 30
    _set_custom_log_level(33, LogTypeLiteral.ALERT.value.upper())
    _set_custom_log_level(36, LogTypeLiteral.EMERGENCY.value.upper())
    ## logging.ERROR: 40
    ## logging.CRITICAL: 50

    root = logging.getLogger()
    if not any(isinstance(h.formatter, JsonFormatter) for h in root.handlers):
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JsonFormatter())
        root.addHandler(handler)
        root.setLevel(logging.DEBUG)

    sys.excepthook = _log_uncaught
    threading.excepthook = _log_uncaught_in_thread

    logger = logging.getLogger(__name__)
    return logger


def _set_custom_log_level(level, level_name):
    """Register a new log level and expose it as a method on ``Logger`` and module function.

    After calling ``_set_custom_log_level(21, 'ACTION')`` you can write
    ``logger.action("...")`` and ``logging.action("...")``.

    :param level: Integer log level (between existing stdlib levels).
    :param level_name: Human-readable name; used uppercase as the level name and
        lowercase as the method/function name.
    """

    def logForLevel(self, message, *args, **kws):
        """Log at the custom level; bound onto ``Logger`` as a method."""
        if self.isEnabledFor(level):
            self._log(level, message, args, **kws)

    def logToRoot(message, *args, **kwargs):
        """Log at the custom level on the root logger; bound onto ``logging``."""
        logging.log(level, message, *args, **kwargs)

    logging.addLevelName(level, level_name.upper())
    setattr(logging, level_name.upper(), level)
    setattr(logging.getLoggerClass(), level_name.lower(), logForLevel)
    setattr(logging, level_name.lower(), logToRoot)


_UNCAUGHT_EXCEPTION_MSG = (
    "Analysis failed due to an unhandled exception (stack trace see in node)"
)


def _install_uncaught_hooks(flame_logger: FlameLogger) -> None:
    """Install exception hooks that also report crashes through ``flame_logger``.

    The stack trace stays in the container's local log; only the generic
    :data:`_UNCAUGHT_EXCEPTION_MSG` is forwarded to the PO service.

    :param flame_logger: logger through which the generic error is forwarded
    """
    sys.excepthook = lambda exc_type, exc, tb: _log_uncaught(
        exc_type, exc, tb, flame_logger
    )
    threading.excepthook = lambda a: _log_uncaught_in_thread(a, flame_logger)


def _log_uncaught_in_thread(
    args: threading.ExceptHookArgs, flame_logger: Optional[FlameLogger] = None
) -> None:
    """``threading.excepthook`` counterpart of :func:`_log_uncaught`.

    ``SystemExit`` is ignored, matching the default thread hook.

    :param args: the hook arguments supplied by :mod:`threading`
    :param flame_logger: logger through which the generic error is forwarded
    """
    if issubclass(args.exc_type, SystemExit):
        return
    _log_uncaught(args.exc_type, args.exc_value, args.exc_traceback, flame_logger)


def _log_uncaught(exc_type, exc, tb, flame_logger: Optional[FlameLogger] = None):
    """Route uncaught exceptions into the log instead of the bare stderr hook.

    Installed as ``sys.excepthook`` so that a crash in analysis code is captured
    in the container's log. The stack trace is only ever written locally; if a
    ``flame_logger`` is given, a fixed generic error is forwarded to the PO
    service and the run status is set to failed. ``KeyboardInterrupt`` is handed
    back to the default hook so that interactive interrupts still behave normally.

    :param exc_type: class of the uncaught exception
    :param exc: the exception instance
    :param tb: the traceback
    :param flame_logger: logger through which the generic error is forwarded
    """
    if issubclass(exc_type, KeyboardInterrupt):
        sys.__excepthook__(exc_type, exc, tb)
        return
    logging.getLogger("uncaught").critical(
        "Unhandled exception", exc_info=(exc_type, exc, tb)
    )
    if flame_logger is not None:
        try:
            flame_logger.raise_error(_UNCAUGHT_EXCEPTION_MSG)
        except Exception as e:
            logging.getLogger("uncaught").error(
                f"Failed to forward unhandled exception: {repr(e)}"
            )
