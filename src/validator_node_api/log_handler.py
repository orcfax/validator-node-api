"""Configuration related to logging.

rsyslogd monitoring (below), can be followed using the following
patterns:

   `tail -f  /var/log/syslog | grep "validator-node-api"`
   `journalctl -o short-iso --utc -f -n50 -g "validator-node-api"`

Additional logging can be added if desired, such as output to a file,
or rotating file, somewhere sensible on disk.
"""

import logging
import time


class RobustSysLogHandler(logging.handlers.SysLogHandler):
    """Syslog handler that doesn't error if the socket isn't
    available, e.g. on MacOSX or Windows where /dev/log might need to
    be configured differently.
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

    def handleError(self, record):
        pass


log_sys = RobustSysLogHandler(address="/dev/log")
log_sys_formatter = logging.Formatter(
    ":: validator-node-api :: %(levelname)s :: %(filename)s:%(lineno)s:%(funcName)s() :: %(message)s"
)
log_sys.setFormatter(log_sys_formatter)


def log_init():
    """Initialize logging using default logging config and include
    any custom handlers as defined above.
    """
    logging.basicConfig(
        format="%(asctime)-15s %(levelname)s :: %(filename)s:%(lineno)s:%(funcName)s() :: %(message)s",  # noqa: E501
        datefmt="%Y-%m-%d %H:%M:%S",
        level="INFO",
        handlers=[
            logging.StreamHandler(),
            log_sys,
        ],
    )
    logging.Formatter.converter = time.gmtime
