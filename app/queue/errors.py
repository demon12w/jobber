class NonRetryable(Exception):
    """Raise from a handler to send the job straight to `dead` without retries."""


class HandlerNotRegistered(Exception):
    pass


class LeaseLost(Exception):
    """The worker lost its claim on the job (reaper reclaimed it)."""
