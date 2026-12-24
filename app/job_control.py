"""Signals that must reach the worker without transfer retries or fallback."""


class JobControlError(RuntimeError):
    """Stop the current operation and let the job manager decide its state."""


class JobPausedError(JobControlError):
    pass


class JobCancelledError(JobControlError):
    pass


class DiskSpaceGuardTriggered(JobControlError):
    """The free space now or after a planned write would violate the reserve."""

    def __init__(self, free_gb: float, min_free_gb: float, *, required_bytes: int = 0):
        self.free_gb = free_gb
        self.min_free_gb = min_free_gb
        self.required_bytes = required_bytes
        if required_bytes:
            reason = (
                f"{free_gb:.2f} GB free, write of {required_bytes:,} bytes "
                f"would breach the {min_free_gb:.2f} GB minimum."
            )
        else:
            reason = f"{free_gb:.2f} GB free < {min_free_gb:.2f} GB minimum."
        super().__init__(f"Disk space guard triggered: {reason}")


def check_disk_headroom(free_gb: float, min_free_gb: float, required_bytes: int) -> None:
    if free_gb < min_free_gb:
        raise DiskSpaceGuardTriggered(free_gb, min_free_gb)
    if required_bytes > int((free_gb - min_free_gb) * 1024**3):
        raise DiskSpaceGuardTriggered(free_gb, min_free_gb, required_bytes=required_bytes)
