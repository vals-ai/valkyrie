import time
from collections.abc import Callable


def call_with_retry(
    func: Callable[[], int],
    max_attempts: int = 8,
    base_delay: float = 1.0,
) -> int:
    for attempt in range(max_attempts):
        status = func()
        if status == 200:
            return status
        if attempt < max_attempts - 1:
            time.sleep(base_delay * (2**attempt))
    return 503
