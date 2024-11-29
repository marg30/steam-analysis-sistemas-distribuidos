import time
from functools import wraps

class MaxRetriesReached(Exception):
    """Custom exception raised when maximum retries are reached."""
    def __init__(self, message):
        super().__init__(message)

class RetryDecorator:
    def __init__(self, max_retries=3, backoff_factor=1, on_retry_fn=None):
        """
        Initialize the retry decorator.

        Args:
            max_retries (int): Maximum number of retries before giving up.
            backoff_factor (int or float): Exponential backoff factor (in seconds).
        """
        self.max_retries = max_retries
        self.backoff_factor = backoff_factor
        self.on_retry_fn = on_retry_fn

    def __call__(self, func):
        """Wrap the target function with retry logic."""
        @wraps(func)
        def wrapper(*args, **kwargs):
            retries = 0
            while retries < self.max_retries:
                try:
                    return func(*args, **kwargs)
                except (ConnectionError, RuntimeError) as e:
                    retries += 1
                    if retries < self.max_retries:
                        sleep_time = self.backoff_factor * (2 ** (retries - 1))
                        print(f"Retry {retries}/{self.max_retries} for {func.__name__} after {sleep_time:.2f}s due to {e}")
                        time.sleep(sleep_time)
                        if not self.on_retry_fn is None:
                            self.on_retry_fn()
                    else:
                        print(f"Failed after {self.max_retries} retries. Last error: {e}")
                        raise MaxRetriesReached(
                            f"Maximum retries reached for {func.__name__}."
                        ) from e
        return wrapper
