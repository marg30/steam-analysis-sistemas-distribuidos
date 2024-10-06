"""Module for the Node class."""
from multiprocessing import Pipe
import signal

class Node:
    """Node class that runs a subprocess and handles SIGTERM signal."""
    def __init__(self, subprocess_cls, *args, **kwargs):
        """Initialize the Node class."""
        (self.pipe, child_pipe) = Pipe(duplex=False)
        kwargs["pipe"] = child_pipe
        self.subprocess = subprocess_cls(*args, **kwargs)
        signal.signal(signal.SIGTERM, self.__handle_sigterm)

    def __handle_sigterm(self, signum, frame):
        self.subprocess.terminate()
        self.subprocess.join()
        self.pipe.close()
        exit(0)

    def run(self):
        """Run the subprocess."""
        self.subprocess.start()
