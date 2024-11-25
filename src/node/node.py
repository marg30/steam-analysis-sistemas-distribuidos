"""Module for the Node class."""
import logging
import signal

from multiprocessing import Manager, Pipe, Process
import time
from udp.connection import SocketMode, UDPSocket

NODE_HEARTBEAT_PERIOD_SECONDS = 1


class Node:
    """Node class that runs a subprocess and handles SIGTERM signal."""
    def __init__(self, node_name, subprocess_cls, *args, **kwargs):
        """Initialize the Node class."""
        self.node_name = node_name
        (self.pipe, child_pipe) = Pipe(duplex=False)
        # kwargs["pipe"] = child_pipe
        self.subprocess = subprocess_cls(*args, **kwargs)
        self.heartbeat_shutdown = Manager().Value('i', 0)
        self.heartbeat_process = None
        signal.signal(signal.SIGTERM, self.__handle_sigterm)

    def __handle_sigterm(self, signum, frame):
        self.subprocess.stop()
        self.pipe.close()
        self.heartbeat_shutdown.value = 1
        if self.heartbeat_process:
            self.heartbeat_process.join()

    def __build_status(self):
        return {
            "node_name": self.node_name,
            "status": {
                "ts": time.time()
            }
        }

    def __publish_heartbeat(self):
        sock = UDPSocket(mode=SocketMode.BROADCAST)
        while not self.heartbeat_shutdown.value:
            logging.debug(f"[{self.node_name}] sending status")
            sock.send_broadcast(
                self.__build_status(), 12345 # UNHARDCODE PORT
            )
            time.sleep(NODE_HEARTBEAT_PERIOD_SECONDS)

    def run(self):
        """Run the subprocess."""
        p = Process(target=self.__publish_heartbeat, args=())
        p.start()
        self.heartbeat_process = p
        self.subprocess.run()
