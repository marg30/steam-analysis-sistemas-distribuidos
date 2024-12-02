"""Supervisor module"""
import logging
import subprocess

from cache import TTLDict
from config import SupervisorConfig
from multiprocessing import Manager

from udp.connection import UDPSocket

class Run:

    def __init__(self, config: SupervisorConfig):
        self.config = config
        self._shutdown_flag = Manager().Value('i', 0)
        self._nodes_status = TTLDict(
            ttl=self.config.time_between_status * 5
        )
        self.is_leader = False
        self.sock = None

    def stop(self):
        logging.info(f"[{self.config.node_name}] Received shutdown request.")
        self._shutdown_flag.value = 1

    def __check_nodes(self):
        for node_name in self.config.nodes_to_check:
            if node_name == self.config.node_name:
                continue
            if node_name in self._nodes_status:
                continue
            logging.info(f"[{self.config.node_name}] Recovery: {node_name}")
            result = subprocess.run(['docker', 'start', node_name], check=False, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            logging.info('Command executed. Result={}. Output={}. Error={}'.format(result.returncode, result.stdout, result.stderr))

    def _handle(self, data):
        incoming_node_name = str(data["node_name"])
        if incoming_node_name == str(self.config.node_name):
            # Skip processing self status updates
            return
        logging.info(f"[{self.config.node_name}] Received: {data}")
        self._nodes_status[incoming_node_name] = data["status"]

    def run(self):
        self.sock = UDPSocket()
        self.sock.bind(('', 12345)) # UNHARDCODE PORT
        logging.info(f"Checking {self.config.nodes_to_check}")
        while not self._shutdown_flag.value:
            msg, _ = self.sock.receive()
            self._handle(msg)
            self.__check_nodes()
