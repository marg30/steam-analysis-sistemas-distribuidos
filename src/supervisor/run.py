"""Supervisor module"""
import json
import logging
import subprocess
import time

from cache import TTLDict
from config import SupervisorConfig
from multiprocessing import Manager, Process

from udp.connection import SocketMode, UDPSocket

class Run:

    def __init__(self, config: SupervisorConfig, pipe):
        self.config = config
        self.pipe = pipe
        self._shutdown_flag = Manager().Value('i', 0)
        self._processes = []
        self._supervisors_status = TTLDict(
            ttl=self.config.time_between_status * 10
        )
        self.is_leader = False
        self.sock = None

    def stop(self):
        logging.info(f"[SUPERVISOR_{self.config.node_id}] Received shutdown request.")
        self._shutdown_flag.value = 1
        p: Process
        for p in self._processes:
            p.terminate()
            p.join()

    def __build_status(self):
        return json.dumps({
            "node_id": self.config.node_id,
            "status": {
                "ts": time.time()
            }
        })

    def __publish_heartbeat(self):
        sock = UDPSocket(mode=SocketMode.BROADCAST)
        while not self._shutdown_flag.value:
            logging.info(f"[SUPERVISOR_{self.config.node_id}] Sending status")
            sock.send_broadcast(
                self.__build_status(), 12345 # UNHARDCODE PORT

            )
            time.sleep(self.config.time_between_status)

    def __check_nodes(self):
        for node_name in self.config.nodes_to_check:
            if node_name == f"supervisor_{self.config.node_id}":
                continue
            if str(node_name.split("_")[-1]) in self._supervisors_status:
                continue
            logging.info(f"[SUPERVISOR_{self.config.node_id}] Recovery: {node_name}")
            result = subprocess.run(['docker', 'start', node_name], check=False, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            logging.info('Command executed. Result={}. Output={}. Error={}'.format(result.returncode, result.stdout, result.stderr))

    def _handle(self, data):
        incoming_node_id = str(data["node_id"])
        if incoming_node_id == str(self.config.node_id):
            # Skip processing self status updates
            return
        logging.info(f"[SUPERVISOR_{self.config.node_id}] Received: {data}")
        self._supervisors_status[incoming_node_id] = data["status"]

    def run(self):
        p = Process(target=self.__publish_heartbeat, args=())
        p.start()
        self.start_time = time.time()
        self._processes.append(p)
        self.sock = UDPSocket()
        self.sock.bind(('', 12345)) # UNHARDCODE PORT
        while not self._shutdown_flag.value:
            msg, _ = self.sock.receive()
            self._handle(msg)
            self.__check_nodes()
