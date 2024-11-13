"""Supervisor module"""
import json
import logging
import subprocess
import time

from cache import TTLDict
from config import SupervisorConfig
from mom.mom_exchange import PublisherExchange, SuscriberExchange
from multiprocessing import Manager, Process

class Run:

    def __init__(self, config: SupervisorConfig, pipe):
        self.config = config
        self.pipe = pipe
        self._shutdown_flag = Manager().Value('i', 0)
        self._processes = []
        self._supervisors_status = TTLDict(
            ttl=self.config.time_between_status * 10
        )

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

    def __publish_healthcheck(self):
        supervisor_exchange = PublisherExchange(
            'supervisors_exchange',
        )
        while not self._shutdown_flag.value:
            logging.info(f"[SUPERVISOR_{self.config.node_id}] Sending status")
            supervisor_exchange.send_message(
                self.__build_status(),
                routing_key='supervisors'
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
        p = Process(target=self.__publish_healthcheck, args=())
        p.start()
        self._processes.append(p)
        subscriber = SuscriberExchange(
            exchange_name='supervisors_exchange',
            routing_keys=['supervisors'],
            queue_name=f'supervisor_{self.config.node_id}'
        )
        while not self._shutdown_flag.value:
            with subscriber.next() as encoded_msg:
                logging.info(f"[SUPERVISOR_{self.config.node_id}] Dequeued msg")
                if encoded_msg is None:
                    break
                data = json.loads(encoded_msg)
                self._handle(data)
            self.__check_nodes()
