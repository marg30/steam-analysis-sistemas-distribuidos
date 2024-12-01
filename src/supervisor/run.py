"""Supervisor module"""
import logging
import subprocess
import threading
import time

from cache import TTLDict
from config import SupervisorConfig
from multiprocessing import Manager

from udp.connection import UDPSocket
from messages import MsgBuilder

class Run:

    def __init__(self, config: SupervisorConfig):
        self.config = config
        self._shutdown_flag = Manager().Value('i', 0)
        self._nodes_status = TTLDict(
            ttl=self.config.time_between_status * 10
        )
        self.is_leader = False
        self.sock = None
        self.approvals = 0
        self.supervisors = list(filter(lambda x: "supervisor" in x, self.config.nodes_to_check))
        self.approvals_needed = len(self.supervisors) // 2 + 1
        self.current_recoveries = {}
        self.recoveries_in_progress_from_others = {}

    def stop(self):
        logging.info(f"[{self.config.node_name}] Received shutdown request.")
        self._shutdown_flag.value = 1

    def __check_nodes(self):
        for node_name in self.config.nodes_to_check:
            if node_name == self.config.node_name:
                continue
            if node_name in self._nodes_status:
                continue
            if node_name in self.current_recoveries:
                continue
            if node_name in self.recoveries_in_progress_from_others:
                continue
            self.__send_recovery_request(node_name)

    def __send_recovery_request(self, node_name):
        timestamp = time.time()
        logging.info(f"[{self.config.node_name}] Initiating recovery for: {node_name} at {timestamp}")
        waiting_for_approval_event = threading.Event()
        self.current_recoveries[node_name] = (timestamp, waiting_for_approval_event)
        # for supervisor_id in self.supervisors:
        #     if supervisor_id != self.config.node_name:
        # self.sock.send(MsgBuilder.recover_node(self.config.node_name, node_name), supervisor_port)
        try:
            self.sock.send_broadcast(MsgBuilder.recover_node(self.config.node_name, node_name, timestamp), 12345)
        except PermissionError as e:
            logging.error(f"Broadcast failed due to permission error: {e}")
            del self.current_recoveries[node_name]
        except Exception as e:
            logging.error(f"Unexpected error: {e}")
            del self.current_recoveries[node_name]
        threading.Thread(target=self.__recover_node, args=(node_name, waiting_for_approval_event)).start()

    def __recover_node(self, node_name, event):
        event_set = event.wait(self.config.consensus_timeout)
        if event_set:
            result = subprocess.run(['docker', 'start', node_name], check=False, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            logging.info('Command executed. Result={}. Output={}. Error={}'.format(result.returncode, result.stdout, result.stderr))
        else:
            logging.info(f"[{self.config.node_name}] Consensus not reached for recovering {node_name}")

    def _handle_msg(self, data, address):
        if data["msg_type"] == "RECOVER_NODE":
            logging.debug(f"[{self.config.node_name}] Received RECOVER_NODE: {data}")
            target_node = data["node_to_recover"]
            incoming_timestamp = data["timestamp"]

            # Check for existing recovery
            if target_node in self.current_recoveries:
                local_timestamp, _ = self.current_recoveries[target_node]
                if incoming_timestamp < local_timestamp:
                    logging.info(f"[{self.config.node_name}] Cancelling local recovery for {target_node} in favor of earlier request.")
                    del self.current_recoveries[target_node]
                    self.sock.send(MsgBuilder.recovery_ok(self.config.node_name, target_node), address)
                    self.recoveries_in_progress_from_others[target_node] = time.time()
                else:
                    logging.info(f"[{self.config.node_name}] Ignoring RECOVER_NODE for {target_node} with later timestamp.")
            else:
                self.sock.send(MsgBuilder.recovery_ok(self.config.node_name, target_node), address)
                self._nodes_status[target_node] = time.time()
                self.recoveries_in_progress_from_others[target_node] = time.time()

        elif data["msg_type"] == "RECOVERY_OK":
            logging.debug(f"[{self.config.node_name}] Received RECOVERY_OK: {data}")
            target_node = data["node_to_recover"]
            if target_node in self.current_recoveries:
                self.approvals += 1
                if self.approvals >= self.approvals_needed:
                    self.current_recoveries[target_node][1].set()
                    self.approvals = 0
                    logging.info(f"[{self.config.node_name}] Consensus reached for recovering {target_node}")
                    self._nodes_status[target_node] = time.time()
                    del self.current_recoveries[target_node]
                else:
                    logging.debug(f"[{self.config.node_name}] Waiting for more approvals")

    def _handle(self, data, address):
        if "msg_type" in data:
            self._handle_msg(data, address)
        else:
            incoming_node_name = str(data["node_name"])
            if incoming_node_name == str(self.config.node_name):
                return
            logging.info(f"[{self.config.node_name}] Received: {data}")
            self._nodes_status[incoming_node_name] = data["status"]

    def run(self):
        self.sock = UDPSocket()
        self.sock.bind(('', 12345)) # UNHARDCODE PORT
        last_check = time.time()
        check_interval = self.config.time_between_status
        while not self._shutdown_flag.value:
            msg, address = self.sock.receive()
            self._handle(msg, address)

            if time.time() - last_check >= check_interval:
                self.__check_nodes()
