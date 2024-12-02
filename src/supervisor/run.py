"""Supervisor module"""
import logging
import random
import subprocess
import time

from cache import TTLDict
from config import SupervisorConfig
from multiprocessing import Manager

from udp.connection import UDPSocket
from messages import MsgBuilder

class Run:
    MAX_RECOVERY_ATTEMPTS = 3

    def __init__(self, config: SupervisorConfig):
        self.config = config
        self._shutdown_flag = Manager().Value('i', 0)
        self._nodes_status = TTLDict(
            ttl=self.config.time_between_status * 5
        )
        self.is_leader = False
        self.sock = None
        self.approvals_needed = 0
        self.current_recoveries = {}
        self.recoveries_in_progress_from_others = {}

    def stop(self):
        logging.info(f"[{self.config.node_name}] Received shutdown request.")
        self._shutdown_flag.value = 1

    def __check_consensus(self, node_name):
        recovery = self.current_recoveries[node_name]
        if "consensus" in recovery.keys():
            return "APPROVED"
        if recovery["denies"] + recovery["approvals"] == len(self._alive_supervisors()):
            return "ABORT"
        return "WAIT"

    def __check_nodes(self):
        for node_name in self.config.nodes_to_check:
            if node_name == self.config.node_name:
                continue
            if node_name in self._nodes_status:
                continue

            if node_name in self.current_recoveries:
                recovery = self.current_recoveries[node_name]
                consensus = self.__check_consensus(node_name)
                if consensus == "ABORT":
                    logging.info(f"[{self.config.node_name}] Consensus not reached for recovering {node_name}, attempt {recovery['attempts']}")
                elif consensus == "WAIT":
                    continue
                else:
                    logging.info(f"[{self.config.node_name}] Consensus reached for {node_name}")
                    self.__recover_command(node_name)
                    del self.current_recoveries[node_name]
                    continue
            if node_name in self.recoveries_in_progress_from_others:
                if time.time() - self.recoveries_in_progress_from_others[node_name] > self.config.consensus_timeout:
                    del self.recoveries_in_progress_from_others[node_name]
                else:
                    continue
            self._update_approvals_needed()
            self.__send_recovery_request(node_name)

    def __send_recovery_request(self, node_name):
        recovery = self.current_recoveries.get(node_name)
        if recovery and time.time() - recovery["timestamp"] < self.config.recovery_cooldown:
            logging.info(f"Cooldown active for {node_name}, skipping recovery request.")
            return
        if self.approvals_needed == 0:
            self.__recover_command(node_name)
            return
        timestamp = time.time()
        logging.info(f"[{self.config.node_name}] Initiating recovery for: {node_name} at {timestamp}")
        self.current_recoveries[node_name] = {
            "timestamp": timestamp,
            "approvals": 0,
            "denies": 0,
            "attempts": recovery["attempts"] + 1 if recovery else 1,
        }
        self.sock.send_broadcast(
            MsgBuilder.recover_node(self.config.node_name, node_name, timestamp),
            12345
        )

    def __recover_command(self, node_name):
        result = subprocess.run(['docker', 'start', node_name], check=False, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        logging.info('Command executed. Result={}. Output={}. Error={}'.format(result.returncode, result.stdout, result.stderr))
        # logging.warning(f"[{self.config.node_name}] Skipping consensus after {attempts} attempts for {node_name}")

    def _handle_recovery_node_msg(self, data, address):
        logging.info(f"[{self.config.node_name}] Received RECOVER_NODE: {data}")
        target_node = data["node_to_recover"]
        incoming_timestamp = data["timestamp"]
        # CASE 1: Not recovering that node
        if not target_node in self.current_recoveries:
            self.sock.send(MsgBuilder.recovery_ok(self.config.node_name, target_node), address)
            self.recoveries_in_progress_from_others[target_node] = min(
                self.recoveries_in_progress_from_others.get(target_node, incoming_timestamp),
                incoming_timestamp
            )
            return

        recovery = self.current_recoveries[target_node]
        # CASE 2: Recovering that node and I win
        if incoming_timestamp >= recovery["timestamp"]:
            self.sock.send(MsgBuilder.recovery_deny(self.config.node_name, target_node), address)
            logging.info(f"[{self.config.node_name}] Denying RECOVER_NODE for {target_node} from {data['node_id']} with later timestamp.")
            return

        # CASE 3: Recovering that node and I lose
        self.sock.send(MsgBuilder.recovery_ok(self.config.node_name, target_node), address)
        logging.info(f"[{self.config.node_name}] Cancelling local recovery for {target_node} in favor of earlier request.")
        del self.current_recoveries[target_node]
        self.recoveries_in_progress_from_others[target_node] = min(
            self.recoveries_in_progress_from_others.get(target_node, incoming_timestamp),
            incoming_timestamp
        )

    def _handle_recovery_ok_msg(self, data):
        target_node = data["node_to_recover"]
        if target_node not in self.current_recoveries:
            return
        recovery = self.current_recoveries[target_node]
        recovery["approvals"] += 1
        if recovery["approvals"] >= self.approvals_needed:
            recovery["consensus"] = True
            logging.info(f"[{self.config.node_name}] Consensus updated for {target_node}")
        logging.info(f"[{self.config.node_name}] Received RECOVERY_OK: Approvals for {target_node}: {recovery['approvals']}/{self.approvals_needed} - {data}")

    def _handle_recovery_deny_msg(self, data):
        target_node = data["node_to_recover"]
        if target_node in self.current_recoveries:
            recovery = self.current_recoveries[target_node]
            recovery["denies"] += 1
            if recovery["approvals"] >= self.approvals_needed:
                recovery["consensus"] = True
                logging.info(f"[{self.config.node_name}] Consensus updated for {target_node}")
            logging.info(f"[{self.config.node_name}] Received RECOVERY_DENY: Approvals for {target_node}: {recovery['approvals']}/{self.approvals_needed} - {data}")

    def _handle(self, data, address):
        if "msg_type" in data:
            if data["node_id"] == self.config.node_name:
                return
            self._update_approvals_needed()
            if data["msg_type"] == MsgBuilder.RECOVER_NODE:
                self._handle_recovery_node_msg(data, address)
            elif data["msg_type"] == MsgBuilder.RECOVERY_OK:
                self._handle_recovery_ok_msg(data)
            elif data["msg_type"] == MsgBuilder.RECOVERY_DENY:
                self._handle_recovery_deny_msg(data)
        else:
            # CASE Heartbeat
            incoming_node_name = str(data["node_name"])
            if incoming_node_name == str(self.config.node_name):
                return
            logging.debug(f"[{self.config.node_name}] Received: {data}")
            self._nodes_status[incoming_node_name] = data["status"]

    def _alive_supervisors(self):
        return [node_name for node_name in self._nodes_status.keys() if node_name.startswith("supervisor")]

    def _update_approvals_needed(self):
        supervisors_alive = len(self._alive_supervisors())
        self.approvals_needed = supervisors_alive

    def _start_up_phase(self):
        time.sleep(2)

    def run(self):
        self.sock = UDPSocket()
        self.sock.bind(('', 12345)) # UNHARDCODE PORT
        self._start_up_phase() # TODO change to cooldown

        last_check = time.time()
        check_interval = self.config.time_between_status
        logging.info(f"Checking {self.config.nodes_to_check}")
        random.shuffle(self.config.nodes_to_check)
        while not self._shutdown_flag.value:
            msg, address = self.sock.receive()
            self._handle(msg, address)
            if time.time() - last_check >= check_interval:
                self.__check_nodes()
