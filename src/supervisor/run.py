"""Supervisor module"""
import logging
import random
import subprocess
import threading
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
        self.supervisors = {}
        self.approvals_needed = 0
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
                if time.time() - self.recoveries_in_progress_from_others[node_name] > self.config.consensus_timeout:
                    del self.recoveries_in_progress_from_others[node_name]
            if node_name in self.supervisors:
                self.supervisors[node_name]["status"] = "dead"
                self._update_approvals_needed()
                if self.approvals_needed == 0:
                    for supervisor_id in self.supervisors.keys():
                        self.__recover_command(supervisor_id)
                        self._nodes_status[supervisor_id] = time.time()
                    return
            self.__send_recovery_request(node_name)

    def __send_recovery_request(self, node_name):
        timestamp = time.time()
        logging.info(f"[{self.config.node_name}] Initiating recovery for: {node_name} at {timestamp}")
        if node_name not in self.current_recoveries:
            self.current_recoveries[node_name] = {
                "timestamp": timestamp,
                "event": threading.Event(),
                "approvals": 0,
                "attempts": 0,
                "thread": None
            }
        recovery = self.current_recoveries[node_name]
        recovery["timestamp"] = timestamp
        recovery["attempts"] += 1

        try:
            for supervisor_id, supervisor in self.supervisors.items():
                if supervisor_id == self.config.node_name:
                    continue
                self.sock.send(
                    MsgBuilder.recover_node(self.config.node_name, node_name, timestamp),
                    supervisor["address"]
                )
        except PermissionError as e:
            logging.error(f"Broadcast failed due to permission error: {e}")
            del self.current_recoveries[node_name]
            return
        except Exception as e:
            logging.error(f"Unexpected error: {e}")
            del self.current_recoveries[node_name]
            return

        thread = threading.Thread(target=self.__recover_node, args=(node_name, recovery["event"], recovery["attempts"]))
        recovery["thread"] = thread
        thread.start()

    def __recover_command(self, node_name):
        result = subprocess.run(['docker', 'start', node_name], check=False, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        logging.info('Command executed. Result={}. Output={}. Error={}'.format(result.returncode, result.stdout, result.stderr))

    def __recover_node(self, node_name, event, attempts):
        event_set = event.wait(self.config.consensus_timeout)
        if event_set or attempts > self.MAX_RECOVERY_ATTEMPTS:
            if not event_set:
                logging.warning(f"[{self.config.node_name}] Skipping consensus after {attempts} attempts for {node_name}")
            self.__recover_command(node_name)
        else:
            logging.info(f"[{self.config.node_name}] Consensus not reached for recovering {node_name}, attempt {attempts}")

    def _handle_recovery_node_msg(self, data, address):
        logging.info(f"[{self.config.node_name}] Received RECOVER_NODE: {data}")
        target_node = data["node_to_recover"]
        if target_node in self.current_recoveries:
            self._handle_recovery_request(data, address, target_node)
        else:
            self.sock.send(MsgBuilder.recovery_ok(self.config.node_name, target_node), address)
            self._nodes_status[target_node] = time.time()
            self.recoveries_in_progress_from_others[target_node] = time.time()

    def _handle_recovery_request(self, data, address, target_node):
        incoming_timestamp = data["timestamp"]
        recovery = self.current_recoveries[target_node]
        if incoming_timestamp < recovery["timestamp"]:
            logging.info(f"[{self.config.node_name}] Cancelling local recovery for {target_node} in favor of earlier request.")
            recovery["event"].clear()
            if recovery["thread"]:
                recovery["thread"].join()
            del self.current_recoveries[target_node]
            self.sock.send(MsgBuilder.recovery_ok(self.config.node_name, target_node), address)
            self._nodes_status[target_node] = time.time()
            self.recoveries_in_progress_from_others[target_node] = time.time()
        else:
            logging.info(f"[{self.config.node_name}] Ignoring RECOVER_NODE for {target_node} from {data['node_id']} with later timestamp.")
    
    def _handle_recovery_ok_msg(self, data):
        logging.info(f"[{self.config.node_name}] Received RECOVERY_OK: {data}")
        target_node = data["node_to_recover"]
        if target_node in self.current_recoveries:
            recovery = self.current_recoveries[target_node]
            recovery["approvals"] += 1
            logging.info(f"[{self.config.node_name}] Approvals for {target_node}: {recovery['approvals']}/{self.approvals_needed}")
            if recovery["approvals"] >= self.approvals_needed:
                recovery["event"].set()
                logging.info(f"[{self.config.node_name}] Consensus reached for recovering {target_node}")
                self._nodes_status[target_node] = time.time()
                if recovery["thread"]:
                    recovery["thread"].join()                    
                del self.current_recoveries[target_node]
    
    def _handle_announce(self, data, address):
        logging.info(f"[{self.config.node_name}] Received ANNOUNCE: {data}")
        incoming_node_id = str(data["node_id"])
        if incoming_node_id == str(self.config.node_name):
            return
        if incoming_node_id not in self.supervisors or self.supervisors[incoming_node_id]["status"] == "dead":
            self.supervisors[incoming_node_id] = { "status": "alive", "address": address }
            self.sock.send(
                MsgBuilder.announce(self.config.node_name),
                address
            )
            self._update_approvals_needed()

    def _handle(self, data, address):
        if "msg_type" in data:
            if data["msg_type"] == MsgBuilder.RECOVER_NODE:
                self._handle_recovery_node_msg(data, address)
            elif data["msg_type"] == MsgBuilder.RECOVERY_OK:
                self._handle_recovery_ok_msg(data)
            elif data["msg_type"] == MsgBuilder.ANNOUNCE:
                self._handle_announce(data, address)
        else:
            incoming_node_name = str(data["node_name"])
            if incoming_node_name == str(self.config.node_name):
                return
            logging.debug(f"[{self.config.node_name}] Received: {data}")
            self._nodes_status[incoming_node_name] = data["status"]

    def _announce_to_supervisors(self):
        self.sock.send_broadcast(
            MsgBuilder.announce(self.config.node_name),
            12345
        )

    def _update_approvals_needed(self):
        supervisors_alived = len([s for s in self.supervisors.values() if s["status"] == "alive"])
        self.approvals_needed = (supervisors_alived // 2 + 1) if supervisors_alived > 0 else 0

    def _start_up_phase(self):
        start_time = time.time()
        startup_period = self.config.announce_interval
        logging.info(f"[{self.config.node_name}] Entering start-up phase.")
        self._announce_to_supervisors()
        while time.time() - start_time < startup_period:
            try:
                msg, address = self.sock.receive()
                self._handle(msg, address)
            except TimeoutError:
                continue

        logging.info(f"[{self.config.node_name}] Start-up phase completed.")

    def run(self):
        self.sock = UDPSocket()
        self.sock.bind(('', 12345)) # UNHARDCODE PORT
        self._start_up_phase()

        last_check = time.time()
        check_interval = self.config.time_between_status
        logging.info(f"Checking {self.config.nodes_to_check}")
        while not self._shutdown_flag.value:
            msg, address = self.sock.receive()
            self._handle(msg, address)
            if time.time() - last_check >= check_interval:
                if int(last_check%10) < 2:
                    self.config.nodes_to_check = random.shuffle(self.config.nodes_to_check)
                self.__check_nodes()
