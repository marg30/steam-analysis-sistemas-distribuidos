from enum import Enum
import signal
from common.storage.meta_data_storage import MetaDataStorage
import json
from pathlib import Path
import logging

class MDKeys(Enum):
    processed="processed"
    to_process="to_process"
    ends_received="ends_received"
    to_forward="to_forward"
    ends_sent="ends_sent"

class Filter:
    def __init__(
        self,
        config,
        pre_amount: int,
    ):
        super().__init__()
        signal.signal(signal.SIGTERM, self.__handle_sigterm)
        self.node_id = config.node_id
        self._run = True
        self.input_source = None
        self.output = None
        self._init_communication(config)

        # END handle related variables
        self._previous_processes_amount = pre_amount
        self.storage = MetaDataStorage(Path("/meta_data"))
        self._ends_sent = set()

    def _clean(self, data):
        end_handling_key = self.end_handling_key(data)
        self.storage.clear_petition(end_handling_key)

    def _init_communication(self, config):
        raise NotImplementedError(
            "This method should be implemented by subclasses"
        )

    def _process_data(self, serialized_data):
        raise NotImplementedError(
            "This method should be implemented by subclasses"
        )

    def end_handling_key(self, data):
        return str(data["petition_id"])

    def _to_forward_keys(self, data):
        return self.output._routing_keys()
    
    def _previous_processes(self, data):
        return self._previous_processes_amount
    
    def _ready_to_send_end(self, meta_data, previous_processes):
        return (
            meta_data['ends_received'] == previous_processes
            and meta_data['processed'] >= meta_data['to_process']
        )
    
    def _end_messages_for_key(self, data, meta_data, keys):
        return {
            key: json.dumps({
                "petition_id": data["petition_id"],
                "processed_records": meta_data['to_forward'].get(key, 0),
                "type": "END",
                "sequence": f"{data['sequence']}-{key}",
        }) for key in keys}
    
    def _send_end_messages(self, data, meta_data):
        msgs = self._end_messages_for_key(data, meta_data, self._to_forward_keys(data))
        self.output.send_messages(msgs)
        self._log(f"Sent ENDs to: {msgs.keys()}: {msgs}")

    def _handle_end_message(self, data: dict, state: dict):
        end_handling_key = self.end_handling_key(data)
        sequence = str(data["sequence"])
        state["to_process"] = state.get("to_process", 0) + data["processed_records"]
        state["ends_received"] = state.get("ends_received", 0) + 1
        state["unique_ends_received"] = state.get("unique_ends_received", []) + [sequence]

        previous_processes = self._previous_processes(data)
        self._log(
            f"END - {self._ends_sent} {end_handling_key} : {data} - {state['to_process']} - {state['processed']}"
        )
        if self._ready_to_send_end(state, previous_processes):
            self._send_end_messages(data, state)
            self._ends_sent.add(end_handling_key)
            self._log(f"Total records: {state['processed']}.")

    def __handle_sigterm(self, signum, frame):
        self._run = False
        if self.input_source:
            self.input_source.stop()

    def close(self):
        if self.input_source:
            self.input_source.close()
        if self.output:
            self.output.close()

    def _log(self, message, level=logging.INFO):
        logging.log(level, f"[{self.filter_name}] {message}")

    def _clear_finished_petitions(self):
        self.storage.clear()

    def run(self):
        """
        Main process loop for receiving and processing messages.
        """

        self._log("Starting filter...")
        while self._run:
            with self.input_source.next() as encoded_msg:
                if encoded_msg:
                    self._log(
                        f"Received message: {encoded_msg}", level=logging.DEBUG
                    )
                    data = json.loads(encoded_msg)
                    with self.storage.get(self.end_handling_key(data)) as state:
                        if data.get("type") == "END":
                            self._log("Received end message")
                            self._handle_end_message(data, state)
                        else:
                            self._process_data(data)
                            self._log(f"STATE:: {state}")
                            state["processed"] = state.get("processed", 0) + 1

            self._clear_finished_petitions()
        self._log("Filter terminated.")
        self.close()

    def _output_message(self, data, topic):
        try:
            if isinstance(data, dict):
                output_data = json.dumps(data)
            else:
                output_data = json.dumps(data.__dict__)
            self._log(f"Sending message: {output_data}", level=logging.DEBUG)
            key = self.output.send_message(output_data, topic)
        except Exception as e:
            self._log(f"Error sending message: {e}")
            raise e
        petition_id = self.end_handling_key(data)
        with self.storage.get(petition_id) as state:
            state["to_forward"] = state.get("to_forward", {})
            state["to_forward"][key] = state["to_forward"].get(key, 0) + 1

    def _sharding_fn(self, data, base_topic):
        key = str((hash(data)%self.consumers[base_topic])+1)
        return f"{base_topic}.{key}"

    def _output_for_accumulator(self, data, base_topic, elements_key, output_exchange=None):
        if output_exchange is None:
            output_exchange = self.output
        output = {}
        for msg in data[elements_key]:
            key = self._sharding_fn(msg["name"], base_topic)
            if key not in output:
                output[key] = {
                    "petition_id": data["petition_id"],
                    elements_key: [],
                    "type": base_topic,
                    "sequence": data["sequence"],
                }
            output[key][elements_key].append(msg)
        forwarded = []
        for key, value in output.items():
            try:
                key = output_exchange.send_message(json.dumps(value), routing_key=key)
                forwarded.append(key)
            except Exception as e:
                self._log(f"Error sending message: {e} with key {key}")
                raise e
        with self.storage.get(self.end_handling_key(data)) as state:
            state["to_forward"] = state.get("to_forward", {})
            for key in forwarded:
                state["to_forward"][key] = state["to_forward"].get(key, 0) + 1
