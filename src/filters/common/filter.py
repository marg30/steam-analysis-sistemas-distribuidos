import signal
from collections import defaultdict
import json
import logging
import math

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
        self._processed = defaultdict(int)
        self._previous_processes_amount = pre_amount
        self._to_process = defaultdict(lambda: math.inf)
        self._to_forward = defaultdict(dict)
        self._ends_received = defaultdict(int)
        self._ends_sent = set()

    def _clean(self, data):
        end_handling_key = self.end_handling_key(data)
        self._processed.pop(end_handling_key)
        self._to_process.pop(end_handling_key)
        self._to_forward.pop(data["petition_id"])
        self._ends_received.pop(end_handling_key)

    def _init_communication(self, config):
        raise NotImplementedError(
            "This method should be implemented by subclasses"
        )

    def _process_data(self, serialized_data):
        raise NotImplementedError(
            "This method should be implemented by subclasses"
        )

    def end_handling_key(self, data):
        return data["petition_id"]

    def _to_forward_keys(self, data):
        return self.output._routing_keys()

    def _handle_end_message(self, data):
        end_handling_key = self.end_handling_key(data)
        self._ends_received[end_handling_key] += 1

        # Update to process amount
        if self._to_process[end_handling_key] == math.inf:
            self._to_process[end_handling_key] = 0
        self._to_process[end_handling_key] += data["processed_records"]

        previous_processes = (
            1 if "check_year" in data else self._previous_processes_amount
        )
        self._log(
            f"END - {self._ends_sent} {end_handling_key} : {data} - {self._to_process[end_handling_key]} - {self._processed[end_handling_key]}"
        )
        if (
            self._ends_received[end_handling_key] == previous_processes
            and self._to_process[end_handling_key]
            == self._processed[end_handling_key]
        ):
            msgs = {
                key: json.dumps(
                    {
                        "petition_id": data["petition_id"],
                        "processed_records": self._to_forward[
                            data["petition_id"]
                        ].get(key, 0),
                        "type": "END",
                    }
                )
                for key in self._to_forward_keys(data)
            }
            self._log(f"Sent ENDs to: {msgs.keys()}")
            self._log(f"Total records: {self._processed[end_handling_key]}.")
            self.output.send_messages(msgs)
            self._clean(data)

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

    def start(self):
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
                    if data.get("type") == "END":
                        self._log("Received end message")
                        self._handle_end_message(data)
                    else:
                        self._processed[self.end_handling_key(data)] += 1
                        self._process_data(data)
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
        petition_id = data["petition_id"]
        processed = self._to_forward[petition_id].get(key, 0) + 1
        self._to_forward[petition_id][key] = processed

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
                output[key] = {"petition_id": data["petition_id"], elements_key: [], "type": base_topic}
            output[key][elements_key].append(msg)
        for key, value in output.items():
            try:
                key = output_exchange.send_message(json.dumps(value), routing_key=key)
            except Exception as e:
                self._log(f"Error sending message: {e} with key {key}")
                raise e
            petition_id = data["petition_id"]
            processed = self._to_forward[petition_id].get(key, 0) + 1
            self._to_forward[petition_id][key] = processed
