import signal
from common.storage.meta_data_storage import MetaDataStorage
import json
from pathlib import Path
import logging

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
            meta_data.ends_received == previous_processes
            and meta_data.processed >= meta_data.to_process
        )
    
    def _end_messages_for_key(self, data, meta_data, keys):
        return {
            key: json.dumps({
                "petition_id": data["petition_id"],
                "processed_records": meta_data.to_forward.get(key, 0),
                "type": "END",
                "sequence": f"{data['sequence']}-{key}",
        }) for key in keys}
    
    def _send_end_messages(self, data, meta_data):
        msgs = self._end_messages_for_key(data, meta_data, self._to_forward_keys(data))
        self.output.send_messages(msgs)
        self._log(f"Sent ENDs to: {msgs.keys()}: {msgs}")

    def _handle_end_message(self, data):
        end_handling_key = self.end_handling_key(data)
        self.storage.update_with_end_information(end_handling_key, data["processed_records"])

        meta_data = self.storage.get_meta_data_for_petition(end_handling_key)
        previous_processes = self._previous_processes(data)
        self._log(
            f"END - {self._ends_sent} {end_handling_key} : {data} - {meta_data.to_process} - {meta_data.processed}"
        )
        if self._ready_to_send_end(meta_data, previous_processes):
            self._send_end_messages(data, meta_data)
            self._ends_sent.add(end_handling_key)
            self._log(f"Total records: {meta_data.processed}.")
            self.storage.add_to_clear(end_handling_key)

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
        petitions_to_clear = self.storage.get_petitions_to_clear()
        for petition_id in petitions_to_clear:
            self.storage.clear_petition(petition_id)
            self.storage.rm_from_clear(petition_id)
        self.storage.store()

    def run(self):
        """
        Main process loop for receiving and processing messages.
        """

        self._log("Starting filter...")
        for key in self.storage.meta_data.petitions:
            self._log(f"Metadata for petition {key}")
            self._log(self.storage.meta_data.petitions[key].dict())
        while self._run:
            with self.input_source.next() as encoded_msg:
                if encoded_msg:
                    self._log(
                        f"Received message: {encoded_msg}", level=logging.DEBUG
                    )
                    data = json.loads(encoded_msg)

                    self._log(f"Petition: {data.get('petition_id')} - Received message sequence: {data.get('sequence')}, {data.get('app_id')}, {data.get('name')}")
                    if data.get("type") == "END":
                        self._log("Received end message")
                        self._handle_end_message(data)
                    else:
                        self._process_data(data)
                        self.storage.increase_processed(self.end_handling_key(data))
                        self.storage.append_msg(data.get("petition_id", "NOPETITION"), data.get("sequence", "NOSEQUENCE"))

                    self.storage.store()
                md = self.storage.get_meta_data_for_petition(self.end_handling_key(data))
                self._log(f"Petition: {data.get('petition_id', 'NOPETITION') if encoded_msg else 'NOPETITION'} - Processed {md.processed}")
                self._log(f"Petition: {data.get('petition_id', 'NOPETITION') if encoded_msg else 'NOPETITION'} - Messages {md.messages}")
                self._log(f"Petition: {data.get('petition_id', 'NOPETITION') if encoded_msg else 'NOPETITION'} - Len(Meesages) {len(md.messages)}")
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
        self.storage.increase_to_forward(petition_id, key)
        md = self.storage.get_meta_data_for_petition(petition_id)
        self._log(f"Petition: {petition_id} - To forward: {md.to_forward}")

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
        for key, value in output.items():
            try:
                key = output_exchange.send_message(json.dumps(value), routing_key=key)
            except Exception as e:
                self._log(f"Error sending message: {e} with key {key}")
                raise e
            petition_id = self.end_handling_key(data)
            self.storage.increase_to_forward(petition_id, key)
