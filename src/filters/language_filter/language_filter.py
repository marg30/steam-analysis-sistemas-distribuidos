import langid
from langid.langid import load_model
from mom.mom_exchange import SuscriberExchange
from mom.uniform_exchange import PublisherExchange
from common.filter import Filter
import json
import math

class LanguageFilter(Filter):
    filter_name = "LanguageFilter"
    def __init__(self, *args):
        super().__init__(*args)
        load_model()

    def _init_communication(self, config):
        self.input_source = SuscriberExchange(
            "output_sentiment",
            routing_keys=[f"shooter_negative_for_language.{config.node_id}"],
            queue_name=f"{self.filter_name}_{config.node_id}",
        )
        self.output = PublisherExchange(
            exchange_name="output_language"
        )
        self.consumers = {"language": config.consumers}

    def _handle_end_message(self, data):
        end_handling_key = self.end_handling_key(data)
        self._ends_received[end_handling_key] += 1

        # Update to process amount
        if self._to_process[end_handling_key] == math.inf:
            self._to_process[end_handling_key] = 0
        self._to_process[end_handling_key] += data["processed_records"]

        previous_processes = self._previous_processes_amount
        self._log(f"END - {self._ends_sent} {end_handling_key} : {data} - {self._to_process[end_handling_key]} - {self._processed[end_handling_key]}")
        if (
            end_handling_key not in self._ends_sent
            and self._ends_received[end_handling_key] == previous_processes
            and self._to_process[end_handling_key] == self._processed[end_handling_key]
        ):
            msgs = {key: json.dumps({
                "petition_id": data["petition_id"],
                "processed_records": self._to_forward[data["petition_id"]].get(key, 0),
                "type": "END"
            }) for key in self._to_forward_keys(data)}
            for key, msg in msgs.items():
                self.output.send_message(msg, routing_key=key)
            self._log(f"Sent ENDs to: {msgs.keys()}")
            self._ends_sent.add(end_handling_key)
            self._log(f"Total records: {self._processed[end_handling_key]}.")

    def _to_forward_keys(self, data):
        keys = []
        for topic, amount in self.consumers.items():
            keys.extend([f"{topic}.{str(i)}" for i in range(1, amount+1)])
        return keys

    def _process_data(self, data):
        data["reviews"] = list(
            filter(
                lambda x: self._is_english_lang(x["review_text"]),
                data["reviews"],
            )
        )
        if len(data["reviews"]):
            self._output_for_accumulator(data, "language", "reviews")

    def _is_english_lang(self, text):
        language, _ = langid.classify(text)
        return language == "en"
