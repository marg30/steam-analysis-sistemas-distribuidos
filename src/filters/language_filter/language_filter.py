import langid
from langid.langid import load_model
from mom.mom_exchange import SuscriberExchange
from mom.uniform_exchange import PublisherExchange
from common.filter import Filter
import json
import math
import time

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

    def _send_end_messages(self, data, meta_data):
        msgs = self._end_messages_for_key(data, meta_data, self._to_forward_keys(data))
        for key, msg in msgs.items():
            self.output.send_message(msg, routing_key=key)
        self._log(f"Sent ENDs to: {msgs.keys()}")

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
        time.sleep(0.01)
        return True
        language, _ = langid.classify(text)
        return language == "en"
