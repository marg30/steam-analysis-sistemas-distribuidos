from mom.mom_exchange import SuscriberExchange
from mom.uniform_exchange import PublisherUniformExchange, PublisherExchange
from common.filter import Filter
import math
import json

class SentimentFilter(Filter):
    filter_name = "SentimentFilter"

    def _init_communication(self, config):
        self.input_source = SuscriberExchange(
            "output_genre",
            routing_keys=[f"indie_shooter.{config.node_id}"],
            queue_name=f"{self.filter_name}_{config.node_id}",
        )
        self.output = PublisherUniformExchange(
            "output_sentiment",
            {
                "indie_positive": config.indie_positive_consumers,
                "shooter_negative_for_query_5": config.shooter_negative_for_query_5_consumers,
                "shooter_negative_for_language": config.shooter_negative_for_language_consumers,
            },
        )
        self.output_non_uniform = PublisherExchange(
            "output_sentiment_non_uniform",
        )
        self.consumers = {
            "indie_positive": config.indie_positive_consumers,
            "shooter_negative_for_query_5": config.shooter_negative_for_query_5_consumers,
        }

    def _to_forward_keys(self, data):
        keys = []
        for topic, amount in self.consumers.items():
            keys.extend([f"{topic}.{str(i)}" for i in range(1, amount+1)])
        return keys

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
            }) for key in self.output._routing_keys()}
            self.output.send_messages(msgs)
            self._log(f"Sent ENDs to: {msgs.keys()}")
            msgs = {key: json.dumps({
                "petition_id": data["petition_id"],
                "processed_records": self._to_forward[data["petition_id"]].get(key, 0),
                "type": "END"
            }) for key in self._to_forward_keys(data)}
            for key, msg in msgs.items():
                self.output_non_uniform.send_message(msg, routing_key=key)
            self._log(f"Sent ENDs to: {msgs.keys()}")
            self._ends_sent.add(end_handling_key)
            self._log(f"Total records: {self._processed[end_handling_key]}.")

    def _process_data(self, data):
        if data["type"] == 'action_games':
            self._process_action_games(data)
        else:
            self._process_indie_games(data)

    def _process_indie_games(self, data):
        data["reviews"] = list(
            filter(
                lambda x: self._is_positive(x),
                data["reviews"],
            )
        )
        if len(data["reviews"]):
            self._log("Positive indie review found, sending message.")
            self._output_for_accumulator(data, "indie_positive", "reviews", self.output_non_uniform)

    def _process_action_games(self, data):
        data["reviews"] = list(
            filter(
                lambda x: not self._is_positive(x),
                data["reviews"],
            )
        )
        if len(data["reviews"]):
            self._log("Negative shooter review found, sending messages.")
            self._output_for_accumulator(data, "shooter_negative_for_query_5", "reviews", self.output_non_uniform)
            self._output_message(data, "shooter_negative_for_language")

    def _is_positive(self, data):
        return data["score"] > 0

