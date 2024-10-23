from mom.mom_exchange import SuscriberExchange
from mom.uniform_exchange import PublisherUniformExchange
from common.filter import Filter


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
            self._output_message(data, "indie_positive")

    def _process_action_games(self, data):
        data["reviews"] = list(
            filter(
                lambda x: not self._is_positive(x),
                data["reviews"],
            )
        )
        if len(data["reviews"]):
            self._log("Negative shooter review found, sending messages.")
            self._output_message(data, "shooter_negative_for_query_5")
            self._output_message(data, "shooter_negative_for_language")

    def _is_positive(self, data):
        return data["score"] > 0

