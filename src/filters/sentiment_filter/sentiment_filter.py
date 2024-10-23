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
        positive_indie_data = data.copy()
        positive_indie_data["reviews"] = list(
            filter(
                lambda x: self._is_positive(x) and self._is_indie(x),
                data["reviews"],
            )
        )
        if len(positive_indie_data["reviews"]):
            self._log("Positive indie review found, sending message.")
            self._output_message(positive_indie_data, "indie_positive")

        negative_shooter_data = data.copy()
        negative_shooter_data["reviews"] = list(
            filter(
                lambda x: not self._is_positive(x) and self._is_shooter(x),
                data["reviews"],
            )
        )
        if len(negative_shooter_data["reviews"]):
            self._log("Negative shooter review found, sending messages.")
            self._output_message(negative_shooter_data, "shooter_negative_for_query_5")
            self._output_message(negative_shooter_data, "shooter_negative_for_language")

    def _is_positive(self, data):
        return data["score"] > 0

    def _is_indie(self, data):
        return "Indie" in data["genres"]

    def _is_shooter(self, data):
        return "Action" in data["genres"]
