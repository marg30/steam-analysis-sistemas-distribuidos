import langid
from mom.mom_exchange import SuscriberExchange
from mom.uniform_exchange import PublisherUniformExchange
from common.filter import Filter


class LanguageFilter(Filter):
    filter_name = "LanguageFilter"

    def _init_communication(self, config):
        self.input_source = SuscriberExchange(
            "output_sentiment",
            routing_keys=[f"shooter_negative_for_language.{config.node_id}"],
            queue_name=f"{self.filter_name}_{config.node_id}",
        )
        self.output = PublisherUniformExchange(
            "output_language", {"language": config.consumers}
        )

    def _process_data(self, data):
        data["reviews"] = list(
            filter(
                lambda x: self._is_english_lang(x["review_text"]),
                data["reviews"],
            )
        )
        if len(data["reviews"]):
            self._output_message(data, "language")

    def _is_english_lang(self, text):
        language, _ = langid.classify(text)
        return language == "en"
