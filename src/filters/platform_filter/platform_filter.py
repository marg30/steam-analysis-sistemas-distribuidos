from collections import defaultdict
from mom.mom_exchange import SuscriberExchange
from mom.uniform_exchange import PublisherUniformExchange
from common.filter import Filter


class PlatformFilter(Filter):
    filter_name = "PlatformFilter"

    def _init_communication(self, config):
        self.input_source = SuscriberExchange(
            "platform_filter",
            routing_keys=[f"games.{config.node_id}"],
            queue_name=f"{self.filter_name}_{config.node_id}",
        )
        self.output = PublisherUniformExchange(
            "output_platform", {"platform": config.consumers}
        )

    def _process_data(self, data):
        # TODO: this may accumulate in local storage
        # and then maybe send only one message?
        result = defaultdict(int)
        for platforms in data["games"]:
            for key, value in platforms.items():
                result[key] += 1 if value == "True" else 0
        result["petition_id"] = data["petition_id"]
        result["sequence"] = data["sequence"]
        self._output_message(result, "language")
