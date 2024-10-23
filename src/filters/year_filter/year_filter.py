from mom.mom_exchange import SuscriberExchange
from mom.uniform_exchange import PublisherUniformExchange
from common.filter import Filter


class YearFilter(Filter):
    filter_name = "YearFilter"

    def _init_communication(self, config):
        self.input_source = SuscriberExchange(
            "output_genre",
            routing_keys=[f"indie.{config.node_id}"],
            queue_name=f"{self.filter_name}_{config.node_id}",
        )
        self.output = PublisherUniformExchange(
            "output_year", {"year": config.consumers}
        )

    def _process_data(self, data):
        data["games"] = list(
            filter(
                lambda x: self._is_from_10s_decade(x["release_date"]),
                data["games"],
            )
        )
        if len(data["games"]):
            data["type"] = "10s_decade_games"
            self._output_message(data, "year")

    def _is_from_10s_decade(self, release_data):
        try:
            aux = release_data.split(",")
            if len(aux) == 2:
                year = int(aux[-1])
            else:
                year = int(aux[0].split(" ")[-1])
            return 2010 <= year <= 2019
        except Exception as e:
            self._log(f"Error parsing release date: {e}, {release_data}")
            return False
