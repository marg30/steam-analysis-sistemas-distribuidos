from mom.mom_exchange import SuscriberExchange
from mom.uniform_exchange import PublisherExchange
from common.filter import Filter
import json
import math


class YearFilter(Filter):
    filter_name = "YearFilter"

    def _init_communication(self, config):
        self.input_source = SuscriberExchange(
            "output_genre",
            routing_keys=[f"indie.{config.node_id}"],
            queue_name=f"{self.filter_name}_{config.node_id}",
        )
        self.output = PublisherExchange(
            exchange_name="output_year",
        )
        self.consumers = {
            "year": config.consumers,
        }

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
        data["games"] = list(
            filter(
                lambda x: self._is_from_10s_decade(x["release_date"]),
                data["games"],
            )
        )
        if len(data["games"]):
            data["type"] = "10s_decade_games"
            self._output_for_accumulator(data, 'year', 'games')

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
