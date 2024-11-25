from collections import defaultdict
import heapq
import json
from mom.mom_exchange import SuscriberExchange, PublisherExchange
from base_accumulator import BaseAccumulator

class TopReviewsAccumulator(BaseAccumulator):
    name = "Query2Accumulator"
    output_type = "query_2_pre_result"
    top10_games = defaultdict(list)

    def _init_communication(self, node_id, post_amount):
        self.input_source = SuscriberExchange(
            "output_year",
            routing_keys=[f"year.{node_id}"],
            queue_name=f"{self.name}_{node_id}",
        )
        self.output_queue = PublisherExchange(
            "query_2_input",
            sharding_fn=lambda x: str((int(json.loads(x)["petition_id"]) % post_amount) + 1),
        )

    def _handle_finish(self, petition_id):
        finished = self._check_finished(petition_id)
        if not finished:
            return
        data = {
            "petition_id": petition_id,
            "type": self.output_type,
            "data": self.top10_games[petition_id],
            "sequence": f"{self.node_id}-1",
        }
        self.output_queue.send_message(json.dumps(data))
        msg = json.dumps({
            "petition_id": petition_id,
            "processed_records": 1,
            "type": "END",
            "sequence": f"{self.node_id}-2",
        })
        self.output_queue.send_message(msg)
        self._log(f"Finished processing petition {petition_id}")
        self._storage.empty_key(petition_id)
        self._meta_data_storage.clear_petition(petition_id)
        self.top10_games.pop(petition_id)


    def _handle(self, msg_dict):
        """Process a game message and update storage."""
        petition_id = str(msg_dict.pop("petition_id"))
        if "type" in msg_dict and msg_dict["type"] == "END":
            self._log(f"Received end message: {msg_dict}")
            self._handle_end(petition_id, msg_dict["processed_records"])
            return
        key = "games"
        actual_games = msg_dict[key]
        top_10 = self.top10_games[petition_id]
        # TODO : careful with duplicated games
        self.top10_games[petition_id] = heapq.nlargest(10, actual_games + top_10, lambda x: x["average_playtime"])
        self._meta_data_storage.increase_processed(petition_id)
