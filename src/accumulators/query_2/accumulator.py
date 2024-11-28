from collections import defaultdict
from pathlib import Path
import heapq
import json
from mom.mom_exchange import SuscriberExchange, PublisherExchange
from base_accumulator import BaseAccumulator
from storage.top_storage import TopGamesStorage, Game, TopGames
from common.storage.meta_data_storage import MetaDataStorage

class TopReviewsAccumulator(BaseAccumulator):
    name = "Query2Accumulator"
    output_type = "query_2_pre_result"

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

    def _init_storage(self):
        self._storage = TopGamesStorage(Path("/data"))
        self._meta_data_storage = MetaDataStorage(Path("/meta_data"))

    def _handle_finish(self, petition_id):
        finished = self._check_finished(petition_id)
        if not finished:
            return
        top = self._storage.get_top_games(petition_id)
        games = [g.dict() for g in top.games]
        self._log(f"Sending top 10 games for petition {petition_id}")
        self._log(f"Top 10 games: {games}")
        data = {
            "petition_id": petition_id,
            "type": self.output_type,
            "data": games,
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


    def _handle(self, msg_dict):
        """Process a game message and update storage."""
        petition_id = str(msg_dict.pop("petition_id"))
        if "type" in msg_dict and msg_dict["type"] == "END":
            self._log(f"Received end message: {msg_dict}")
            self._handle_end(petition_id, msg_dict["processed_records"])
            return
        key = "games"
        actual_games = msg_dict[key]
        actual_games = [
            Game(app_id=game["app_id"], app_name=game["name"], metric=game["average_playtime"])
            for game in actual_games
        ]
        top_10 = self._storage.get_top_games(petition_id)
        if not top_10:
            top_10 = TopGames([])
        self._log(f"Received {len(actual_games)} games for petition {petition_id}")
        self._log(f"Actual top 10: {top_10.games}")

        # TODO : careful with duplicated games
        new_top = heapq.nlargest(10, actual_games + top_10.games, lambda x: x.metric)
        top_10.games = new_top
        self._storage.save_top_games(petition_id, top_10, last_modified_by=msg_dict["sequence"])
        self._log(f"New top 10: {top_10.games}")
        self._meta_data_storage.increase_processed(petition_id)
