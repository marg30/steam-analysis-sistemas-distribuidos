from collections import defaultdict
from pathlib import Path
import heapq
import json
from mom.mom_exchange import SuscriberExchange, PublisherExchange
from base_accumulator import BaseAccumulator, MDKeys
from storage.top_storage import TopGamesStorage, Game, TopGames
from common.storage.meta_data_storage import MetaDataStorage
from common.state import ProcessState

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

    def _handle_finish(self, petition_id, sequence):
        with self._meta_data_storage.get(petition_id) as meta_data:
            if not self._check_finished(meta_data):
                return
            top = self._storage.get_top_games(petition_id)
            games = [g.dict() for g in top.games]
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
            meta_data[MDKeys.MSG_STATUS.value][sequence] = ProcessState.FINISHED


    def _update_top_games(self, petition_id, sequence, msg_dict):
        key = "games"
        actual_games = msg_dict[key]
        actual_games = [
            Game(app_id=game["app_id"], app_name=game["name"], metric=game["average_playtime"])
            for game in actual_games
        ]
        top_10 = self._storage.get_top_games(petition_id)
        if not top_10:
            top_10 = TopGames([])

        # TODO : careful with duplicated games
        new_top = heapq.nlargest(10, actual_games + top_10.games, lambda x: x.metric)
        top_10.games = new_top
        self._storage.save_top_games(petition_id, top_10, last_modified_by=sequence)


    def _rollback_repeated(self, petition_id, metadata, sequence, msg_dict, is_end):
        if is_end:
            metadata[MDKeys.ENDS_RECEIVED.value] = max(metadata.get(MDKeys.ENDS_RECEIVED.value, 0) - 1, 0)
            metadata[MDKeys.TO_PROCESS.value] = max(metadata.get(MDKeys.TO_PROCESS.value, 0) - msg_dict["processed_records"], 0)
            current_ends = metadata.get(MDKeys.UNIQUE_ENDS_RECEIVED.value, [])
            if sequence in current_ends:
                current_ends.remove(sequence)
            metadata[MDKeys.UNIQUE_ENDS_RECEIVED.value] = current_ends
        else:
            metadata[MDKeys.PROCESSED.value] = max(metadata.get(MDKeys.PROCESSED.value, 0) - 1, 0)
            top = self._storage.get_top_games(petition_id)
            if top.last_modified_by == sequence:
                top.games = top.last_top_games
                self._storage.save_top_games(petition_id, top, last_modified_by=top.previous_modified_by)


    def _handle(self, msg_dict):
        """Process a game message and update storage."""
        petition_id = str(msg_dict.pop("petition_id"))
        sequence = str(msg_dict.pop("sequence"))
        is_end = "type" in msg_dict and msg_dict["type"] == "END"
        status = self._meta_data_storage.get(petition_id).state.get("msg_status", {}).get(sequence, ProcessState.NOT_STARTED)
        if status == ProcessState.FINISHED:
            self._log(f"Skipping already finished petition {petition_id}")
            return
        if status == ProcessState.RESULTS_STORED:
            self._log(f"Message {sequence} for petition {petition_id} with results already stored")
            self._handle_finish(petition_id, sequence)
            return

        with self._meta_data_storage.get(petition_id) as meta_data:
            if status == ProcessState.METADATA_STORED:
                self._log(f"Message {sequence} for petition {petition_id} with metadata already stored")
                self._rollback_repeated(petition_id, meta_data, sequence, msg_dict, is_end)
            if is_end:
                meta_data[MDKeys.ENDS_RECEIVED.value] = meta_data.get(MDKeys.ENDS_RECEIVED.value, 0) + 1
                meta_data[MDKeys.TO_PROCESS.value] = meta_data.get(MDKeys.TO_PROCESS.value, 0) + msg_dict["processed_records"]
                meta_data[MDKeys.UNIQUE_ENDS_RECEIVED.value] = meta_data.get(MDKeys.UNIQUE_ENDS_RECEIVED.value, []) + [sequence]
            else:
                meta_data[MDKeys.PROCESSED.value] = meta_data.get(MDKeys.PROCESSED.value, 0) + 1
            meta_data[MDKeys.MSG_STATUS.value] = meta_data.get(MDKeys.MSG_STATUS.value, {})
            meta_data[MDKeys.MSG_STATUS.value][sequence] = ProcessState.METADATA_STORED

        if not is_end:
            self._update_top_games(petition_id, sequence, msg_dict)
            with self._meta_data_storage.get(petition_id) as meta_data:
                meta_data[MDKeys.MSG_STATUS.value][sequence] = ProcessState.RESULTS_STORED

        self._handle_finish(petition_id, sequence)
