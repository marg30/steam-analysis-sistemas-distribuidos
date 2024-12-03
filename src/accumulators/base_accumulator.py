from enum import Enum
import json
import signal
import logging
from collections import defaultdict
from pathlib import Path
from storage.game_storage import GameStorage
from common.storage.meta_data_storage import MetaDataStorage

class ProcessState(int, Enum):
    """Enum to represent the state of a petition."""
    NOT_STARTED = 0
    METADATA_STORED = 1
    RESULTS_STORED = 2
    FINISHED = 3

    def __eq__(self, other):
        if isinstance(other, int):
            return self.value == other
        if not isinstance(other, ProcessState):
            return False
        return self.value == other.value

class MDKeys(str, Enum):
    """Enum to represent the keys in the metadata dictionary."""
    PROCESSED = "processed"
    TO_PROCESS = "to_process"
    ENDS_RECEIVED = "ends_received"
    UNIQUE_ENDS_RECEIVED = "unique_ends_received"
    TO_FORWARD = "to_forward"
    MSG_STATUS = "msg_status"

class BaseAccumulator:

    def __init__(
            self,
            node_id: int,
            pre_amount: int,
            post_amount: int,
    ):
        self._init_communication(node_id, post_amount)
        self.node_id = node_id
        self._run = True
        self._pre_amount = pre_amount
        self._init_storage()
        signal.signal(signal.SIGTERM, self.__handle_sigterm)

    def _init_storage(self):
        self._storage = GameStorage(Path("/data"))
        self._meta_data_storage = MetaDataStorage()

    def _init_communication(self, node_id, pre_amount, post_amount):
        raise NotImplementedError

    def _get_value_to_add(self, data):
        raise NotImplementedError

    def _log(self, msg, level=logging.INFO):
        logging.log(level, f"[{self.name}] {msg}")

    def __handle_sigterm(self, signum, frame):
        """Handle the SIGTERM signal to gracefully shutdown."""
        self.input_source.close()
        self.output_queue.close()
        self._run = False

    def _check_finished(self, meta_data):
        if meta_data.get("ends_received", 0) < self._pre_amount:
            return False
        logging.info(f"------------Ends received: {meta_data.get('unique_ends_received', [])}")
        return len(set(meta_data.get("unique_ends_received", []))) == self._pre_amount
        return meta_data["processed"] >= meta_data["to_process"]


    def _handle_finish(self, petition_id, sequence):
        with self._meta_data_storage.get(petition_id) as meta_data:
            if not self._check_finished(meta_data):
                return

            games = self._storage.get_games(petition_id)
            sequence = 1
            for game in games:
                data = {
                    "petition_id": petition_id,
                    "type": self.output_type,
                    "data": {"app_id": game.app_id, "app_name": game.app_name, "metric": game.metric},
                    "sequence": f"{self.node_id}-{sequence}",
                }
                key = self.output_queue.send_message(json.dumps(data))
                meta_data["to_forward"] = meta_data.get("to_forward", {})
                meta_data["to_forward"][key] = meta_data.get("to_forward", {}).get(key, 0)
                sequence += 1
            msg = json.dumps({
                "petition_id": petition_id,
                "processed_records": meta_data["to_forward"].get(key, 0),
                "type": "END",
                "sequence": f"{self.node_id}-{sequence}",
            })
            self.output_queue.send_message(msg)
            logging.info("Finished processing petition %s", petition_id)
            self._storage.empty_key(petition_id)
            meta_data[MDKeys.MSG_STATUS.value][sequence] = ProcessState.FINISHED

    def _group_increments(self, data):
        grouped_games = defaultdict(int)
        for game_data in data:
            app_id = game_data["app_id"]
            app_name = game_data["name"]
            value_to_add = self._get_value_to_add(game_data)
            grouped_games[(app_id, app_name)] += value_to_add
        return grouped_games

    def _increase_metrics(self, petition_id, sequence, data):
        grouped_games = self._group_increments(data)
        for (app_id, app_name), value in grouped_games.items():
            self._storage.increment_game_metric(
                {"petition_id": petition_id, "app_id": app_id, "app_name": app_name},
                value_to_add=value,
                last_modified_by=sequence,
            )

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
            key = "reviews" if "reviews" in msg_dict else "games"
            for (app_id, _), value in self._group_increments(msg_dict[key]).items():
                game = self._storage.get_game({"petition_id": petition_id, "app_id": app_id})
                if game is not None and game.last_modified_by == sequence:
                    game.metric -= value
                    self._storage.save_game(
                        {'petition_id': petition_id, 'app_id': app_id},
                        game,
                        last_modified_by=game.previous_modified_by
                    )


    def _handle(self, msg_dict):
        """Process a game message and update storage."""
        petition_id = str(msg_dict.pop("petition_id"))
        sequence = str(msg_dict.pop("sequence"))
        is_end = "type" in msg_dict and msg_dict["type"] == "END"
        msg_status = self._meta_data_storage.get(petition_id).state.get("msg_status", {}).get(sequence, ProcessState.NOT_STARTED)
        if msg_status == ProcessState.FINISHED:
            logging.info(f"Message {sequence} for petition {petition_id} already processed")
            return
        if msg_status == ProcessState.RESULTS_STORED:
            logging.info(f"Message {sequence} for petition {petition_id} with results already stored")
            self._handle_finish(petition_id, sequence)
            return

        with self._meta_data_storage.get(petition_id) as meta_data:
            if msg_status == ProcessState.METADATA_STORED:
                logging.info(f"Message {sequence} for petition {petition_id} with metadata already stored")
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
            key = "reviews" if "reviews" in msg_dict else "games"
            self._increase_metrics(petition_id, sequence, msg_dict[key])
            with self._meta_data_storage.get(petition_id) as meta_data:
                meta_data[MDKeys.MSG_STATUS.value][sequence] = ProcessState.RESULTS_STORED

        self._handle_finish(petition_id, sequence)

    def stop(self):
        self.__handle_sigterm(None, None)

    def run(self):
        """Start processing messages from the input queue."""
        logging.info("Starting Top Reviews Accumulator...")
        while self._run:
            try:
                with self.input_source.next() as msg:
                    if msg is None:
                        break
                    try:
                        msg_dict = json.loads(msg)
                        self._log(f"Received message: {msg_dict}", logging.DEBUG)
                        self._handle(msg_dict)
                    except Exception as e:
                        logging.error("Error parsing input message: %s, %s", e, msg, exc_info=True)
            except OSError as e:
                break
            except Exception as e:
                logging.error(f"[Error] {e}")
                continue
        logging.info(f"{self.name} stopped.")