import json
from enum import Enum
import signal
import logging
from collections import defaultdict
from pathlib import Path
from mom.mom_queue import MOMQueue
from storage.games import GameStorage, Game
from common.state import ProcessState
from common.storage.meta_data_storage import MetaDataStorage

QUERY_NAME = "Query4 - Negative Shooters in English"

class MDKeys(str, Enum):
    PROCESSED = "processed"
    TO_PROCESS = "to_process"
    ENDS_RECEIVED = "ends_received"
    UNIQUE_ENDS_RECEIVED = "unique_ends_received"
    TO_FORWARD = "to_forward"
    MSG_STATUS = "msg_status"

class EnglishNegativeReviewsAccumulator:

    def __init__(
        self,
        input_queue: MOMQueue,
        output_queue: MOMQueue,
        target_amount: float,
        pre_amount: int,
    ):
        self.input_queue = input_queue
        self.output_queue = output_queue
        self.target_amount = target_amount
        self._pre_amount = pre_amount
        self._run = True
        self._storage = GameStorage(Path("/data"))
        self._storage = GameStorage(Path("/data"))
        self._meta_data_storage = MetaDataStorage(Path("/meta_data"))
        signal.signal(signal.SIGTERM, self.__handle_sigterm)

    def _count_by_game_id(self, reviews):
        game_reviews = defaultdict(int)
        for review in reviews:
            game_reviews[(review["app_id"], review["name"])] += 1
        return game_reviews

    def stop(self):
        self.__handle_sigterm(None, None)

    def __handle_sigterm(self, signum, frame):
        """Handle the SIGTERM signal to gracefully shutdown."""
        self._run = False
        self.input_queue.close()
        self.output_queue.close()

    def __check_finished(self, meta_data):
        if meta_data.get("ends_received", 0) < self._pre_amount:
            return False
        logging.info(f"------------Ends received: {meta_data.get('unique_ends_received', [])}")
        logging.info(f"------------Processed: {len(set(meta_data.get('unique_ends_received', [])))}")
        return len(set(meta_data.get("unique_ends_received", []))) == self._pre_amount
        return meta_data["processed"] >= meta_data["to_process"]

    def __handle_finish(self, petition_id, sequence):
        with self._meta_data_storage.get(petition_id) as meta_data:
            if not self.__check_finished(meta_data):
                return
            data = {
                    "query": QUERY_NAME,
                    "petition_id": petition_id,
                    "results": [],
                    "end": True,
            }
            self.output_queue.send_message(json.dumps(data))
            logging.info("Finished processing petition %s", petition_id)
            self._storage.clear(petition_id)
            meta_data[MDKeys.MSG_STATUS.value][sequence] = ProcessState.FINISHED

    def _send_games(self, petition_id: int, reviews: list):
        app_ids = list(set([review["app_id"] for review in reviews]))
        games_to_send = filter(
            lambda game: not game.sent and game.number_reviews > self.target_amount,
            map(lambda app_id: self._storage.get_game(petition_id, app_id), app_ids),
        )
        for game in games_to_send:
            data = {
                "petition_id": petition_id,
                "results": game.app_name,
                "query": QUERY_NAME,
                "end": False,
            }
            self.output_queue.send_message(json.dumps(data))
            game.sent = True
            self._storage.save_game(petition_id, game, last_modified_by=game.last_modified_by)

    def _increase_reviews(self, petition_id: int, reviews: list, sequence: int):
        for (app_id, app_name), new_reviews in self._count_by_game_id(reviews).items():
            game = self._storage.get_game(petition_id, app_id)
            if game is None:
                game = Game(app_id, app_name)
            game.add_reviews(new_reviews)
            self._storage.save_game(petition_id, game, last_modified_by=sequence)

    def _rollback_repeated(self, petition_id: int, sequence: str, meta_data: dict, msg_dict: dict, is_end: bool = False):
        if is_end:
            logging.info("Rolling back metadata")
            meta_data[MDKeys.ENDS_RECEIVED.value] = max(meta_data.get(MDKeys.ENDS_RECEIVED.value, 0) - 1, 0)
            meta_data[MDKeys.TO_PROCESS.value] = max(meta_data.get(MDKeys.TO_PROCESS.value, 0) - msg_dict["processed_records"], 0)
            current_ends = meta_data.get(MDKeys.UNIQUE_ENDS_RECEIVED.value, [])
            if sequence in current_ends:
                current_ends.remove(sequence)
            meta_data[MDKeys.UNIQUE_ENDS_RECEIVED.value] = current_ends
        else:
            logging.info("Rolling back storage and metadata")
            meta_data[MDKeys.PROCESSED.value] = max(meta_data.get(MDKeys.PROCESSED.value, 0) - 1, 0)
            app_ids = list(set([review["app_id"] for review in msg_dict["reviews"]]))
            for app_id in app_ids:
                game = self._storage.get_game(petition_id, app_id)
                if game is not None and game.last_modified_by == sequence:
                    game.remove_reviews(msg_dict["reviews"])
                    self._storage.save_game(petition_id, game, last_modified_by=game.previous_modified_by)

    def __handle(self, msg_dict):
        """Process a game playtime message and update storage."""
        petition_id = str(msg_dict.pop("petition_id"))
        sequence = str(msg_dict["sequence"])
        is_end = "type" in msg_dict and msg_dict["type"] == "END"
        status = self._meta_data_storage.get(petition_id).state.get(MDKeys.MSG_STATUS.value, {}).get(sequence, ProcessState.NOT_STARTED)
        if status == ProcessState.FINISHED:
            logging.info(f"Repeated message for petition {petition_id} and sequence {sequence} was already finished")
            logging.debug(f"Message was {msg_dict}")
            return
        if status == ProcessState.RESULTS_STORED:
            logging.info(f"Repeated message for petition {petition_id} and sequence {sequence} was stored")
            # Step 2: Send if necessary and check if petition is finished
            if not is_end:
                self._send_games(petition_id, msg_dict["reviews"])
            self.__handle_finish(petition_id, sequence)
            return

        with self._meta_data_storage.get(petition_id) as meta_data:
            if status == ProcessState.METADATA_STORED:
                logging.info(f"Repeated message for petition {petition_id} and sequence {sequence} was already stored")
                self._rollback_repeated(petition_id, sequence, meta_data, msg_dict, is_end=is_end)
            if is_end:
                meta_data[MDKeys.ENDS_RECEIVED.value] = meta_data.get(MDKeys.ENDS_RECEIVED.value, 0) + 1
                meta_data[MDKeys.TO_PROCESS.value] = meta_data.get(MDKeys.TO_PROCESS.value, 0) + msg_dict["processed_records"]
                meta_data[MDKeys.UNIQUE_ENDS_RECEIVED.value] = meta_data.get(MDKeys.UNIQUE_ENDS_RECEIVED.value, []) + [sequence]
            else:
                meta_data[MDKeys.PROCESSED.value] = meta_data.get(MDKeys.PROCESSED.value, 0) + 1
            meta_data[MDKeys.MSG_STATUS.value] = meta_data.get(MDKeys.MSG_STATUS.value, {})
            meta_data[MDKeys.MSG_STATUS.value][sequence] = ProcessState.METADATA_STORED


        # Step 2: Save reviews (all with last modified by)
        if not is_end:
            self._increase_reviews(petition_id, msg_dict["reviews"], msg_dict["sequence"])
            with self._meta_data_storage.get(petition_id) as meta_data:
                meta_data[MDKeys.MSG_STATUS.value][sequence] = ProcessState.RESULTS_STORED

        # Step 3: Send if necessary and check if petition is finished
        if not is_end:
            self._send_games(petition_id, msg_dict["reviews"])
        self.__handle_finish(petition_id, sequence)

    def run(self):
        """Start processing messages from the input queue."""
        logging.info("Starting Negative Shooters in English Accumulator...")
        while self._run:
            try:
                with self.input_queue.next() as msg:
                    if msg is None:
                        break
                    try:
                        msg_dict = json.loads(msg)
                        logging.info(f"[Petition {msg_dict['petition_id']}] Sequence {msg_dict.get('sequence', 'N/A')}")
                        self.__handle(msg_dict)
                    except Exception as e:
                        logging.error("Error parsing input message: %s, %s", e, msg, exc_info=True)
            except OSError as e:
                break
            except Exception as e:
                logging.error(f"[Error] {e}")
                continue
        logging.info("Negative Shooters in English Accumulator stopped.")
