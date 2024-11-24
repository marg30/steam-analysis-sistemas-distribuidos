import json
from enum import Enum
import signal
import logging
from collections import defaultdict
from pathlib import Path
from mom.mom_queue import MOMQueue
from storage.games import GameStorage, Game
from common.storage.meta_data_storage import ProcessState
from storage.meta_data_storage import Query4MetaDataStorage
import random
import sys

QUERY_NAME = "Query4 - Negative Shooters in English"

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
        self._meta_data_storage = Query4MetaDataStorage(Path("/meta_data"))
        signal.signal(signal.SIGTERM, self.__handle_sigterm)

    def _count_by_game_id(self, reviews):
        game_reviews = defaultdict(int)
        for review in reviews:
            game_reviews[(review["app_id"], review["name"])] += 1
        return game_reviews

    def __handle_sigterm(self, signum, frame):
        """Handle the SIGTERM signal to gracefully shutdown."""
        self._run = False
        self.input_queue.close()
        self.output_queue.close()

    def __check_finished(self, petition_id):
        meta_data = self._meta_data_storage.get_meta_data_for_petition(petition_id)
        if meta_data.ends_received < self._pre_amount:
            return False
        return meta_data.processed >= meta_data.to_process

    def __handle_finish(self, petition_id):
        finished = self.__check_finished(petition_id)
        if not finished:
            return
        data = {
                "query": QUERY_NAME,
                "petition_id": petition_id,
                "results": [],
                "end": True,
        }
        self.output_queue.send_message(json.dumps(data))
        logging.info("Finished processing petition %s", petition_id)
        self._meta_data_storage.add_petition_finished(petition_id)
        self._storage.clear(petition_id)
        self._meta_data_storage.clear_petition(petition_id)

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
                "end": petition_id in self._meta_data_storage.get_finished_petitions(),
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

    def _rollback_repeated(self, petition_id: int, msg_dict: dict, is_end: bool = False):
        if is_end:
            logging.info("Rolling back metadata")
            self._meta_data_storage.update_with_end_information(petition_id, to_process=(-msg_dict["processed_records"]), ends_received=-1)
        else:
            logging.info("Rolling back storage")
            app_ids = list(set([review["app_id"] for review in msg_dict["reviews"]]))
            for app_id in app_ids:
                game = self._storage.get_game(petition_id, app_id)
                if game is not None and game.last_modified_by == msg_dict["sequence"]:
                    game.remove_reviews(msg_dict["reviews"])
                    self._storage.save_game(petition_id, game, last_modified_by=game.previous_modified_by)
        self._meta_data_storage.update_status(petition_id, msg_dict["sequence"], ProcessState.NOT_STARTED)

    def __handle(self, msg_dict):
        """Process a game playtime message and update storage."""
        petition_id = str(msg_dict.pop("petition_id"))
        sequence = str(msg_dict["sequence"])
        is_end = "type" in msg_dict and msg_dict["type"] == "END"
        status = self._meta_data_storage.get_status(petition_id, sequence)
        if status == ProcessState.FINISHED:
            logging.info(f"Repeated message for petition {petition_id} and sequence {sequence} was already finished")
            logging.info(f"Message was {msg_dict}")
            return
        elif status == ProcessState.METADATA_STORED:
            logging.info(f"Repeated message for petition {petition_id} and sequence {sequence} was started")
            self._rollback_repeated(petition_id, msg_dict, is_end=is_end)
        elif status == ProcessState.RESULTS_STORED:
            logging.info(f"Repeated message for petition {petition_id} and sequence {sequence} was stored")
            # Step 2: Send if necessary and check if petition is finished
            self._send_games(petition_id, msg_dict["reviews"])
            self.__handle_finish(petition_id)
            self._meta_data_storage.increase_processed(petition_id)
            self._meta_data_storage.update_status(petition_id, msg_dict["sequence"], ProcessState.FINISHED)
            self._meta_data_storage.store()
            return

        # Step 1: Metadata store
        if is_end:
            self._meta_data_storage.update_with_end_information(petition_id, to_process=msg_dict["processed_records"])
        self._meta_data_storage.update_status(petition_id, msg_dict["sequence"], ProcessState.METADATA_STORED)
        self._meta_data_storage.store()
        if random.random() < 0.02:
            logging.info(f"Randomly failing petition {petition_id} and sequence {sequence}")
            sys.exit(137)

        # Step 2: Save reviews (all with last modified by)
        if not is_end:
            self._increase_reviews(petition_id, msg_dict["reviews"], msg_dict["sequence"])
            self._meta_data_storage.update_status(petition_id, msg_dict["sequence"], ProcessState.RESULTS_STORED)
            self._meta_data_storage.store()
        if random.random() < 0.02:
            logging.info(f"Randomly failing petition {petition_id} and sequence {sequence}")
            sys.exit(137)

        # Step 3: Send if necessary and check if petition is finished
        if not is_end:
            self._send_games(petition_id, msg_dict["reviews"])
            self._meta_data_storage.increase_processed(petition_id)
        self.__handle_finish(petition_id)
        self._meta_data_storage.update_status(petition_id, msg_dict["sequence"], ProcessState.FINISHED)
        self._meta_data_storage.store()
        if random.random() < 0.02:
            logging.info(f"Randomly failing petition {petition_id} and sequence {sequence}")
            sys.exit(137)

    def __call__(self):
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
