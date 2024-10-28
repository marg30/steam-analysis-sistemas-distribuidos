import json
import signal
import logging
from collections import defaultdict
from pathlib import Path
from mom.mom_queue import MOMQueue
from storage.games import GameStorage, Game

QUERY_NAME = "Query4 - Negative Shooters in English"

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
        self._ends_received = defaultdict(int)
        self._run = True
        self._storage = GameStorage(Path("/data"))
        self._expected = defaultdict(int)
        self._processed = defaultdict(int)
        self._petition_finished = set()
        self._sent_games = defaultdict(int)
        signal.signal(signal.SIGTERM, self.__handle_sigterm)

    def __handle_sigterm(self, signum, frame):
        """Handle the SIGTERM signal to gracefully shutdown."""
        self._run = False
        self.input_queue.close()
        self.output_queue.close()

    def __check_finished(self, petition_id):
        if self._ends_received[petition_id] < self._pre_amount:
            return False
        expected = self._expected.get(petition_id, None)
        processed = self._processed.get(petition_id, 0)
        if expected is None:
            return False
        return processed >= expected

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
        self._petition_finished.add(petition_id)
        self._storage.clear(petition_id)
        self._ends_received.pop(petition_id)
        self._expected.pop(petition_id)
        self._processed.pop(petition_id)
        self._petition_finished.remove(petition_id)

    def __handle_end(self, petition_id, n):
        self._expected[petition_id] += n
        self._ends_received[petition_id] += 1
        self.__handle_finish(petition_id)

    def __handle(self, msg_dict):
        """Process a game playtime message and update storage."""
        petition_id = str(msg_dict.pop("petition_id"))
        if "type" in msg_dict and msg_dict["type"] == "END":
            self.__handle_end(petition_id, msg_dict["processed_records"])
            return
        for data in msg_dict["reviews"]:
            app_id = data["app_id"]
            app_name = data["name"]

            game = self._storage.get_game(petition_id, app_id)
            if game is None:
                game = Game(app_id, app_name)
            game.add_review()
            if not game.sent and game.number_reviews > self.target_amount:
                data = {
                    "petition_id": petition_id,
                    "results": app_name,
                    "query": QUERY_NAME,
                    "end": petition_id in self._petition_finished,
                }
                self.output_queue.send_message(json.dumps(data))
                game.sent = True
                self._sent_games[petition_id] += 1
            self._storage.save_game(petition_id, game)
        self._processed[petition_id] = self._processed.get(petition_id, 0) + 1
        self.__handle_finish(petition_id)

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
                        self.__handle(msg_dict)
                    except Exception as e:
                        logging.error("Error parsing input message: %s, %s", e, msg, exc_info=True)
            except OSError as e:
                break
            except Exception as e:
                logging.error(f"[Error] {e}")
                continue
        logging.info("Negative Shooters in English Accumulator stopped.")
