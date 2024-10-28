import json
import signal
import logging
from collections import defaultdict
from pathlib import Path
from mom.mom_queue import MOMQueue
from mom.mom_exchange import MOMExchange
from storage.games import GameStorage

QUERY_NAME = "Query3 - Top 5 Positive Indie Games"

class TopReviewsAccumulator:

    def __init__(
            self, 
            input_source: MOMExchange, 
            output_queue: MOMQueue,
            top_number: int,
            pre_amount: int
    ):
        self.input_source = input_source
        self.output_queue = output_queue
        self.top_number = top_number
        self._run = True
        self._pre_amount = pre_amount
        self._ends_received = defaultdict(int)
        self._storage = GameStorage(Path("/data"))
        self._expected = defaultdict(int)
        self._processed = defaultdict(int)
        signal.signal(signal.SIGTERM, self.__handle_sigterm)

    def __handle_sigterm(self, signum, frame):
        """Handle the SIGTERM signal to gracefully shutdown."""
        self.input_source.close()
        self.output_queue.close()
        self._run = False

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
        results = self._storage.get_most_reviews_games(petition_id, self.top_number)
        data = {
            "query": QUERY_NAME,
            "petition_id": petition_id,
            "end": True,
            "results": [game.app_name for game in results],
        }
        self.output_queue.send_message(json.dumps(data))
        logging.info("Finished processing petition %s", petition_id)
        self._storage.clear(petition_id)
        self._ends_received.pop(petition_id)
        self._expected.pop(petition_id)
        self._processed.pop(petition_id)

    def __handle_end(self, petition_id, n):
        self._expected[petition_id] += n
        self._ends_received[petition_id] += 1
        self.__handle_finish(petition_id)

    def __handle(self, msg_dict):
        """Process a game message and update storage."""
        petition_id = str(msg_dict.pop("petition_id"))
        if "type" in msg_dict and msg_dict["type"] == "END":
            self.__handle_end(petition_id, msg_dict["processed_records"])
            return

        # Update the game reviews in storage
        self._storage.save_game_data(petition_id, msg_dict["data"])
        self._processed[petition_id] = self._processed.get(petition_id, 0) + 1

    def __call__(self):
        """Start processing messages from the input queue."""
        logging.info("Starting Top Reviews Accumulator...")
        while self._run:
            try:
                with self.input_source.next() as msg:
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
        logging.info("Top Reviews Accumulator stopped.")
