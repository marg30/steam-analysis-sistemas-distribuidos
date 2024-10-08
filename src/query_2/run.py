import json
import signal
import logging
import heapq
from pathlib import Path
from src.mom.mom_queue import MOMQueue
from storage.games_playtime import GamePlaytimeStorage, GamePlaytime

TOP_NUMBER = 10

class Top10PlaytimeAccumulator:

    def __init__(self, input_queue: MOMQueue, output_mom: MOMQueue):
        self.input_queue = input_queue
        self.output_mom = output_mom
        self._run = True
        self._storage = GamePlaytimeStorage(Path("/data"))
        self._expected = {}
        self._processed = {}
        signal.signal(signal.SIGTERM, self.__handle_sigterm)

    def __handle_sigterm(self, signum, frame):
        """Handle the SIGTERM signal to gracefully shutdown."""
        self._run = False

    def __check_finished(self, petition_id):
        expected = self._expected.get(petition_id, None)
        processed = self._processed.get(petition_id, 0)
        if expected is None:
            return False
        return processed >= expected


    def __handle_finish(self, petition_id):
        finished = self.__check_finished(petition_id)
        print(f"[DEBUG] {petition_id}: {finished}")
        results = self._storage.get_highest_playtime_games(petition_id, TOP_NUMBER)
        results_dict = {"highest_playtimes": results}
        self.output_mom.send_message(json.dumps(results_dict).encode())

    def __handle_end(self, petition_id, n):
        self._expected[petition_id] = n
        self.__handle_finish(petition_id)

    def __handle(self, msg_dict):
        """Process a game playtime message and update storage."""
        petition_id = str(msg_dict.pop("petition_id"))
        if "n" in msg_dict:
            self.__handle_end(petition_id, msg_dict["n"])
            return
        app_id = msg_dict["app_id"]
        app_name = msg_dict["name"]
        average_playtime = msg_dict["average_playtime"]

        # Update the game playtime in storage
        self._storage.save_game_playtime(petition_id, app_id, app_name, average_playtime)
        self._processed[petition_id] = self._processed.get(petition_id, 0) + 1

    def __call__(self):
        """Start processing messages from the input queue."""
        logging.info("Starting Top 10 Playtime Accumulator...")
        while self._run:
            with self.input_queue.next() as msg:
                if msg is None:
                    break
                try:
                    msg_dict = json.loads(msg)
                    self.__handle(msg_dict)
                except Exception as e:
                    logging.error("Error parsing input message: %s, %s", e, msg, exc_info=True)
        self.input_queue.close()
        self.output_mom.close()
        logging.info("Top 10 Playtime Accumulator stopped.")
