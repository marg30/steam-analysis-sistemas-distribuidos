import json
import signal
import logging

from mom.mom_queue import MOMQueue
from storage.platforms import PlatformsStorage
from pathlib import Path

class Run:

    def __init__(self, input_queue: MOMQueue, output_mom: MOMQueue):
        self.input_queue = input_queue
        self.output_mom = output_mom
        self._run = True
        signal.signal(signal.SIGTERM, self.__handle_sigterm)
        self._storage = PlatformsStorage(Path("/"))
        self._expected = {}
        self._processed = {}

    def __handle_sigterm(self, signum, frame):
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

    def __handle_end(self, petition_id, n):
        self._expected[petition_id] = n
        self.__handle_finish(petition_id)

    def __handle(self, msg_dict):
        petition_id = str(msg_dict.pop("petition_id"))
        if "n" in msg_dict:
            self.__handle_end(petition_id, msg_dict["n"])
            return
        
        updated_platforms = self._storage.bump_platforms(petition_id, msg_dict)
        print(f"{updated_platforms}")
        self._processed[petition_id] = self._processed.get(petition_id, 0) + 1
        self.__handle_finish(petition_id)

    def __call__(self):
        while self._run:
            with self.input_queue.next() as msg:
                if msg is None:
                    break
                try:
                    self.__handle(json.loads(msg))
                except Exception as e:
                    logging.error("Error parsing input message: %s, %s", e, msg, exc_info=True)
                    return None
        self.input_queue.close()
