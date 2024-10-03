import signal
import logging
from multiprocessing import Manager, Pool, Barrier

from src.mom.mom_queue import MOMQueue
from src.joiner.models import GameInfo, Review, JoinedData
from src.joiner.storage import GameStorage
from src.joiner.logger import configure_logging

class SigTermException(Exception):
    pass

def handle_sigterm(signum, frame):
    raise SigTermException()

class Joiner:
    """Class that represents the process that joins games and reviews"""
    def __init__(self, input_queue: MOMQueue, output_queue: MOMQueue, storage: GameStorage):
        self._run = True
        self._input_queue = input_queue
        self._output_queue = output_queue
        self._storage = storage
        signal.signal(signal.SIGTERM, self.__handle_sigterm)

        self.pool = Pool(4)
        self._barrier = Manager().Barrier(4)
        self._logger = logging.getLogger()
        configure_logging(self._logger)

    def run(self):
        """Main loop of the joiner"""
        while self._run:
            with self._input_queue.next() as msg:
                if msg is None:
                    break
                self.pool.apply_async(
                    self.__handle_msg,
                    (self.__msg_to_model(msg), self._barrier, self._storage)
                )

    def __handle_sigterm(self, signum, frame):
        self._run = False
        handle_sigterm(signum, frame)
        self._input_queue.close()
        self._output_queue.close()

    def __handle_msg(self, msg, barrier: Barrier, storage: GameStorage):
        try:
            if isinstance(msg, GameInfo):
                self.__handle_game(msg, storage)
            elif isinstance(msg, Review):
                self.__handle_review(msg, storage, barrier)
            else:
                raise ValueError("Unknown message type")
        except SigTermException:
            self._run = False
            self._logger.info("Received SIGTERM, stopping joiner")

    def __handle_game(self, game: GameInfo, storage: GameStorage):
        self._logger.info("Game: %s", game)
        storage.save(game)

    def __handle_review(self, review: Review, storage: GameStorage, barrier: Barrier):
        self._logger.info("Review: %s", review)
        barrier.wait()
        game_info = storage.get_from_review(review)
        joined = JoinedData(game_info, review)
        self._logger.info("Joined: %s", joined)
        self._output_queue.send_message(joined.as_bytes())

    def __msg_to_model(self, msg):
        # TODO: solve this in another class
        try:
            return GameInfo.from_bytes(msg)
        except Exception:
            return Review.from_bytes(msg)
