"""Module that contains the joiner process"""
import signal
import logging
import json
from multiprocessing import Process, Pipe

from src.mom.mom_exchange import SuscriberExchange
from src.mom.mom_queue import MOMQueue
from src.joiner.models import GameInfo, Review, JoinedData, End
from src.joiner.storage.game_storage import GameStorage
from src.joiner.parser import InputMessageParser


class Joiner(Process):
    """Class that represents the process that joins games and reviews"""
    def __init__(
        self,
        routing_key: str,
        output_name: str,
        data_dir: str,
        pipe: Pipe,
    ):
        super().__init__()
        self._run = True
        self._input_queue = SuscriberExchange(
            "joiner_exchange",
            routing_keys=["games", routing_key],
        )
        self._output_queue = MOMQueue(output_name)
        self._storage = GameStorage(data_dir)
        self._pending_reviews = []
        self._finished_petitions = set()
        self.pipe = pipe
        signal.signal(signal.SIGTERM, self.__handle_sigterm)

    def terminate(self) -> None:
        self._run = False
        self._input_queue.close()
        self._output_queue.close()
        self.pipe.close()
        return super().terminate()

    def run(self):
        """Main loop of the joiner"""
        while self._run:
            with self._input_queue.next() as msg:
                if msg is None:
                    break
                entity = InputMessageParser.parse(msg)
                if entity is not None:
                    self._handle(entity)


    def _handle(self, entity):
        if isinstance(entity, GameInfo):
            self._handle_game(entity)
        elif isinstance(entity, Review):
            self._handle_review(entity)
        elif isinstance(entity, End):
            self._handle_end(entity)
        else:
            raise ValueError(f"Unknown entity type: {type(entity)}")


    def _handle_game(self, game: GameInfo):
        logging.info("Game: %s", game)
        self._storage.save_game(game)

    def _handle_end(self, end: End):
        logging.info("End: %s", end)
        self._finished_petitions.add(end.petition_id)
        if self._pending_reviews:
            for review in self._pending_reviews:
                self._handle_review(review)
            self._pending_reviews = []

    def _handle_review(self, review: Review):
        logging.info("Review: %s", review)
        try:
            game_info = self._storage.get_from_review(review)
            joined = JoinedData(game_info, review)
            data = joined.dict()
            self._output_queue.send_message(json.dumps(data))
        except Exception as e:
            logging.error("Error joining game and review: %s", e)

    def __handle_sigterm(self, _signum, _frame):
        self._run = False
        self._input_queue.close()
        self._output_queue.close()
