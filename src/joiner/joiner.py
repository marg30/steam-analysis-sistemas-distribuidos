"""Module that contains the joiner process"""
from collections import defaultdict
import logging
import math
import json
from multiprocessing import Process, Pipe

from src.mom.uniform_exchange import PublisherUniformExchange
from src.mom.mom_exchange import SuscriberExchange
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
        pre_amount: int,
        post_amount: int,
        pipe: Pipe, # type: ignore
    ):
        super().__init__()
        self._run = True
        self._input_queue = SuscriberExchange(
            "joiner_exchange", # TODO: pls stop hardcoding this
            routing_keys=["games", routing_key],
        )
        self._output_queue = PublisherUniformExchange(
            output_name,
            {"genre": post_amount},
        )
        self._storage = GameStorage(data_dir)
        self.pipe = pipe

        # END handle related variables
        self._processed = defaultdict(int)
        self._previous_processes_amount = pre_amount
        self._to_process = defaultdict(lambda: math.inf)
        self._to_forward = defaultdict(int)
        self._ends_received = defaultdict(int)
        self._ends_sent = set()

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
        self._processed[game.petition_id] += 1
        self._storage.save_game(game)

    def _handle_end(self, end: End):
        logging.info("End: %s", end)
        self._to_process[end.petition_id] = end.processed_records
        self._ends_received[end.petition_id] += 1
        self._check_and_handle_petition_finish(end.petition_id)

    def _handle_review(self, review: Review):
        logging.info("Review: %s", review)
        self._processed[review.petition_id] += 1
        try:
            game_info = self._storage.get_from_review(review)
            joined = JoinedData(game_info, review)
            data = joined.dict()
            key = self._output_queue.send_message(json.dumps(data))
            self._to_forward[key] += 1
            self._check_and_handle_petition_finish(review.petition_id)
        except Exception as e:
            logging.error("Error joining game and review: %s", e)

    def _check_and_handle_petition_finish(self, petition_id: int):
        if (
            petition_id not in self._ends_sent
            and self._ends_received[petition_id] == self._previous_processes_amount
            and self._to_process[petition_id] == self._processed[petition_id]
        ):
            # TODO: This could fails with fewer messages than consumer processes
            msgs = {key: json.dumps(End(petition_id, self._to_forward[key]).dict()) for key in self._output_queue._routing_keys()}
            self._output_queue.send_messages(msgs)
            self._ends_sent.add(petition_id)
            logging.info("Total records: %s", self._processed[petition_id])
