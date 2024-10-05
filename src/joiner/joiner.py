"""Module that contains the joiner process"""
import signal
import logging
from multiprocessing import Manager, Barrier, Process, Queue

from src.mom.mom_queue import MOMQueue
from src.joiner.models import GameInfo, Review, JoinedData, End
from src.joiner.storage import GameStorage
from src.joiner.parser import InputMessageParser

class JoinProcess(Process):
    """Process that joins games and reviews"""
    def __init__(
        self,
        recv_queue: Queue,
        storage: GameStorage,
        output_queue: Queue,
        barrier: Barrier,
    ):
        super().__init__()
        self._recv_queue = recv_queue
        self._output_queue = output_queue
        self._storage = storage
        self._barrier = barrier
        self._pending_reviews = []
        self._last_end_hash = None
        self._last_end_processed = False

    def terminate(self) -> None:
        self._recv_queue.close()
        self._output_queue.close()
        super().terminate()

    def run(self):
        while True:
            entity = self._recv_queue.get()
            if isinstance(entity, GameInfo):
                self._handle_game(entity)
            elif isinstance(entity, Review):
                self._handle_review(entity)
            elif isinstance(entity, End):
                self._handle_game_end(entity)
            else:
                raise ValueError(f"Unknown entity type: {type(entity)}")

    def _handle_game(self, game: GameInfo):
        logging.info("Game: %s", game)
        self._storage.save(game)

    def _handle_game_end(self, game_end: End):
        logging.info("End: %s", game_end)
        if self._pending_reviews:
            for review in self._pending_reviews:
                self._handle_review(review)
            self._pending_reviews = []

    def _handle_review(self, review: Review):
        logging.info("Review: %s", review)
        try:
            game_info = self._storage.get_from_review(review)
            joined = JoinedData(game_info, review)
            self._output_queue.put(joined)
        except Exception as e:
            logging.error("Error joining game and review: %s", e)

class OutputSender(Process):
    """Process that sends the joined data to the output queue"""
    def __init__(self, output_queue: Queue, mom_queue: MOMQueue):
        super().__init__()
        self._output_queue = output_queue
        self._mom_queue = mom_queue

    def run(self):
        while True:
            try:
                joined = self._output_queue.get()
                logging.info("Joined: %s", joined)
                self._mom_queue.send_message(joined.as_bytes())
            except Exception as e:
                logging.error("Error sending joined data: %s", e)

    def terminate(self) -> None:
        self._output_queue.close()
        super().terminate()

class Joiner:
    """Class that represents the process that joins games and reviews"""
    def __init__(
        self,
        input_queue: MOMQueue,
        output_queue: MOMQueue,
        storage: GameStorage,
        max_workers: int = 1,
    ):
        self._run = True
        self._input_queue = input_queue
        self._output_queue = output_queue
        self._storage = storage
        self._pending_reviews = []
        self._finished_petitions = set()
        signal.signal(signal.SIGTERM, self.__handle_sigterm)

        # self._output_dict = Manager().dict()
        # self._internal_data_queue = Manager().Queue()
        # self._internal_joined_queue = Manager().Queue()
        # self._barrier = Barrier(max_workers)
        # self._processes = []
        # for _ in range(max_workers):
        #     process = JoinProcess(
        #         self._internal_data_queue, storage,
        #         self._internal_joined_queue,
        #         self._output_dict,
        #         self._barrier,
        #     )
        #     process.start()
        #     self._processes.append(process)
        # sender = OutputSender(self._internal_joined_queue, output_queue)
        # sender.start()
        # self._processes.append(sender)


    # def run(self):
    #     """Main loop of the joiner"""
    #     while self._run:
    #         with self._input_queue.next() as msg:
    #             if msg is None:
    #                 break
    #             entity = InputMessageParser.parse(msg)
    #             if entity is not None:
    #                 if isinstance(entity, GameEnd):
    #                     entity.hash = random.getrandbits(128)
    #                     for _ in range(len(self._processes)*3):
    #                         self._internal_data_queue.put(entity)
    #                     self._barrier.wait()
    #                     self._barrier.reset()
    #                 else:
    #                     self._internal_data_queue.put(entity)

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
        self._storage.save(game)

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
            self._output_queue.send_message(joined.as_bytes())
        except Exception as e:
            logging.error("Error joining game and review: %s", e)

    def __handle_sigterm(self, _signum, _frame):
        self._run = False
        self._input_queue.close()
        self._output_queue.close()
        # for process in self._processes:
        #     process.terminate()
        # for process in self._processes:
        #     process.join()
