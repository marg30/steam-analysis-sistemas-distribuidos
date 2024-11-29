from collections import defaultdict
import csv
import json
import socket
import enum
import logging
import signal
import sys

from multiprocessing import Manager
from multiprocessing import Process

from protocol import Protocol, MessageTypes
from mom.mom_exchange import PublisherExchange, SuscriberExchange
from mom.uniform_exchange import PublisherUniformExchange

from config import ServerConfig
from protocol.serialization.announcement import AnnounceAckMessage
from protocol.serialization.charset import SpecialCharset
from protocol.serialization.result import ResultMessage
from model.raw import genre_game, joiner_game, joiner_review, platform_game, valid_game, valid_review


csv.field_size_limit(sys.maxsize)


class OutputMessageTypes(enum.Enum):
    GAME = 0
    REVIEW = 1
    END = 2

def msg_sharding(consumers_amount, msg):
    """
    Returns 'games' topic if it's a game message
    and shards reviews using msg contents.
    """
    return str((hash(msg)%((sys.maxsize+1)*2)%consumers_amount)+1)


class Server:
    def __init__(self, config: ServerConfig):
        # Initialize server socket
        self._server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_socket.bind(('', config.port))
        self._server_socket.listen(config.listen_backlog)
        self._run = True
        signal.signal(signal.SIGTERM, self.__handle_sigterm)
        self._processes = []
        self._shutdown_flag = Manager().Value('i', 0)
        self._current_sequence = Manager().dict() # TODO: persist & recover with ID
        self._handlers = {
            MessageTypes.Announce.value: self.__handle_annouce,
            MessageTypes.GamesChunk.value: self.__handle_games_chunk,
            MessageTypes.ReviewsChunk.value: self.__handle_reviews_chunk,
            MessageTypes.End.value: self.__handle_end,
            MessageTypes.NewRequest.value: self.__reset_state,
            MessageTypes.ThankYou.value: self.__close
        }
        self._petition_id = 0
        self._client_sock = None
        self._finished_games = False # TODO: persist & recover with ID
        self._send_finished = False # TODO: persist & recover with ID
        self._await_client = True # TODO: persist & recover with ID
        self._client_closed = False # TODO: persist & recover with ID
        self._expected_results = self.__expected_results() # TODO: persist & recover with ID

        # Incomplete Chunks
        self._game_accumulator = None # TODO: persist & recover with ID
        self._review_accumulator = None # TODO: persist & recover with ID
        
        # Joiners
        self._joiners_amount = config.joiners_amount
        self.joiner_exchange = None
        self._sharding = lambda message: msg_sharding(config.joiners_amount, message)
        self._processed = defaultdict(int) # TODO: persist & recover with ID

        # Platforms Filter
        self.platform_exchange = None
        self._platform_filter_amount = config.platform_filter_amount
        self._platform_forward = defaultdict(int) # TODO: persist & recover with ID

        # Genre Filter
        self.genre_exchange = None
        self._genre_filter_amount = config.genre_filter_amount
        self._genre_forward = defaultdict(int) # TODO: persist & recover with ID

    def __expected_results(self):
        return [
            "Query1 - Platforms",
            "Query2 - Top 10 Playtime",
            "Query3 - Top 5 Positive Indie Games",
            "Query4 - Negative Shooters in English",
            "Query5 - Negative Shooters 90 Percentile",
        ]

    def run(self):
        """
        Dummy Server loop

        Server that accept a new connections and establishes a
        communication with a client. After client with communucation
        finishes, servers starts to accept new connections again
        """
        while self._run:
            try:
                client_sock = self.__accept_new_connection()
                p = Process(target=self.__handle_client_connection, args=(client_sock,))
                p.start()
                self._processes.append(p)
                self._petition_id += 1
            except OSError as _:
                if not self._run:
                    break
                raise

    def __restore_metadata(self):
        pass


    def __handle_annouce(self, msg: list):
        previous_petition_id = self._petition_id
        msg_petition_id = msg[-1]
        if msg_petition_id >= 0:
            self._petition_id = msg_petition_id
            self.__restore_metadata()
        logging.info(f"[{previous_petition_id} -> {self._petition_id}] - Sending AnnounceAck")
        Protocol.send(
            self._client_sock,
            AnnounceAckMessage().encode(petition_id=self._petition_id)
        )

    def __handle_games_batch(self, games_batch):
        parsed_games = list(csv.reader(map(lambda x: x.decode(), games_batch), delimiter=',', quotechar='"'))
        filtered_games = list(filter(valid_game, parsed_games))
        msg = {
            "petition_id": self._petition_id,
            "type": "games",
            "games": list(map(joiner_game, filtered_games)),
            "sequence": self._current_sequence[self._petition_id],
        }
        joiner_key = self.joiner_exchange.send_message(json.dumps(msg), routing_key="games")
        self._processed[joiner_key] += 1
        self._current_sequence[self._petition_id] += 1

        # To filters
        # Platform
        msg = {"petition_id": self._petition_id, "type": "platform_games", "games": list(map(platform_game, filtered_games)), "sequence": self._current_sequence[self._petition_id],}
        platform_key = self.platform_exchange.send_message(json.dumps(msg))
        self._platform_forward[platform_key] += 1
        self._current_sequence[self._petition_id] += 1
        # Genre
        msg = {"petition_id": self._petition_id, "type": "genre_games", "games": list(map(genre_game, filtered_games)), "sequence": self._current_sequence[self._petition_id],}
        genre_key = self.genre_exchange.send_message(json.dumps(msg))
        self._genre_forward[genre_key] += 1
        self._current_sequence[self._petition_id] += 1


    def __notify_games_end(self):
        if self._finished_games:
            return
        for exchange, processed, check_year in [
            (self.platform_exchange, self._platform_forward, False),
            (self.genre_exchange, self._genre_forward, True),
        ]:
            msgs = {}
            for key in exchange._routing_keys():
                msgs[key] = {
                    "petition_id":self._petition_id,
                    "processed_records":processed[key],
                    "type":"END",
                    "sequence":self._current_sequence[self._petition_id],
                }
                self._current_sequence[self._petition_id] += 1
            for key in msgs.keys():
                end_msg = msgs[key]
                if check_year:
                    end_msg["check_year"] = True
                msgs[key] = json.dumps(end_msg)
            exchange.send_messages(msgs)
        self._finished_games = True

    def __handle_reviews_batch(self, reviews_batch):
        self.__notify_games_end()
        parsed_reviews = list(csv.reader(map(lambda x: x.decode(), reviews_batch), delimiter=',', quotechar='"'))
        filtered_reviews = filter(valid_review, parsed_reviews)
        msg = {
            "petition_id": self._petition_id,
            "type": "reviews",
            "reviews": list(map(joiner_review, filtered_reviews)),
            "sequence": self._current_sequence[self._petition_id],
        }
        key = self.joiner_exchange.send_message(json.dumps(msg))
        self._current_sequence[self._petition_id] += 1
        self._processed[key] += 1

    def __handle_end(self, _):
        for i in range(1, self._joiners_amount + 1):
            # TODO: change & unhardcode
            processed = self._processed[str(i)] + self._processed['games']
            self.joiner_exchange.send_message(
                json.dumps({
                    "petition_id": self._petition_id,
                    "type": "end",
                    "processed_records": processed,
                    "sequence": self._current_sequence[self._petition_id],
                }),
                routing_key=str(i),
            )
            self._current_sequence[self._petition_id] += 1
        self._send_finished = True

    def __handle_batch_chunk(
        self, msg: list, apply_fn
    ):
        data = msg[2]
        first_record: bytes = data[0]
        last_record: bytes = data[-1]
        if self._game_accumulator:
            if (
                len(data) == 1
                and last_record.endswith(SpecialCharset.INCOMPLETE_RECORD.value.encode())
            ):
                self._game_accumulator += last_record[:-SpecialCharset.INCOMPLETE_RECORD.blength()]
                return
            acumm = self._game_accumulator + first_record
            self._game_accumulator = None
            last_index = len(data)
            if last_record.endswith(SpecialCharset.INCOMPLETE_RECORD.value.encode()):
                self._game_accumulator = last_record[:-SpecialCharset.INCOMPLETE_RECORD.blength()]
                last_index -= 1
            apply_fn([acumm] + data[1:last_index])
            return
        if last_record.endswith(SpecialCharset.INCOMPLETE_RECORD.value.encode()):
            self._game_accumulator = last_record[:-SpecialCharset.INCOMPLETE_RECORD.blength()]
            apply_fn(data[:-1])
            return
        apply_fn(data)

    def __handle_games_chunk(self, msg: list):
        self.__handle_batch_chunk(msg, self.__handle_games_batch)

    def __handle_reviews_chunk(self, msg: list):
        self.__handle_batch_chunk(msg, self.__handle_reviews_batch)

    def __handle_message(self, msg: list):
        self._handlers[Protocol.code(msg)](msg)
    
    def __poll_results(self):
        logging.info(f"[{self._petition_id}] - Polling results")
        try:
            with self.results_exchange.next() as msg:
                if msg is None:
                    return
                try:
                    result=json.loads(msg)
                    logging.info(f"[{self._petition_id}] - Sending: {result}")
                    Protocol.send(
                        self._client_sock,
                        ResultMessage().encode(result=result)
                    )
                    if result["end"]:
                        self._expected_results.remove(result["query"])
                except Exception as e:
                    logging.error("Error parsing input message: %s, %s", e, msg, exc_info=True)
        except OSError as e:
            return
        except Exception as e:
            logging.error(f"[Error] {e}")
            return

    def __reset_state(self, msg):
        self._send_finished = False
        self._finished_games = False
        self._processed = defaultdict(int)
        self._platform_forward = defaultdict(int)
        self._genre_forward = defaultdict(int)
        self._expected_results = self.__expected_results()
        self._await_client = False

    def __close(self, msg):
        self._client_closed = True

    def __handle_client_connection(self, client_sock: socket.socket):
        """
        Read message from a specific client socket and closes the socket

        If a problem arises in the communication with the client, the
        client socket will also be closed
        """
        self.joiner_exchange = PublisherExchange(
            'joiner_exchange',
            sharding_fn=self._sharding,
        )
        self.platform_exchange = PublisherUniformExchange(
            'platform_filter',
            consumers={"games": self._platform_filter_amount}
        )
        self.genre_exchange = PublisherUniformExchange(
            'genre_filter',
            consumers={"genre": self._genre_filter_amount}
        )
        self.results_exchange = SuscriberExchange(
            'results',
            routing_keys=[str(self._petition_id)],
            queue_name=f"results_{self._petition_id}",
        )
        self._current_sequence[self._petition_id] = 1
        self._client_sock = client_sock
        try:
            self._client_sock.settimeout(2.0)
            while not self._shutdown_flag.value and not self._send_finished:
                try:
                    msg = Protocol.recv(self._client_sock)
                    self.__handle_message(msg)
                except socket.timeout:
                    continue
            while not self._shutdown_flag.value and self._expected_results:
                self.__poll_results()
            while not self._shutdown_flag.value and self._await_client and not self._client_closed:
                try:
                    msg = Protocol.recv(self._client_sock)
                    self.__handle_message(msg)
                except socket.timeout:
                    continue
            while not self._shutdown_flag.value and not self._send_finished and not self._client_closed:
                try:
                    msg = Protocol.recv(self._client_sock)
                    self.__handle_message(msg)
                except socket.timeout:
                    continue
            while not self._shutdown_flag.value and self._expected_results and not self._client_closed:
                self.__poll_results()
        except OSError as e:
            logging.info(f'action: apuesta_almacenada | result: fail | error: {e}')
        except RuntimeError as e:
            # Socket was closed
            pass
        finally:
            client_sock.close()
            self.terminate()

    def __accept_new_connection(self):
        """
        Accept new connections

        Function blocks until a connection to a client is made.
        Then connection created is printed and returned
        """
        logging.info('action: accept_connections | result: in_progress')
        c, addr = self._server_socket.accept()
        logging.info(f'action: accept_connections | result: success | ip: {addr[0]}')
        return c
    

    def terminate(self):
        exchange: PublisherExchange
        for exchange in [self.joiner_exchange, self.platform_exchange, self.genre_exchange, self.results_exchange]:
            if exchange:
                exchange.close()

    def __handle_sigterm(self, signum, frame):
        self._server_socket.close()
        self._run = False
        self._shutdown_flag.value = 1
        p: Process
        for p in self._processes:
            p.terminate()
            p.join()
