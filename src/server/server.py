import base64
from collections import defaultdict
import json
import socket
import enum
import logging
import signal
import sys

from multiprocessing import Manager
from multiprocessing import Process

from protocol import Protocol, MessageTypes
from mom.mom_exchange import PublisherExchange
from mom.uniform_exchange import PublisherUniformExchange

from config import ServerConfig
from protocol.serialization.charset import SpecialCharset


class OutputMessageTypes(enum.Enum):
    GAME = 0
    REVIEW = 1
    END = 2
    GAMES_END = 3

def msg_sharding(consumers_amount, msg):
    """
    Returns 'games' topic if it's a game message
    and shards reviews using msg contents.
    """
    # TODO : change & unhardcode
    if msg[4] == OutputMessageTypes.GAME.value or msg[4] == OutputMessageTypes.GAMES_END.value:
        return "games"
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
        self._handlers = {
            MessageTypes.GamesChunk.value: self.__handle_games_chunk,
            MessageTypes.ReviewsChunk.value: self.__handle_reviews_chunk,
            MessageTypes.End.value: self.__handle_end,
        }
        self._petition_id = 0
        self._game_accumulator = None
        self._review_accumulator = None
        self._joiners_amount = config.joiners_amount
        self.joiner_exchange = None
        self._finished_games = False
        self._sharding = lambda message: msg_sharding(config.joiners_amount, message)
        self._platform_filter_amount = config.platform_filter_amount
        self._processed = {}
        self._platform_forward = defaultdict(int)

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

    def __handle_game(self, game_bytes):
        msg = self.__join_msg_and_petition(
            self._petition_id, OutputMessageTypes.GAME.value, game_bytes
        )
        shard = self._sharding(msg)
        self.joiner_exchange.send_message(msg, routing_key=shard)
        platform_key = self.platform_exchange.send_message(
            json.dumps({
                "petition_id": self._petition_id,
                "type": "GAME",
                "game": base64.b64encode(game_bytes).decode("utf-8")
            })
        )
        self._platform_forward[platform_key] += 1
        self._processed[shard] = self._processed.get(shard, 0) + 1

    def __notify_games_end(self):
        if self._finished_games:
            return
        
        msgs = {key: json.dumps(
            {
                "petition_id":self._petition_id,
                "processed_records":self._platform_forward[key],
                "type":"END",
            }
        ) for key in self._platform_forward}
        self.platform_exchange.send_messages(msgs)
        self._finished_games = True

    def __handle_review(self, review_bytes):
        self.__notify_games_end()
        msg = self.__join_msg_and_petition(
            self._petition_id, OutputMessageTypes.REVIEW.value, review_bytes
        )
        shard = self._sharding(msg)
        self.joiner_exchange.send_message(msg, routing_key=shard)
        self._processed[shard] = self._processed.get(shard, 0) + 1

    def __handle_end(self, _):
        for i in range(1, self._joiners_amount + 1):
            # TODO: change & unhardcode
            processed = self._processed[str(i)] + self._processed['games']
            self.joiner_exchange.send_message(
                self.__join_msg_and_petition(
                    self._petition_id, OutputMessageTypes.END.value, processed.to_bytes(4, byteorder='big')
                ),
                routing_key=str(i),
            )

    def __join_msg_and_petition(self, petition_id: int, msg_type: int, msg_bytes: bytes):
        return petition_id.to_bytes(4, byteorder='big') + msg_type.to_bytes(1, byteorder='big') + msg_bytes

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
            for record in [acumm] + data[1:last_index]:
                if record:
                    apply_fn(record)
            return
        if last_record.endswith(SpecialCharset.INCOMPLETE_RECORD.value.encode()):
            self._game_accumulator = last_record[:-SpecialCharset.INCOMPLETE_RECORD.blength()]
            for record in data[:-1]:
                if record:
                    apply_fn(record)
            return
        for record in data:
            if record:
                apply_fn(record)

    def __handle_games_chunk(self, msg: list):
        self.__handle_batch_chunk(msg, self.__handle_game)

    def __handle_reviews_chunk(self, msg: list):
        self.__handle_batch_chunk(msg, self.__handle_review)

    def __handle_message(self, msg: list):
        self._handlers[Protocol.code(msg)](msg)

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
        try:
            client_sock.settimeout(2.0)
            while not self._shutdown_flag.value:
                try:
                    msg = Protocol.recv(client_sock)
                    self.__handle_message(msg)
                except socket.timeout:
                    continue
        except OSError as e:
            logging.info(f'action: apuesta_almacenada | result: fail | error: {e}')
        except RuntimeError as e:
            # Socket was closed
            pass
        finally:
            client_sock.close()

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
        if self.joiner_exchange:
            self.joiner_exchange.close()
        if self.platform_exchange:
            self.platform_exchange.close()

    def __handle_sigterm(self, signum, frame):
        self._server_socket.close()
        self._run = False
        self._shutdown_flag.value = 1
        p: Process
        for p in self._processes:
            p.terminate()
            p.join()
