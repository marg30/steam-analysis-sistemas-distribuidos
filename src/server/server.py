import socket
import logging
import signal
import sys

from multiprocessing import Manager
from multiprocessing import Process

from protocol import Protocol, MessageTypes
from mom.mom_exchange import PublisherExchange

from config import ServerConfig
from protocol.serialization.charset import SpecialCharset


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
        }
        self._game_accumulator = None
        self._review_accumulator = None
        self._sharding = lambda message: str((hash(message)%((sys.maxsize+1)*2)%config.joiners_amount)+1)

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
                p = Process(target=self.__handle_client_connection, args=(client_sock, ))
                p.start()
                self._processes.append(p)
            except OSError as _:
                if not self._run:
                    break
                raise


    def __handle_game(self, game_bytes, mom: PublisherExchange):
        print(game_bytes[:20] + game_bytes[-20:])
        mom.send_message(game_bytes)

    def __handle_review(self, review_bytes, mom: PublisherExchange):
        print(review_bytes[:20] + review_bytes[-20:])
        mom.send_message(review_bytes)

    def __handle_batch_chunk(
        self, client_sock: socket.socket, msg: list, apply_fn, mom: PublisherExchange
    ):
        data = msg[2]
        first_record: bytes = data[0]
        last_record: bytes = data[-1]
        if self._game_accumulator:
            if len(data) == 1 and last_record.endswith(SpecialCharset.INCOMPLETE_RECORD.value.encode()):
                self._game_accumulator += last_record[:-SpecialCharset.INCOMPLETE_RECORD.blength()]
                return
            acumm = self._game_accumulator + first_record
            self._game_accumulator = None
            last_index = len(data)
            if last_record.endswith(SpecialCharset.INCOMPLETE_RECORD.value.encode()):
                self._game_accumulator = last_record[:-SpecialCharset.INCOMPLETE_RECORD.blength()]
                last_index -= 1
            for record in [acumm] + data[1:last_index]:
                apply_fn(record, mom)
            return
        if last_record.endswith(SpecialCharset.INCOMPLETE_RECORD.value.encode()):
            self._game_accumulator = last_record[:-SpecialCharset.INCOMPLETE_RECORD.blength()]
            for record in data[:-1]:
                apply_fn(record, mom)
            return
        for record in data:
            apply_fn(record, mom)

    def __handle_games_chunk(self, client_sock: socket.socket, msg: list, mom: PublisherExchange):
        self.__handle_batch_chunk(client_sock, msg, self.__handle_game, mom)

    def __handle_reviews_chunk(self, client_sock: socket.socket, msg: list, mom: PublisherExchange):
        self.__handle_batch_chunk(client_sock, msg, self.__handle_review, mom)

    def __handle_message(self, client_sock: socket.socket, msg: list, mom: PublisherExchange):
        self._handlers[Protocol.code(msg)](client_sock, msg, mom)

    def __handle_client_connection(self, client_sock: socket.socket):
        """
        Read message from a specific client socket and closes the socket

        If a problem arises in the communication with the client, the
        client socket will also be closed
        """
        mom = PublisherExchange('joiner_exchange', sharding_fn=self._sharding)
        try:
            client_sock.settimeout(2.0)
            while not self._shutdown_flag.value:
                try:
                    msg = Protocol.recv(client_sock)
                    self.__handle_message(client_sock, msg, mom)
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

    def __handle_sigterm(self, signum, frame):
        self._server_socket.close()
        self._run = False
        self._shutdown_flag.value = 1
        p: Process
        for p in self._processes:
            p.join()
