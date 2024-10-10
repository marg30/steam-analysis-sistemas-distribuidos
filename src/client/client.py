import logging
import signal
import socket
from config import ClientConfig
from protocol import Protocol
from protocol.serialization.csv_line_chunk import GamesChunkMessage, ReviewsChunkMessage, EndMessage
from protocol.serialization.types import MessageTypes
from user_input import csv_chunk_generator

class Client:
    def __init__(self, config: ClientConfig):
        self._config = config
        self._sock = None
        self._shutdown_flag = False
        signal.signal(
            signalnum=signal.SIGTERM,
            handler=self.__handle_sigterm
        )

    def _send_games(self, sock):
        games_chunk = csv_chunk_generator(
            self._config.games_path,
            self._config.games_batch_size,
            skip_header=True
        )
        for batch in games_chunk:
            Protocol.send(sock, GamesChunkMessage.encode(batch))

    def _send_review(self, sock):
        reviews_batches = csv_chunk_generator(
            self._config.reviews_path,
            self._config.reviews_batch_size,
            skip_header=True
        )
        for batch in reviews_batches:
            Protocol.send(sock, ReviewsChunkMessage.encode(batch))

    def _send_end(self, sock):
        logging.info("Sending end message")
        Protocol.send(sock, EndMessage.encode())

    def _handle_result(self, msg):
        code = Protocol.code(msg)
        if code != MessageTypes.Result.value:
            logging.info(f"Received unexpected message with code: {code}")
            return
        result = msg[2]
        logging.info(f"Received result: {result}")

    def _show_results(self, sock):
        logging.info(f"Waiting for results")
        sock.settimeout(2.0)
        while not self._shutdown_flag:
            try:
                msg = Protocol.recv(sock)
                self._handle_result(msg)
            except socket.timeout:
                continue

    def run(self):
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                self._sock = sock
                self._sock.connect((self._config.server_ip, self._config.server_port))
                logging.info(f"Connecting to {self._config.server_ip}:{self._config.server_port}")
                logging.info("Connected to the server.")
                self._send_games(self._sock)
                self._send_review(self._sock)
                self._send_end(self._sock)
                self._show_results(self._sock)
        except ConnectionError as e:
            logging.error(f"Failed to connect to server: {e}")
        except OSError as e:
            logging.info(f'OSError: {e}', exc_info=True)
        except RuntimeError as e:
            # Socket was closed
            pass

    def __handle_sigterm(self, signum, frame):
        self._shutdown_flag = True
        if self._sock:
            self._sock.close()
