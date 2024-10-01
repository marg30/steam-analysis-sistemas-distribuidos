import socket
import logging
import signal

from multiprocessing import Lock, Manager
from multiprocessing import Process

from protocol import Protocol, MessageTypes
from mom.mom_queue import MOMQueue

from config import ServerConfig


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
            MessageTypes.GamesBatch.value: self.__handle_games_batch,
            MessageTypes.GamesEnd.value: self.__handle_games_end,
            MessageTypes.ReviewsBatch.value: self.__handle_reviews_batch,
            MessageTypes.ReviewsEnd.value: self.__handle_reviews_end,
        }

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


    def __handle_games_batch(self, client_sock: socket.socket, msg: list):
        q = MOMQueue(queue_name="ex1")
        q.send_message("asd")
        # TODO : send to proper topic
        # print(msg[-1])
        pass
    
    def __handle_games_end(self, client_sock: socket.socket, msg: list):
        ...
    
    def __handle_reviews_batch(self, client_sock: socket.socket, msg: list):
        # TODO : send to proper topic
        # print(msg[-1])
        pass
    
    def __handle_reviews_end(self, client_sock: socket.socket, msg: list):
        ...
    
    def __handle_message(self, client_sock: socket.socket, msg: list):
        self._handlers[Protocol.code(msg)](client_sock, msg)

    def __handle_client_connection(self, client_sock: socket.socket):
        """
        Read message from a specific client socket and closes the socket

        If a problem arises in the communication with the client, the
        client socket will also be closed
        """
        try:
            client_sock.settimeout(2.0)
            while not self._shutdown_flag.value:
                try:
                    msg = Protocol.recv(client_sock)
                    self.__handle_message(client_sock, msg)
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
