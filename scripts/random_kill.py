from argparse import ArgumentParser
from random import random
from yaml import safe_load
from time import sleep
import subprocess


class RandomKillArgParser(ArgumentParser):
    def __init__(self):
        super().__init__()
        self.add_argument(
            "-i",
            "--interval",
            type=int,
            default=60,
            help="Interval in seconds to kill random processes",
        )
        self.add_argument(
            "-p",
            "--probability",
            type=float,
            default=0.1,
            help="Probability of killing a process",
        )
        self.add_argument(
            "--processes",
            type=str,
            default="",
            help="Comma separated list of processes to kill",
        )

    def parse_args(self):
        args = super().parse_args()
        if args.processes:
            args.processes = args.processes.split(",")
        return args

def load_services_from_docker_compose():
    with open("docker-compose-dev.yaml") as f:
        data = safe_load(f)
    services = data["services"]
    return services

def filter_forbidden_processes(processes):
    return [
        process
        for process in processes
        if process != "rabbitmq"
        and not process.startswith("client")
        and not process.startswith("supervisor")
        and not process.startswith("server")
    ]

if __name__ == "__main__":
    args = RandomKillArgParser().parse_args()
    if args.processes == "":
        services = load_services_from_docker_compose()
        args.processes = list(services.keys())
        print(f"Loaded processes from docker-compose: {args.processes}")
    processes = filter_forbidden_processes(args.processes)
    while True:
        for process in processes:
            if random() < args.probability:
                print(f"Killing {process}")
                subprocess.run(["docker", "kill", process])
        print(f"Sleeping for {args.interval} seconds")
        sleep(args.interval)
