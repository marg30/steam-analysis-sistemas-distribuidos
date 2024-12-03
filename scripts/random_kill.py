from argparse import ArgumentParser
from random import randint, random, choice, sample
from yaml import safe_load
from time import sleep, time
import subprocess

SERVICES_COOLDOWN = {
    "server": 120,
    "supervisor": 120,
    "default": None
}

KILL_LOG = {}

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

def get_running_services():
    try:
        result = subprocess.run(
            ["docker", "ps", "--format", "{{.Names}}"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True
        )
        if result.returncode == 0:
            service_names = result.stdout.strip().split("\n")
            return service_names
        return None
    except Exception as e:
        print(f"Failed trying to list supervisors running: {e}")
        return None

def filter_forbidden_services(services):
    running_services = get_running_services()
    if running_services is None:
        running_services = services
    filtered_services = [
        service
        for service in running_services
        if service != "rabbitmq"
        and not service.startswith("client")
    ]
    # Do not kill all supervisors
    supervisors = [
        service
        for service in running_services
        if service.startswith("supervisor")
    ]
    if supervisors:
        filtered_services.remove(choice(supervisors))
    else:
        # WARNING no services running ????
        # Trying not to add more noice
        return []

    # Cooldown on services
    for service_name in filtered_services:
        for prefix in ["server", "supervisor"]:
            if not service_name.startswith(prefix):
                continue
            if service_name in KILL_LOG and time() - KILL_LOG[service_name] < SERVICES_COOLDOWN[prefix]:
                filtered_services.remove(service_name)
    return filtered_services

if __name__ == "__main__":
    args = RandomKillArgParser().parse_args()
    if args.processes == "":
        services = load_services_from_docker_compose()
        args.processes = list(services.keys())
        print(f"Loaded processes from docker-compose: {args.processes}")
    print(f"Grace period")
    sleep(5)
    while True:
        processes = filter_forbidden_services(args.processes)
        for service in sample(processes, k=randint(0,len(processes))):
            print(f"Killing {service}")
            KILL_LOG[service] = time()
            subprocess.run(["docker", "kill", service])
        print(f"Sleeping for {args.interval} seconds")
        sleep(args.interval)
