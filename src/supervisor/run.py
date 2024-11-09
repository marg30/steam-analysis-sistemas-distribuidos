"""Supervisor module"""
import logging
import subprocess
import time

class Run:

    def __init__(self, config, pipe):
        self.config = config
        self.pipe = pipe

    def run(self):
        while True:
            for node_name in self.config.nodes_to_check:
                result = subprocess.run(['docker', 'start', node_name], check=False, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                logging.info('Command executed. Result={}. Output={}. Error={}'.format(result.returncode, result.stdout, result.stderr))
            time.sleep(10)
