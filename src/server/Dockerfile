FROM rabbitmq-python-base:0.0.1
# FROM python:3.9.7-slim
COPY src/common /common
COPY src/protocol /protocol
COPY src/mom /mom
COPY src/server/ /
ENTRYPOINT ["/bin/sh"]
