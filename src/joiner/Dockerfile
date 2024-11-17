FROM rabbitmq-python-base:0.0.1
RUN mkdir -p /mom
COPY src/mom/*.py /mom
COPY src/common /common
COPY src/joiner/ /joiner
COPY src/node/ /node
COPY src/model /model
COPY src/udp /udp
ENTRYPOINT ["/bin/sh"]
