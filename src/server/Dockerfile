FROM rabbitmq-python-base:0.0.1
COPY src/common /common
COPY src/protocol /protocol
RUN mkdir -p /mom
COPY src/mom/*.py /mom
COPY src/model /model
COPY src/server/ /
ENTRYPOINT ["/bin/sh"]
