FROM rabbitmq-python-base:0.0.1
RUN mkdir -p /mom
COPY src/mom/*.py /mom
COPY src/common /common
COPY src/query_2/ /

ENTRYPOINT ["/bin/sh"]
