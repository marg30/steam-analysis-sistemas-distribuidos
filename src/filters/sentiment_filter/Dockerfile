FROM rabbitmq-python-base:0.0.1
COPY src/common /common
RUN mkdir -p /mom
COPY src/mom/*.py /mom
COPY src/filters/common /common
COPY src/filters/sentiment_filter /
ENTRYPOINT ["/bin/sh"]