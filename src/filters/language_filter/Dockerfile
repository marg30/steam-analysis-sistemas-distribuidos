FROM rabbitmq-python-base:0.0.1
RUN pip3 install langid
COPY src/common /common
RUN mkdir -p /mom
COPY src/mom/*.py /mom
COPY src/filters/common /common
COPY src/filters/language_filter /
ENTRYPOINT ["/bin/sh"]
