FROM rabbitmq-python-base:0.0.1
RUN pip3 install langid
COPY src/common /common
COPY src/mom /mom
COPY src/filter/ /
ENTRYPOINT ["/bin/sh"]
