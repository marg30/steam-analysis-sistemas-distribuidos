FROM python:3.9-slim as joiner

COPY src/mom /src/mom
COPY src/common /src/common
COPY src/joiner/ /src/joiner
COPY src/node/ /src/node
COPY src/model /src/model
RUN touch /src/__init__.py
RUN touch /__init__.py
WORKDIR /

RUN pip install --no-cache-dir pika
ENTRYPOINT ["/bin/sh"]
