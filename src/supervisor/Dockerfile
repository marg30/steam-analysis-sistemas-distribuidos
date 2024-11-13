FROM python:3.7-alpine
RUN apk update
RUN apk add docker
RUN pip3 install pika
COPY src/common /common
COPY src/node /node
COPY src/mom /mom
COPY src/supervisor/ /
ENTRYPOINT ["/bin/sh"]
