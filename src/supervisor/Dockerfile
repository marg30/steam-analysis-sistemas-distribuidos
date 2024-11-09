FROM python:3.9-alpine
# FROM python:3.9-alpine
RUN apk update
RUN apk add docker
COPY src/common /common
COPY src/node /node
COPY src/supervisor/ /
ENTRYPOINT ["/bin/sh"]
