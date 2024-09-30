FROM rabbitmq-python-base:0.0.1

COPY filter.py /root/filter.py
CMD /root/filter.py