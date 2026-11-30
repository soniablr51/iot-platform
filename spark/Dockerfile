FROM apache/spark:3.5.0-python3

USER root
RUN pip install --no-cache-dir pymongo==4.6.3 && \
    mkdir -p /home/spark/.ivy2 /tmp/.ivy2 /checkpoints && \
    chown -R 185:185 /home/spark /tmp/.ivy2 /checkpoints

WORKDIR /opt/spark/work-dir
COPY --chown=185:185 jobs/ ./jobs/

USER 185