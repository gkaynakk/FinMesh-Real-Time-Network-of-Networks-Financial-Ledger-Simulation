FROM apache/spark:3.5.7

USER root

RUN mkdir -p /opt/finmesh/spark/jobs \
    /opt/finmesh/data/historical \
    && chown -R spark:spark /opt/finmesh

USER spark