FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates bash python3 nodejs && rm -rf /var/lib/apt/lists/* \
 && useradd -m -u 1000 -s /bin/bash lamp && install -d -o lamp -g lamp /home/lamp/workspace
COPY session.py /opt/lamp/
USER 1000:1000
WORKDIR /home/lamp/workspace
CMD ["sleep", "infinity"]
