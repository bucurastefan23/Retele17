FROM python:3.12-slim

RUN apt-get update && apt-get install -y \
    iproute2 \
    iputils-ping \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Creăm directoarele de lucru în container
RUN mkdir -p /app/server_dir /app/client1_dir /app/client2_dir

# Comanda de fallback
CMD ["python", "-u", "server.py"]