FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    iproute2 \
    tcpdump \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY p2pnode ./p2pnode
COPY experiments ./experiments
COPY tests ./tests
COPY pyproject.toml ./

RUN mkdir -p /state

EXPOSE 9000

CMD ["python", "-m", "p2pnode"]