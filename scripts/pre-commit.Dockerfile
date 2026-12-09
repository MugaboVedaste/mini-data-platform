FROM python:3.12
RUN pip install --no-cache-dir --default-timeout=100 pre-commit \
    && git config --global --add safe.directory /src
WORKDIR /src
