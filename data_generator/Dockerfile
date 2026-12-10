FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir --default-timeout=100 -r requirements.txt

COPY generate_sales.py .

RUN useradd --create-home appuser
USER appuser

ENTRYPOINT ["python", "generate_sales.py"]
