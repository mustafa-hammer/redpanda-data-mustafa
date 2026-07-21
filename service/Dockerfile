FROM python:3.12.13-slim

WORKDIR /app

# Install deps first so the layer caches independently of code changes.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# -u: unbuffered stdout so logs stream to `docker compose logs` in real time.
CMD ["python", "-u", "worker.py"]
