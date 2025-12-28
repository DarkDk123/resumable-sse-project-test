FROM python:3.11-slim

WORKDIR /app

# Install system dependencies for hiredis
RUN apt-get update && apt-get install -y gcc python3-dev && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install uv \
    && uv pip install --no-cache-dir -r requirements.txt --system

COPY . .

# Run with uvicorn. Note: 1 worker is best for 512MB to avoid memory fragmentation
CMD ["uvicorn", "src.main:app", "--host", "0.0.0.0", "--port", "8000", "--reload"]