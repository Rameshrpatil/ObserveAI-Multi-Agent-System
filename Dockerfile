FROM python:3.10-slim

WORKDIR /app

# Install dependencies first for layer caching
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy source code
COPY . .

# Set pythonpath so src module is discoverable
ENV PYTHONPATH=/app/src

# Default command starts the daemon
CMD ["python", "-m", "observeai.cli.main", "--start"]
