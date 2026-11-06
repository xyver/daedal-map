FROM python:3.12-slim

WORKDIR /app

# Copy requirements first for caching
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
# DuckDB extensions are installed with the pinned engine at build time; the
# runtime only LOADs them (never INSTALL on a request).
RUN python -c "import duckdb; c = duckdb.connect(); c.execute('INSTALL httpfs'); c.execute('INSTALL spatial')"

# Copy application code
COPY . .

# Expose port
EXPOSE 8000

# Start command - Railway sets PORT env var
CMD uvicorn app:app --host 0.0.0.0 --port ${PORT:-8000}
