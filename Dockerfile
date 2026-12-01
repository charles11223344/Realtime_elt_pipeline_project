FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY constraints.txt requirements.txt ./
RUN python -m pip install --no-cache-dir -c constraints.txt -r requirements.txt

COPY shared/ ./shared/
COPY api/ ./api/
COPY lambda_fn/ ./lambda_fn/
COPY models/ ./models/
COPY scripts/start_api.py ./scripts/start_api.py

RUN useradd --create-home --shell /bin/bash appuser
USER appuser

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
    CMD python -c "import os, urllib.request; from scripts.start_api import parse_port; port = parse_port(os.environ.get('PORT')); urllib.request.urlopen(f'http://127.0.0.1:{port}/health/ready', timeout=3).close()"

CMD ["python", "scripts/start_api.py"]
