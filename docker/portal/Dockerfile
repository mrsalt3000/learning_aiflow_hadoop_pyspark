FROM python:3.9-slim-bullseye

ARG PIP_INDEX_URL=https://pypi.org/simple

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

COPY portal/requirements.txt /app/requirements.txt
RUN set -eux; \
    ok=0; \
    for attempt in $(seq 1 10); do \
      echo "[pip] portal attempt ${attempt}"; \
      if pip install --no-cache-dir --index-url "${PIP_INDEX_URL}" \
           --retries 5 --timeout 60 -r /app/requirements.txt; then ok=1; break; fi; \
      sleep 15; \
    done; \
    [ "$ok" = "1" ]; \
    pip check

COPY portal/app.py portal/content.py portal/theory.py /app/
COPY portal/templates /app/templates
COPY portal/static /app/static

EXPOSE 8000
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
