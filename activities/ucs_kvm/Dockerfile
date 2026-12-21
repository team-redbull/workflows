# ucs-kvm activity worker "limb" image. Build from the REPO ROOT so shared/ is in context:
#   docker build -f activities/ucs_kvm/Dockerfile -t ucs-kvm-worker:dev .
# The headless Chromium is NOT in this image: it runs as a sidecar (the chart's
# `browser` container), from a Chromium image of its own.
FROM python:3.12-slim

WORKDIR /app

COPY activities/ucs_kvm/requirements.txt /app/activities/ucs_kvm/requirements.txt
RUN pip install --no-cache-dir -r /app/activities/ucs_kvm/requirements.txt

COPY shared/ /app/shared/
COPY activities/ /app/activities/

ENV PYTHONPATH=/app
CMD ["python", "-m", "activities.ucs_kvm.worker_init"]
