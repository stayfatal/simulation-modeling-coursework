FROM python:3.12-slim
WORKDIR /work
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY research.py research_calibrated.py /work/
COPY experiments /work/experiments
