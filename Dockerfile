# Fog node / sensor simulator image (select via command)
FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY config.yaml .
COPY sensors/ sensors/
COPY fog/ fog/

# default: fog node; compose overrides command for the simulator
CMD ["python", "-u", "fog/fog_node.py", "--config", "config.yaml"]
