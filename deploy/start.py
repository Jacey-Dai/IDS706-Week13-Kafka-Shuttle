"""Run the same demo pipeline in a single container for web-service hosting."""

import os
from pathlib import Path
import signal
import subprocess
import sys
import time

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient

KAFKA = Path("/opt/kafka/bin")
CONFIG = "deploy/kafka.properties"


def main():
    processes = []

    def launch(*command, **options):
        process = subprocess.Popen(command, **options)
        processes.append(process)
        return process

    def stop(_signal, _frame):
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        launch("streamlit", "run", "dashboard.py", "--server.address=0.0.0.0",
               "--server.port=" + os.getenv("PORT", "8501"), "--server.headless=true",
               "--browser.gatherUsageStats=false")
        env = dict(os.environ, LOG_DIR="/var/lib/shuttle/logs", KAFKA_HEAP_OPTS="-Xms64m -Xmx120m",
                   KAFKA_JVM_PERFORMANCE_OPTS="-server -XX:+UseSerialGC -XX:ActiveProcessorCount=2 -Xss512k")
        subprocess.run(
            [KAFKA / "kafka-storage.sh", "format", "--ignore-formatted",
             "--cluster-id", "50K5gX4pQ16TEj7mBts0iQ", "--config", CONFIG],
            check=True, env=env,
        )
        broker = launch(KAFKA / "kafka-server-start.sh", CONFIG, env=env)
        client = AdminClient({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
                              "log_level": 0})
        deadline = time.monotonic() + 100
        while True:
            if broker.poll() is not None:
                raise RuntimeError(f"Kafka exited with code {broker.returncode}")
            try:
                if client.list_topics(timeout=2).brokers:
                    break
            except KafkaException as error:
                if time.monotonic() >= deadline:
                    raise RuntimeError("Kafka did not become ready") from error
            time.sleep(1)

        launch(sys.executable, "producer.py")
        launch(sys.executable, "consumer.py", "archive")
        launch(sys.executable, "consumer.py", "analytics")

        while True:
            for process in processes:
                if process.poll() is not None:
                    raise RuntimeError(f"{process.args} exited with code {process.returncode}")
            time.sleep(1)
    finally:
        for process in reversed(processes):
            if process.poll() is None:
                process.terminate()
        for process in reversed(processes):
            try:
                process.wait(timeout=8)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


if __name__ == "__main__":
    main()
