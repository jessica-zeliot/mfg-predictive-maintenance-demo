"""Kafka connection settings, read only from environment variables.

Condense injects the workspace's Kafka settings into every custom
application through the ENVs panel. The names differ between workspaces,
so this module accepts the common spellings and lets you map anything else
in the ENVs panel.
"""
import json
import os
import socket


def env(*names, default=None):
    for n in names:
        v = os.getenv(n)
        if v not in (None, ""):
            return v
    return default


def kafka_conf(**extra):
    conf = {
        "bootstrap.servers": env("KAFKA_BROKERS", "KAFKA_BOOTSTRAP", "KAFKA_BOOTSTRAP_SERVERS",
                                 "BOOTSTRAP_SERVERS", default="localhost:9092"),
        "client.id": env("CLIENT_ID", default=socket.gethostname()),
    }
    user = env("KAFKA_USERNAME", "KAFKA_SASL_USERNAME", "SASL_USERNAME", default="")
    password = env("KAFKA_PASSWORD", "KAFKA_SASL_PASSWORD", "SASL_PASSWORD", default="")
    mech = env("KAFKA_SASL_MECHANISM", "SASL_MECHANISM")
    proto = env("KAFKA_SECURITY_PROTOCOL", "SECURITY_PROTOCOL")
    if user and not mech:
        mech = "SCRAM-SHA-512"            # Condense workspace Kafka
    if mech and not proto:
        proto = "SASL_PLAINTEXT"
    if proto:
        conf["security.protocol"] = proto
    if mech:
        conf["sasl.mechanism"] = mech
        conf["sasl.username"] = user
        conf["sasl.password"] = password
    conf.update(extra)
    return conf


def ensure_topics(names, partitions=3):
    """Create any missing topics. Harmless if they exist or creation is not allowed."""
    try:
        from confluent_kafka.admin import AdminClient, NewTopic
        admin = AdminClient(kafka_conf())
        have = set(admin.list_topics(timeout=15).topics)
        new = [NewTopic(n, num_partitions=partitions, replication_factor=-1)
               for n in dict.fromkeys(names) if n and n not in have]
        for _, f in (admin.create_topics(new).items() if new else []):
            try:
                f.result()
            except Exception as e:  # noqa: BLE001
                print(f"topic: {e}", flush=True)
    except Exception as e:  # noqa: BLE001
        print(f"topic check skipped: {e}", flush=True)


def topics(*names, default=None):
    """A topic env var may hold one topic or a comma-separated list."""
    raw = env(*names, default=default) or ""
    return [t.strip() for t in raw.split(",") if t.strip()]


def dumps(obj):
    return json.dumps(obj, separators=(",", ":")).encode()
