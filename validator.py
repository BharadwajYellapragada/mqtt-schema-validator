#!/usr/bin/env python3
"""Validate MQTT messages against JSON schemas. Subscribes to topics and reports violations."""

import json
import argparse
import sys
from pathlib import Path

import paho.mqtt.client as mqtt
import jsonschema


def load_schema(schema_path: str) -> dict:
    with open(schema_path) as f:
        return json.load(f)


def load_topic_map(map_path: str) -> dict:
    """Load topic -> schema_file mapping from JSON config."""
    with open(map_path) as f:
        return json.load(f)


def build_validator(schema: dict):
    return jsonschema.Draft7Validator(schema)


class MQTTSchemaValidator:
    def __init__(self, host, port, topic_map: dict, schema_dir: str, verbose: bool = False):
        self.topic_map = topic_map
        self.schema_dir = Path(schema_dir)
        self.verbose = verbose
        self.validators = {}
        self.stats = {"valid": 0, "invalid": 0, "unknown": 0}

        for topic, schema_file in topic_map.items():
            schema = load_schema(self.schema_dir / schema_file)
            self.validators[topic] = build_validator(schema)

        self.client = mqtt.Client()
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message
        self.client.connect(host, port, 60)

    def _on_connect(self, client, userdata, flags, rc):
        print(f"Connected (rc={rc})")
        for topic in self.topic_map:
            client.subscribe(topic)
            print(f"  Subscribed: {topic}")

    def _on_message(self, client, userdata, msg):
        topic = msg.topic
        try:
            payload = json.loads(msg.payload.decode())
        except json.JSONDecodeError as e:
            print(f"[INVALID JSON] {topic}: {e}")
            self.stats["invalid"] += 1
            return

        validator = self._find_validator(topic)
        if validator is None:
            self.stats["unknown"] += 1
            if self.verbose:
                print(f"[UNKNOWN] {topic}")
            return

        errors = list(validator.iter_errors(payload))
        if errors:
            self.stats["invalid"] += 1
            print(f"[FAIL] {topic}")
            for e in errors:
                print(f"  - {e.json_path}: {e.message}")
        else:
            self.stats["valid"] += 1
            if self.verbose:
                print(f"[OK] {topic}")

    def _find_validator(self, topic: str):
        if topic in self.validators:
            return self.validators[topic]
        # wildcard match: topic_map key with # or +
        for pattern, validator in self.validators.items():
            if mqtt.topic_matches_sub(pattern, topic):
                return validator
        return None

    def run(self):
        try:
            self.client.loop_forever()
        except KeyboardInterrupt:
            print(f"\nStats: {self.stats}")
            self.client.disconnect()


def main():
    parser = argparse.ArgumentParser(description="Validate MQTT messages against JSON schemas")
    parser.add_argument("--host", default="localhost", help="MQTT broker host")
    parser.add_argument("--port", type=int, default=1883, help="MQTT broker port")
    parser.add_argument("--map", required=True, help="Path to topic->schema map JSON file")
    parser.add_argument("--schema-dir", default=".", help="Directory containing schema files")
    parser.add_argument("--verbose", action="store_true", help="Print valid messages too")
    args = parser.parse_args()

    topic_map = load_topic_map(args.map)
    v = MQTTSchemaValidator(args.host, args.port, topic_map, args.schema_dir, args.verbose)
    v.run()


if __name__ == "__main__":
    main()
