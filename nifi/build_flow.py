#!/usr/bin/env python3
"""Builds the whole NiFi flow through the REST API and exports it to nifi/export/.

    build_flow.py               # build the flow if it does not exist yet (used by scripts/init.sh)
    build_flow.py --replace     # delete the flow with its queued data and build it again
    build_flow.py --export-only # save the current flow, e.g. after changes made in the UI

Properties are written with the names visible in the NiFi UI. The script checks them against the
running NiFi, so a wrong name, value or relationship stops the build with a clear message.
"""
import argparse
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
API = os.environ.get("NIFI_API", "http://nifi:8080/nifi-api")
FLOW_NAME = "Big Data ingest"
CONTEXT_NAME = "bigdata"
TEMPLATE_NAME = "bigdata-ingest"
CLIENT_ID = "bigdata-build-flow"

PARAMETERS = {
    "kafka.brokers": "kafka:9092",
    "topic.gh": "gh-events-filtered",
    "topic.hf": "hf-models-snapshots",
    "topic.dlq": "ingest-dlq",
    "hdfs.config": "/opt/bigdata/hadoop/core-site.xml,/opt/bigdata/hadoop/hdfs-site.xml",
    "hdfs.raw": "/warehouse/raw.db",
    "dir.inbox": "/opt/bigdata/inbox",
    "dir.errors": "/opt/bigdata/errors",
    "dir.config": "/opt/bigdata/config",
    "dir.scripts": "/opt/bigdata/scripts",
    "dir.logs": "/opt/bigdata/logs",
    "dedup.dir": "/opt/nifi/nifi-current/state/dedup",
    "hf.top_pages": "10",  # 10 pages x 1000 models
    "hf.max_recent_pages": "100",
}

# Kafka, HDFS and the API may be down for a while: try again 10 times, waiting longer each time
RETRY = {"count": 10, "penalty": "30 sec", "max_backoff": "10 mins"}


# ---------------------------------------------------------------- REST API

def call(method: str, path: str, body: dict | None = None, raw: bool = False):
    request = urllib.request.Request(
        API + path,
        method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            content = response.read()
    except urllib.error.HTTPError as error:
        raise RuntimeError(f"{method} {path}: {error.code} {error.read().decode(errors='replace')}") from error
    if raw:
        return content
    return json.loads(content) if content else {}


def revision(entity: dict | None = None) -> dict:
    version = entity["revision"].get("version", 0) if entity else 0
    return {"clientId": CLIENT_ID, "version": version}


def wait_until(description: str, check, timeout: int = 180):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(1)
    raise RuntimeError(f"Timeout: {description}")


def wait_for_nifi() -> None:
    def ready() -> bool:
        try:
            call("GET", "/flow/process-groups/root")
            return True
        except (OSError, RuntimeError):
            return False

    wait_until("NiFi does not answer", ready, timeout=600)


# ---------------------------------------------------------------- Building blocks

def load_types(kind: str) -> dict[str, dict]:
    "Maps a short class name to its full type and bundle."
    key = {"processor": "processorTypes", "controller-service": "controllerServiceTypes"}[kind]
    return {t["type"].rsplit(".", 1)[-1]: t for t in call("GET", f"/flow/{kind}-types")[key]}


def resolve_properties(where: str, descriptors: dict, wanted: dict, dynamic: dict) -> dict:
    "Translates UI names of properties and values to the internal ones."
    names = {}
    for name, descriptor in descriptors.items():
        names[name] = name
    for name, descriptor in descriptors.items():
        names.setdefault(descriptor.get("displayName") or name, name)
    resolved = {}
    for label, value in wanted.items():
        if label not in names:
            raise RuntimeError(f"{where}: no property '{label}'. Available: {sorted(names)}")
        name = names[label]
        if isinstance(value, Service):
            resolved[name] = value.id
            continue
        allowed = [item["allowableValue"] for item in descriptors[name].get("allowableValues") or []]
        if allowed and not value.startswith("#{"):
            match = [a["value"] for a in allowed if value in (a["value"], a["displayName"])]
            if not match:
                raise RuntimeError(f"{where}: '{label}' cannot be '{value}'. Allowed: {[a['displayName'] for a in allowed]}")
            value = match[0]
        resolved[name] = value
    return {**resolved, **dynamic}


class Service:
    "A controller service shared by all groups of the flow."

    types: dict[str, dict] = {}

    def __init__(self, group_id: str, kind: str, name: str, properties: dict):
        info = self.types[kind]
        entity = call("POST", f"/process-groups/{group_id}/controller-services", {
            "revision": revision(),
            "component": {"name": name, "type": info["type"], "bundle": info["bundle"]},
        })
        self.id = entity["id"]
        entity = call("PUT", f"/controller-services/{self.id}", {
            "revision": revision(entity),
            "component": {
                "id": self.id,
                "properties": resolve_properties(name, entity["component"]["descriptors"], properties, {}),
            },
        })

        def validated():
            current = call("GET", f"/controller-services/{self.id}")
            return current if current["component"]["validationStatus"] != "VALIDATING" else None

        entity = wait_until(f"validation of {name}", validated)
        if entity["component"]["validationStatus"] != "VALID":
            raise RuntimeError(f"{name}: {entity['component'].get('validationErrors')}")
        call("PUT", f"/controller-services/{self.id}/run-status", {"revision": revision(entity), "state": "ENABLED"})
        wait_until(
            f"enabling {name}",
            lambda: call("GET", f"/controller-services/{self.id}")["component"]["state"] == "ENABLED",
        )


class Group:
    "A process group with its own error output."

    types: dict[str, dict] = {}

    def __init__(self, parent_id: str, name: str, comments: str, context_id: str, position: tuple[int, int]):
        self.name = name
        self.id = create_group(parent_id, name, comments, context_id, position)
        self.processors: dict[str, dict] = {}
        self.used: dict[str, set[str]] = {}
        self.connections = 0

    def add(self, name: str, kind: str, position: tuple[int, int], properties: dict | None = None,
            dynamic: dict | None = None, end: tuple = (), retry: tuple = (), schedule: str | None = None,
            tasks: int = 1, comments: str = "") -> str:
        """Adds a processor. `position` is (column, row), `end` lists relationships that end here,
        `retry` lists relationships that are retried before they go further."""
        info = self.types[kind]
        entity = call("POST", f"/process-groups/{self.id}/processors", {
            "revision": revision(),
            "component": {
                "name": name, "type": info["type"], "bundle": info["bundle"],
                "position": {"x": position[0] * 480.0, "y": position[1] * 220.0},
            },
        })
        where = f"{self.name} / {name}"
        available = {r["name"] for r in entity["component"]["relationships"]}
        config = {
            "properties": resolve_properties(
                where, entity["component"]["config"]["descriptors"], properties or {}, dynamic or {}),
            "autoTerminatedRelationships": list(end),
            "concurrentlySchedulableTaskCount": tasks,
            "comments": comments,
        }
        if schedule:
            config |= {"schedulingStrategy": "TIMER_DRIVEN", "schedulingPeriod": schedule}
        if retry:
            config |= {
                "retriedRelationships": list(retry), "retryCount": RETRY["count"],
                "backoffMechanism": "PENALIZE_FLOWFILE", "maxBackoffPeriod": RETRY["max_backoff"],
                "penaltyDuration": RETRY["penalty"],
            }
        entity = call("PUT", f"/processors/{entity['id']}", {
            "revision": revision(entity), "component": {"id": entity["id"], "config": config},
        })
        # RouteOnAttribute gets relationships from its dynamic properties
        available |= {r["name"] for r in entity["component"]["relationships"]}
        for relationship in (*end, *retry):
            if relationship not in available:
                raise RuntimeError(f"{where}: no relationship '{relationship}'. Available: {sorted(available)}")
        self.processors[name] = entity
        self.used[name] = set(end)
        return name

    def connect(self, source: str, relationships: str | tuple, target: str) -> None:
        relationships = (relationships,) if isinstance(relationships, str) else relationships
        available = {r["name"] for r in self.processors[source]["component"]["relationships"]}
        if not set(relationships) <= available:
            raise RuntimeError(f"{self.name} / {source}: no relationship {set(relationships) - available}")
        call("POST", f"/process-groups/{self.id}/connections", {
            "revision": revision(),
            "component": {
                "source": {"id": self.processors[source]["id"], "groupId": self.id, "type": "PROCESSOR"},
                "destination": {"id": self.processors[target]["id"], "groupId": self.id, "type": "PROCESSOR"},
                "selectedRelationships": list(relationships),
            },
        })
        self.used[source] |= set(relationships)

    def chain(self, *names: str, relationship: str = "success") -> None:
        for source, target in zip(names, names[1:]):
            self.connect(source, relationship, target)

    def check(self) -> None:
        "Every relationship must lead somewhere and every processor must be valid."
        for name, entity in self.processors.items():
            def validated(processor_id=entity["id"]):
                current = call("GET", f"/processors/{processor_id}")
                return current if current["component"]["validationStatus"] != "VALIDATING" else None

            current = wait_until(f"validation of {name}", validated)
            unused = {r["name"] for r in current["component"]["relationships"]} - self.used[name]
            if unused:
                raise RuntimeError(f"{self.name} / {name}: relationships not connected: {sorted(unused)}")
            if current["component"]["validationStatus"] != "VALID":
                raise RuntimeError(f"{self.name} / {name}: {current['component'].get('validationErrors')}")


def create_group(parent_id: str, name: str, comments: str, context_id: str, position: tuple[int, int]) -> str:
    return call("POST", f"/process-groups/{parent_id}/process-groups", {
        "revision": revision(),
        "component": {
            "name": name, "comments": comments, "parameterContext": {"id": context_id},
            "position": {"x": float(position[0]), "y": float(position[1])},
        },
    })["id"]


# ---------------------------------------------------------------- Schemas

def load_schema(name: str, contract: str) -> dict:
    "Reads an Avro schema and makes sure that it has the same fields as the contract."
    schema = json.loads((ROOT / "nifi" / "schemas" / name).read_text(encoding="utf-8"))
    expected = json.loads((ROOT / "contracts" / contract).read_text(encoding="utf-8"))["properties"]
    difference = {field["name"] for field in schema["fields"]} ^ set(expected)
    if difference:
        raise RuntimeError(f"{name} and {contract} have different fields: {sorted(difference)}")
    return schema


def without(schema: dict, *fields: str) -> dict:
    "Partition columns are in the directory names, so they are left out of the Parquet files."
    return {**schema, "fields": [field for field in schema["fields"] if field["name"] not in fields]}


# ---------------------------------------------------------------- The flow

def build(root_id: str) -> str:
    gh_schema = load_schema("gh_events.avsc", "gh-events-filtered.schema.json")
    hf_schema = load_schema("hf_snapshots.avsc", "hf-models-snapshots.schema.json")

    Service.types = load_types("controller-service")
    Group.types = load_types("processor")

    context_id = call("POST", "/parameter-contexts", {
        "revision": revision(),
        "component": {
            "name": CONTEXT_NAME,
            "description": "Addresses and paths used by the flow",
            "parameters": [
                {"parameter": {"name": name, "value": value, "sensitive": False}} for name, value in PARAMETERS.items()
            ],
        },
    })["id"]
    main_id = create_group(root_id, FLOW_NAME, "Built by nifi/build_flow.py", context_id, (0, 0))

    def json_reader(name: str, schema: dict) -> Service:
        return Service(main_id, "JsonTreeReader", name, {
            "Schema Access Strategy": "Use 'Schema Text' Property", "Schema Text": json.dumps(schema)})

    def parquet_writer(name: str, schema: dict) -> Service:
        return Service(main_id, "ParquetRecordSetWriter", name, {
            "Schema Write Strategy": "Do Not Write Schema",
            "Schema Access Strategy": "Use 'Schema Text' Property",
            "Schema Text": json.dumps(schema),
            "Compression Type": "SNAPPY",
        })

    services = {
        "gh_reader": json_reader("GH JSON reader", gh_schema),
        "hf_reader": json_reader("HF JSON reader", hf_schema),
        "any_reader": Service(main_id, "JsonTreeReader", "JSON reader (any schema)", {
            "Schema Access Strategy": "Infer Schema"}),
        "json_writer": Service(main_id, "JsonRecordSetWriter", "JSON writer", {
            "Schema Write Strategy": "Do Not Write Schema",
            "Schema Access Strategy": "Inherit Record Schema",
            "Suppress Null Values": "Never Suppress",
            "Output Grouping": "One Line Per Object",
        }),
        "gh_parquet": parquet_writer("GH Parquet writer", without(gh_schema, "event_type")),
        "hf_parquet": parquet_writer("HF Parquet writer", without(hf_schema, "snapshot_date")),
        "cache_server": Service(main_id, "DistributedMapCacheServer", "Deduplication cache server", {
            "Port": "4557",
            "Maximum Cache Entries": "2000000",
            "Eviction Strategy": "First In, First Out",
            "Persistence Directory": "#{dedup.dir}",
        }),
    }
    services["cache"] = Service(main_id, "DistributedMapCacheClientService", "Deduplication cache", {
        "Server Hostname": "localhost", "Server Port": "4557"})

    groups = [
        build_gh(main_id, context_id, services),
        build_hf(main_id, context_id, services),
        build_storage(main_id, context_id, services),
    ]
    for group in groups:
        group.check()
    return main_id


def add_errors(group: Group, folder: str, position: tuple[int, int]) -> str:
    return group.add("Save to errors", "PutFile", position, {
        "Directory": f"#{{dir.errors}}/{folder}",
        "Conflict Resolution Strategy": "replace",
    }, end=("success", "failure"), comments="NiFi writes the reason to its log (docker compose logs nifi)")


def add_publish(group: Group, services: dict, reader: str, topic: str, key: str, column: int, row: int, errors: str) -> str:
    "Adds: validation against the schema -> topic; invalid records -> ingest-dlq. Returns the first processor."
    kafka = {
        "Kafka Brokers": "#{kafka.brokers}",
        "Use Transactions": "false",  # with transactions, offsets would not equal the number of messages
        "Delivery Guarantee": "Guarantee Replicated Delivery",
        "Compression Type": "lz4",
        "Record Writer": services["json_writer"],
    }
    validate = group.add("Validate schema", "ValidateRecord", (column, row), {
        "Record Reader": services[reader],
        "Record Writer": services["json_writer"],
        "Allow Extra Fields": "false",
        "Strict Type Checking": "true",
    })
    publish = group.add("Publish to Kafka", "PublishKafkaRecord_2_6", (column, row + 1), {
        **kafka, "Topic Name": topic, "Record Reader": services[reader], "Message Key Field": key,
    }, {"enable.idempotence": "true"}, end=("success",), retry=("failure",))
    dlq = group.add("Publish invalid records", "PublishKafkaRecord_2_6", (column + 1, row), {
        **kafka, "Topic Name": "#{topic.dlq}", "Record Reader": services["any_reader"],
    }, {"enable.idempotence": "true"}, end=("success",), retry=("failure",))
    group.connect(validate, "valid", publish)
    group.connect(validate, "invalid", dlq)
    for name in (validate, publish, dlq):
        group.connect(name, "failure", errors)
    return validate


def build_gh(main_id: str, context_id: str, services: dict) -> Group:
    group = Group(main_id, "GitHub to Kafka",
                  "Hourly GH Archive files from inbox/gh: decompress, filter, flatten, validate, publish",
                  context_id, (0, 0))
    errors = add_errors(group, "gh", (2, 2))
    get = group.add("Get hourly file", "GetFile", (0, 0), {
        "Input Directory": "#{dir.inbox}/gh",
        "File Filter": r"[^\.].*\.json\.gz",
        "Keep Source File": "false",
        "Batch Size": "2",
    }, schedule="10 sec", comments="Files come from scripts/gh_archive.py")
    decompress = group.add("Decompress", "CompressContent", (0, 1), {
        "Mode": "decompress", "Compression Format": "gzip"})
    transform = group.add("Filter and flatten events", "ExecuteScript", (0, 2), {
        "Script Engine": "Groovy", "Script File": "#{dir.scripts}/filter_gh_events.groovy",
    }, {
        "families_file": "#{dir.config}/model_families.yaml",
        "bots_file": "#{dir.config}/bots.txt",
        "stats_file": "#{dir.logs}/gh_filter_stats.csv",
    }, tasks=2)
    validate = add_publish(group, services, "gh_reader", "#{topic.gh}", "repo_id", 0, 3, errors)
    group.chain(get, decompress, transform, validate)
    group.connect(decompress, "failure", errors)
    group.connect(transform, "failure", errors)
    return group


def build_hf(main_id: str, context_id: str, services: dict) -> Group:
    group = Group(main_id, "Hugging Face to Kafka",
                  "Daily snapshot from the API: top 10,000 models and models modified in the last 24 hours",
                  context_id, (480, 0))
    errors = add_errors(group, "hf", (2, 3))
    fields = "".join(
        f"&expand%5B%5D={field}"
        for field in ("createdAt", "lastModified", "tags", "likes", "downloads", "downloadsAllTime")
    )
    generators = []
    for column, (mode, sort) in enumerate((("top", "downloads"), ("recent", "lastModified"))):
        generators.append(group.add(f"Every 24 h: {mode} models", "GenerateFlowFile", (column, 0), {}, {
            "hf.mode": mode,
            "hf.page": "1",
            "hf.url": f"https://huggingface.co/api/models?sort={sort}&direction=-1&limit=1000{fields}",
            "hf.since": "${now():toNumber():minus(86400000):format(\"yyyy-MM-dd'T'HH:mm:ss.SSS'Z'\", 'UTC')}",
            "snapshot_date": "${now():format('yyyy-MM-dd', 'UTC')}",
        }, schedule="24 hours", comments="Also runs after every start of NiFi; repeated models are removed later"))
    throttle = group.add("One request per second", "ControlRate", (0, 1), {
        "Rate Control Criteria": "flowfile count", "Maximum Rate": "1", "Time Duration": "1 sec"})
    headers = {"Authorization": "${HF_AUTH_HEADER}"} if os.environ.get("HF_TOKEN") else {}
    download = group.add("Get page of models", "InvokeHTTP", (0, 2), {
        "HTTP Method": "GET",
        "HTTP URL": "${hf.url}",
        "Socket Connect Timeout": "30 secs",
        "Socket Read Timeout": "120 secs",
        "Request User-Agent": "hf-snapshot",
    }, headers, end=("Original",), retry=("Failure", "Retry", "No Retry"))
    flatten = group.add("Flatten models", "ExecuteScript", (0, 3), {
        "Script Engine": "Groovy", "Script File": "#{dir.scripts}/flatten_hf_models.groovy",
    }, {"top_pages": "#{hf.top_pages}", "max_recent_pages": "#{hf.max_recent_pages}"})
    route = group.add("Is there a next page?", "RouteOnAttribute", (-1, 3), {}, {
        "next page": "${hf.next_url:isEmpty():not()}"}, end=("unmatched",))
    following = group.add("Set next page", "UpdateAttribute", (-1, 2), {}, {
        "hf.url": "${hf.next_url}", "hf.page": "${hf.page:plus(1)}"})
    validate = add_publish(group, services, "hf_reader", "#{topic.hf}", "model_id", 0, 4, errors)

    for generator in generators:
        group.connect(generator, "success", throttle)
    group.connect(throttle, "success", download)
    group.connect(throttle, "failure", errors)
    group.connect(download, "Response", flatten)
    group.connect(download, ("Failure", "Retry", "No Retry"), errors)
    group.connect(flatten, "success", validate)
    group.connect(flatten, "success", route)
    group.connect(flatten, "failure", errors)
    group.connect(route, "next page", following)
    group.connect(following, "success", throttle)

    # Snapshots collected by scripts/hf_snapshot.py while NiFi was not running
    get = group.add("Get saved snapshot", "GetFile", (1, 1), {
        "Input Directory": "#{dir.inbox}/hf", "File Filter": r"[^\.].*\.ndjson\.gz", "Keep Source File": "false",
    }, schedule="30 sec", comments="Files come from scripts/hf_snapshot.py --load")
    decompress = group.add("Decompress saved snapshot", "CompressContent", (1, 2), {
        "Mode": "decompress", "Compression Format": "gzip"})
    group.chain(get, decompress, validate)
    group.connect(decompress, "failure", errors)
    return group


def build_storage(main_id: str, context_id: str, services: dict) -> Group:
    group = Group(main_id, "Kafka to HDFS",
                  "Both topics: remove duplicates, group by partition, convert JSON to Parquet, write to HDFS",
                  context_id, (960, 0))
    errors = add_errors(group, "hdfs", (2, 3))
    flows = [
        {
            "label": "GH", "topic": "#{topic.gh}", "consumer": "hdfs-writer-gh",
            "reader": "gh_reader", "parquet": "gh_parquet", "column": 0,
            "key": ("event_id", "/event_id"),
            "partition": {
                "event_date": "substringBefore(/created_at, 'T')",
                "event_type": "/event_type",
                "partition_key": "concat(substringBefore(/created_at, 'T'), '|', /event_type)",
            },
            "directory": "#{hdfs.raw}/gh_events/event_date=${event_date}/event_type=${event_type}",
        },
        {
            "label": "HF", "topic": "#{topic.hf}", "consumer": "hdfs-writer-hf",
            "reader": "hf_reader", "parquet": "hf_parquet", "column": 1,
            # The same model can be in the top list and among the modified ones
            "key": ("model_day", "concat(/snapshot_date, '|', /model_id)"),
            "partition": {"snapshot_date": "/snapshot_date", "partition_key": "/snapshot_date"},
            "directory": "#{hdfs.raw}/hf_snapshots/snapshot_date=${snapshot_date}",
        },
    ]
    for flow in flows:
        label, column = flow["label"], flow["column"]
        records = {"Record Reader": services[flow["reader"]], "Record Writer": services["json_writer"]}
        consume = group.add(f"{label}: read from Kafka", "ConsumeKafkaRecord_2_6", (column, 0), {
            "Kafka Brokers": "#{kafka.brokers}",
            "Topic Name(s)": flow["topic"],
            "Group ID": flow["consumer"],
            "Offset Reset": "earliest",
            "Value Record Reader": services[flow["reader"]],
            "Record Value Writer": services["json_writer"],
        })
        unique = group.add(f"{label}: remove duplicates", "DeduplicateRecord", (column, 1), {
            **records,
            "Deduplication Strategy": "Multiple Files",
            "Distributed Map Cache client": services["cache"],
            "Cache the Entry Identifier": "true",
            "Record Hashing Algorithm": "None",
            "Include Zero Record FlowFiles": "false",
        }, {flow["key"][0]: flow["key"][1]}, end=("duplicate", "original"),
            comments="Not retried on purpose: IDs already saved in the cache would be taken for duplicates")
        partition = group.add(f"{label}: split by partition", "PartitionRecord", (column, 2), records,
                              flow["partition"], end=("original",))
        merge = group.add(f"{label}: merge small batches", "MergeRecord", (column, 3), {
            **records,
            "Correlation Attribute Name": "partition_key",
            "Minimum Number of Records": "100000",
            "Maximum Number of Records": "200000",
            "Max Bin Age": "5 min",
            "Maximum Number of Bins": "800",  # the backfill has up to 92 days x 7 event types
        }, end=("original",))
        convert = group.add(f"{label}: convert JSON to Parquet", "ConvertRecord", (column, 4), {
            "Record Reader": services[flow["reader"]], "Record Writer": services[flow["parquet"]]})
        rename = group.add(f"{label}: set file name", "UpdateAttribute", (column, 5), {}, {
            "filename": "part-${UUID()}.parquet"})
        put = group.add(f"{label}: write to HDFS", "PutHDFS", (column, 6), {
            "Hadoop Configuration Resources": "#{hdfs.config}",
            "Directory": flow["directory"],
            "Conflict Resolution Strategy": "fail",
        }, end=("success",), retry=("failure",))

        group.connect(consume, "success", unique)
        group.connect(unique, "non-duplicate", partition)
        group.connect(partition, "success", merge)
        group.connect(merge, "merged", convert)
        group.chain(convert, rename, put)
        group.connect(consume, "parse.failure", errors)
        for name in (unique, partition, merge, convert, put):
            group.connect(name, "failure", errors)
    return group


# ---------------------------------------------------------------- Start, delete, export

def find_flow(root_id: str) -> dict | None:
    groups = call("GET", f"/process-groups/{root_id}/process-groups")["processGroups"]
    return next((group for group in groups if group["component"]["name"] == FLOW_NAME), None)


def set_state(group_id: str, state: str) -> None:
    call("PUT", f"/flow/process-groups/{group_id}", {"id": group_id, "state": state})


def delete_flow(root_id: str) -> None:
    flow = find_flow(root_id)
    if flow:
        group_id = flow["id"]
        set_state(group_id, "STOPPED")

        def stopped() -> bool:
            status = call("GET", f"/flow/process-groups/{group_id}/status?recursive=true")
            return status["processGroupStatus"]["aggregateSnapshot"]["activeThreadCount"] == 0

        wait_until("stopping the flow", stopped)
        drop = call("POST", f"/process-groups/{group_id}/empty-all-connections-requests")["dropRequest"]
        path = f"/process-groups/{group_id}/empty-all-connections-requests/{drop['id']}"
        wait_until("emptying the queues", lambda: call("GET", path)["dropRequest"]["finished"])
        call("DELETE", path)

        call("PUT", f"/flow/process-groups/{group_id}/controller-services", {"id": group_id, "state": "DISABLED"})

        def disabled() -> bool:
            services = call("GET", f"/flow/process-groups/{group_id}/controller-services")["controllerServices"]
            return all(service["component"]["state"] == "DISABLED" for service in services)

        wait_until("disabling the services", disabled)
        flow = call("GET", f"/process-groups/{group_id}")
        call("DELETE", f"/process-groups/{group_id}?version={flow['revision']['version']}&clientId={CLIENT_ID}")
    for context in call("GET", "/flow/parameter-contexts")["parameterContexts"]:
        if context["component"]["name"] == CONTEXT_NAME:
            version = context["revision"]["version"]
            call("DELETE", f"/parameter-contexts/{context['id']}?version={version}&clientId={CLIENT_ID}")


def export_flow(root_id: str) -> None:
    "Saves the flow definition (JSON) and the NiFi template (XML)."
    flow = find_flow(root_id)
    if not flow:
        raise RuntimeError(f"There is no group '{FLOW_NAME}'")
    target = ROOT / "nifi" / "export"
    target.mkdir(parents=True, exist_ok=True)

    definition = json.loads(call("GET", f"/process-groups/{flow['id']}/download", raw=True))
    (target / "bigdata-ingest.json").write_text(json.dumps(definition, indent=2) + "\n", encoding="utf-8")

    for template in call("GET", "/flow/templates")["templates"]:
        if template["template"]["name"] == TEMPLATE_NAME:
            call("DELETE", f"/templates/{template['id']}")
    flow = find_flow(root_id)
    snippet = call("POST", "/snippets", {"snippet": {
        "parentGroupId": root_id, "processGroups": {flow["id"]: revision(flow)}}})["snippet"]
    template = call("POST", f"/process-groups/{root_id}/templates", {
        "name": TEMPLATE_NAME, "description": "Built by nifi/build_flow.py", "snippetId": snippet["id"]})["template"]
    (target / "bigdata-ingest-template.xml").write_bytes(call("GET", f"/templates/{template['id']}/download", raw=True))
    print(f"Flow exported to {target.relative_to(ROOT)}/")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--replace", action="store_true", help="delete the flow and build it again")
    mode.add_argument("--export-only", action="store_true", help="only save the current flow")
    args = parser.parse_args()

    wait_for_nifi()
    root_id = call("GET", "/flow/process-groups/root")["processGroupFlow"]["id"]
    if args.export_only:
        export_flow(root_id)
        return 0
    if find_flow(root_id) and not args.replace:
        print(f"Flow '{FLOW_NAME}' already exists, nothing to do (use --replace to rebuild it)")
        return 0

    delete_flow(root_id)
    try:
        main_id = build(root_id)
    except Exception as error:
        print(f"Build failed, removing the unfinished flow. Reason: {error}", file=sys.stderr)
        # A half-built flow would be taken for a finished one on the next run
        delete_flow(root_id)
        raise
    # Exported before the start, so the template has all processors stopped
    export_flow(root_id)
    set_state(main_id, "RUNNING")
    print(f"Flow '{FLOW_NAME}' built and started")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except RuntimeError as error:
        # NiFi answers can be long; the first lines say what is wrong
        sys.exit(re.sub(r"\s+", " ", str(error))[:3000])
