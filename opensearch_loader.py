#!/usr/bin/env python3
"""
Load OpenSearch indices from a Bolt graph database (Memgraph or Neo4j).

`opensearch_loader(argList)` is called by the Prefect flow; `main()` allows local runs.
"""

import argparse
import os
import re
from typing import Optional

import boto3
import yaml
from opensearchpy import AWSV4SignerAuth, OpenSearch, RequestsHttpConnection
from opensearchpy.helpers import streaming_bulk
from neo4j import GraphDatabase

from bento.common.utils import get_logger, print_config
from os_loader_schema import (
    DESCRIPTION,
    ENUM,
    ModelSchema,
    PROP_ENUM,
    PROP_TYPE,
    PROPERTIES,
    REQUIRED,
)
from os_loader_props import Props

logger = get_logger("OpenSearch Loader")
OPENSEARCH_DATA = "opensearch_data"


def _normalize_mapping(raw_mapping):
    """Return an OpenSearch `properties` map from either mapping format.

    Grouped: key is a field type, value is a list of field paths (dot-notation for sub-fields).
    Per-field: key is a field name, value is its mapping config.
    """
    if not isinstance(raw_mapping, dict):
        return raw_mapping
    properties = {}
    for key, value in raw_mapping.items():
        if isinstance(value, list):
            for field_path in value:
                if isinstance(field_path, str):
                    _assign_field_type(properties, field_path.split("."), key)
        else:
            properties[key] = value
    return properties


def _assign_field_type(properties, path_parts, field_type):
    head = path_parts[0]
    if len(path_parts) == 1:
        existing = properties.get(head)
        if isinstance(existing, dict):
            existing.setdefault("type", field_type)
        else:
            properties[head] = {"type": field_type}
        return
    node = properties.get(head)
    if not isinstance(node, dict):
        node = {"properties": {}}
        properties[head] = node
    else:
        node.setdefault("properties", {})
    _assign_field_type(node["properties"], path_parts[1:], field_type)


def _top_level_fields(raw_mapping):
    """Return the top-level document field names for either mapping format."""
    if not isinstance(raw_mapping, dict):
        return []
    names = []
    for key, value in raw_mapping.items():
        candidates = (
            [p.split(".", 1)[0] for p in value if isinstance(p, str)]
            if isinstance(value, list)
            else [key]
        )
        for name in candidates:
            if name not in names:
                names.append(name)
    return names


def _get_cypher_queries(index):
    cypher_queries = index.get("cypher_queries")
    if cypher_queries is not None:
        return cypher_queries
    query = index.get("cypher_query") or index.get("query")
    if query is not None:
        return [{"query": query}]
    # Memgraph-style indices wrap the query in an `initial_query` block
    initial_query = index.get("initial_query")
    if isinstance(initial_query, dict) and initial_query.get("query"):
        return [initial_query]
    return None


class ESLoader:
    def __init__(
        self,
        es_host,
        graph_driver,
        aws_session: Optional[boto3.Session] = None,
        region: str = "us-east-1",
    ):
        self.graph_driver = graph_driver
        self.model = None
        timeout_seconds = 60
        if "amazonaws.com" in es_host:
            session = aws_session or boto3.Session()
            awsauth = AWSV4SignerAuth(session.get_credentials(), region, "es")
            self.es_client = OpenSearch(
                hosts=[es_host],
                http_auth=awsauth,
                use_ssl=True,
                verify_certs=True,
                connection_class=RequestsHttpConnection,
                timeout=timeout_seconds,
            )
        else:
            self.es_client = OpenSearch(hosts=[es_host], timeout=timeout_seconds)

    def create_index(self, index_name, mapping):
        return self.es_client.indices.create(
            index=index_name,
            body={
                "settings": {
                    "number_of_shards": 1,
                    "index.mapping.nested_objects.limit": 100000,
                },
                "mappings": {"properties": _normalize_mapping(mapping)},
            },
            ignore=400,
        )

    def delete_index(self, index_name):
        return self.es_client.indices.delete(index=index_name, ignore_unavailable=True)

    def get_data(
        self, cypher_query: str, fields, skip: int = 0, limit: int = 10_000_000
    ):
        """Yield one document per graph record for streaming_bulk."""
        with self.graph_driver.session() as session:
            result = session.run(cypher_query, {"skip": skip, "limit": limit})
            for record in result:
                keys = list(record.keys())
                if len(keys) == 1 and keys[0].lower() == OPENSEARCH_DATA.lower():
                    record = record[keys[0]]
                # Fields missing from the query result are indexed as null
                yield {key: record.get(key) for key in fields}

    def recreate_index(self, index_name, mapping):
        logger.info(f'Deleting old index: "{index_name}"')
        logger.info(self.delete_index(index_name))
        logger.info(f'Creating index: "{index_name}"')
        logger.info(self.create_index(index_name, mapping))

    def load(self, index_name, mapping, cypher_queries):
        self.recreate_index(index_name, mapping)
        logger.info("Indexing data from the graph database")
        doc_fields = _top_level_fields(mapping)
        total_successes = 0
        total_documents = 0
        for i, cypher_query in enumerate(cypher_queries):
            query = cypher_query.get("query")
            if query is None:
                raise Exception(f"A query entry is missing for {index_name}")
            page_size = cypher_query.get("page_size") or 0
            logger.info(f"Executing index query {i + 1}/{len(cypher_queries)}")
            if page_size > 0:
                logger.info(f"Page size is set to {page_size}")
                skip = 0
                total = page_size
                while total == page_size:
                    successes, total = self.bulk_load(
                        index_name,
                        self.get_data(query, doc_fields, skip=skip, limit=page_size),
                    )
                    total_successes += successes
                    total_documents += total
                    logger.info(
                        f"Indexing in progress: successfully indexed "
                        f"{total_successes}/{total_documents} documents"
                    )
                    skip += page_size
            else:
                logger.info("Pagination is disabled")
                successes, documents = self.bulk_load(
                    index_name, self.get_data(query, doc_fields)
                )
                total_successes += successes
                total_documents += documents
        logger.info(
            f"Indexing completed: successfully indexed "
            f"{total_successes}/{total_documents} documents"
        )
        return total_successes

    def bulk_load(self, index_name, data):
        successes = 0
        total = 0
        for ok, _ in streaming_bulk(
            client=self.es_client,
            index=index_name,
            actions=data,
            max_retries=2,
            initial_backoff=10,
            max_backoff=20,
            max_chunk_bytes=10485760,
        ):
            total += 1
            successes += 1 if ok else 0
        return successes, total

    def load_about_page(self, index_name, mapping, file_name):
        logger.info("Indexing content from about page")
        if not os.path.isfile(file_name):
            raise Exception(f'"{file_name}" is not a file!')
        self.recreate_index(index_name, mapping)
        with open(file_name) as file_obj:
            about_file = yaml.safe_load(file_obj)
            for page in about_file:
                logger.info(f'Indexing about page "{page["page"]}"')
                self.index_data(index_name, page, f'page{page["page"]}')

    def read_model(self, model_files, prop_file):
        for file_name in model_files:
            if not os.path.isfile(file_name):
                raise Exception(f'"{file_name}" is not a file!')
        if not os.path.isfile(prop_file):
            raise Exception(f'"{prop_file}" is not a file!')
        self.model = ModelSchema(model_files, Props(prop_file))

    def load_model(self, index_name, mapping, subtype):
        logger.info("Indexing data model")
        if not self.model:
            logger.warning(
                f"Data model is not loaded, {index_name} will not be loaded!"
            )
            return 0
        self.recreate_index(index_name, mapping)
        successes, total = self.bulk_load(index_name, self.get_model_data(subtype))
        logger.info(f"Model indexing completed: {successes}/{total} documents")
        return successes

    def get_model_data(self, subtype):
        for node_name, obj in self.model.nodes.items():
            props = obj[PROPERTIES]
            if subtype == "node":
                yield {
                    "type": "node",
                    "node": node_name,
                    "node_name": node_name,
                    "node_kw": node_name,
                }
                continue
            for prop_name, prop in props.items():
                # Skip relationship-based properties
                if "@relation" in props[prop_name][PROP_TYPE]:
                    continue
                if subtype == "property":
                    yield {
                        "type": "property",
                        "node": node_name,
                        "node_name": node_name,
                        "property": prop_name,
                        "property_name": prop_name,
                        "property_kw": prop_name,
                        "property_description": prop.get(DESCRIPTION, ""),
                        "property_required": prop.get(REQUIRED, False),
                        "property_type": PROP_ENUM if ENUM in prop else prop[PROP_TYPE],
                    }
                elif subtype == "value" and ENUM in prop:
                    for value in prop[ENUM]:
                        yield {
                            "type": "value",
                            "node": node_name,
                            "node_name": node_name,
                            "property": prop_name,
                            "property_name": prop_name,
                            "property_description": prop.get(DESCRIPTION, ""),
                            "property_required": prop.get(REQUIRED, False),
                            "property_type": PROP_ENUM,
                            "value": value,
                            "value_kw": value,
                        }

    def index_data(self, index_name, document, doc_id):
        self.es_client.index(index=index_name, body=document, id=doc_id)


def _validate_cypher_queries(cypher_queries):
    if type(cypher_queries) is not list:
        raise Exception(
            'No query found: expected "cypher_queries", "cypher_query", "query", or "initial_query"'
        )
    for i, cypher_query in enumerate(cypher_queries):
        if type(cypher_query) is not dict:
            raise Exception(
                'Each entry in the "cypher_queries" list must be a dict with a "query" property'
            )
        query = cypher_query.get("query")
        if query is None:
            raise Exception(
                'The required property "query" is missing from a "cypher_queries" entry'
            )
        page_size = cypher_query.get("page_size")
        if not _check_query_for_pagination(query):
            logger.warning(
                f"Pagination parameters are missing from query entry {i + 1}, "
                f"pagination will be disabled for this query"
            )
            cypher_query["page_size"] = 0
        elif page_size is None:
            logger.warning(
                f"The page_size property is missing from query entry {i + 1}, "
                f"pagination will be disabled for this query"
            )
            cypher_query["page_size"] = 0


def _check_query_for_pagination(query: str):
    return (
        re.search(r"skip\s*\$skip\s*limit\s*\$limit", query, re.IGNORECASE) is not None
    )


def opensearch_loader(argList: dict):
    """
    Expected keys in argList:
        indices_file   : path to the indices YAML
        es_host        : OpenSearch host
        graph_uri      : bolt://host:port
        graph_user     : database username
        graph_password : database password
        region         : AWS region (default us-east-1)
        aws_session    : optional boto3.Session used to sign OpenSearch requests
        about_file     : optional path (needed only for type=about_file indices)
        model_files    : optional list of paths (needed only for type=model indices)
        prop_file      : optional path (needed only for type=model indices)
        indices_filter : optional list of index names to load (default: all)
    """
    with open(argList["indices_file"]) as f:
        indices_yaml = yaml.safe_load(f)
    # Neo4j-era files use "Indices"; the Memgraph-era file uses "indices"
    indices = indices_yaml.get("Indices") or indices_yaml.get("indices") or []

    indices_filter = argList.get("indices_filter") or []
    if indices_filter:
        indices = [i for i in indices if i.get("index_name") in indices_filter]
        logger.info(f"Filtering to indices: {indices_filter}")

    graph_driver = GraphDatabase.driver(
        argList["graph_uri"],
        auth=(argList["graph_user"], argList["graph_password"]),
        encrypted=False,
    )

    loader = ESLoader(
        es_host=argList["es_host"],
        graph_driver=graph_driver,
        aws_session=argList.get("aws_session"),
        region=argList.get("region", "us-east-1"),
    )

    load_model = False
    if argList.get("model_files") and argList.get("prop_file"):
        loader.read_model(argList["model_files"], argList["prop_file"])
        load_model = True

    summary = {}
    try:
        for index in indices:
            index_name = index.get("index_name")
            summary[index_name] = "ERROR!"
            logger.info(f'Begin loading index: "{index_name}"')
            try:
                index_type = index.get("type", "neo4j")
                if index_type == "neo4j":
                    cypher_queries = _get_cypher_queries(index)
                    _validate_cypher_queries(cypher_queries)
                    summary[index_name] = loader.load(
                        index_name, index["mapping"], cypher_queries
                    )
                elif index_type == "about_file":
                    if argList.get("about_file"):
                        loader.load_about_page(
                            index_name, index["mapping"], argList["about_file"]
                        )
                        summary[index_name] = "Loaded Successfully"
                    else:
                        logger.warning(
                            f'"about_file" not provided, {index_name} will not be loaded!'
                        )
                elif index_type == "model":
                    if load_model and "subtype" in index:
                        loader.load_model(
                            index_name, index["mapping"], index["subtype"]
                        )
                        summary[index_name] = "Loaded Successfully"
                    else:
                        logger.warning(
                            f'"model_files"/"prop_file" not provided, '
                            f"{index_name} will not be loaded!"
                        )
                elif index_type == "external":
                    logger.info(
                        "External data index created - loading will be done via data retriever service"
                    )
                    loader.create_index(index_name, index["mapping"])
                    summary[index_name] = "Index created or already exists"
                else:
                    logger.error(f'Unknown index type: "{index_type}"')
            except Exception as ex:
                logger.error(f'There is an error while loading "{index_name}"')
                logger.error(ex)
    finally:
        graph_driver.close()

    logger.info("Index loading summary:")
    for index_name, status in summary.items():
        logger.info(f"{index_name}: {status}")

    return summary


def main():
    parser = argparse.ArgumentParser(
        description="Load data from Memgraph/Neo4j to OpenSearch"
    )
    parser.add_argument("indices_file", type=str, help="Path to indices YAML")
    parser.add_argument(
        "config_file", type=argparse.FileType("r"), help="Loader configuration YAML"
    )
    args = parser.parse_args()

    config = yaml.safe_load(args.config_file)["Config"]
    print_config(logger, config)

    opensearch_loader(
        {
            "indices_file": args.indices_file,
            "es_host": config["es_host"],
            "graph_uri": config["neo4j_uri"],
            "graph_user": config.get("neo4j_user", ""),
            "graph_password": config.get("neo4j_password", ""),
            "about_file": config.get("about_file"),
            "model_files": config.get("model_files"),
            "prop_file": config.get("prop_file"),
            "region": config.get("region", "us-east-1"),
            "indices_filter": config.get("indices_list"),
        }
    )


if __name__ == "__main__":
    main()
