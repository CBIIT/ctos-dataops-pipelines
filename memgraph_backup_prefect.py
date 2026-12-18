from prefect import flow
from typing import Literal
from neo4j_summary import neo4j_summary
from neo4j_summary_prefect import create_mark_down
from data_model_archiving import data_model_archiving
from prefect.artifacts import create_markdown_artifact
from memgraph_export import memgraph_export
from bento.common.secret_manager import get_secret
from bento.common.utils import get_time_stamp, get_logger, LOG_PREFIX, APP_NAME
import yaml
import os
import prefect.variables as Variable
import boto3

MEMGRAPH_HOST = "memgraph_host"
MEMGRAPH_USER = "memgraph_user"
MEMGRAPH_PASSWORD = "memgraph_pass"
SUMMARY_SECRET = "memgraph_summary_secret"
MEMGRAPH_PORT = "7687"
# Only the current CTDC model; the repo also keeps old .yml copies under deprecated/
MODEL_FILE_PATTERNS = ["model-desc/*.yaml"]

if LOG_PREFIX not in os.environ:
    os.environ[LOG_PREFIX] = "Memgraph Backup"
    os.environ[APP_NAME] = "Memgraph Backup"

config_file = "config/prefect_drop_down_config_memgraph.yaml"
with open(config_file, "r") as file:
    config = yaml.safe_load(file)
environment_choices = Literal[tuple(list(config.keys()))]


def verify_backup_files(s3_bucket, s3_folder, summary_file_name, dump_file_name, log):
    s3 = boto3.client("s3")
    paginator = s3.get_paginator("list_objects_v2")
    uploaded = {}
    for page in paginator.paginate(Bucket=s3_bucket, Prefix=f"{s3_folder}/"):
        for obj in page.get("Contents", []):
            uploaded[obj["Key"].split("/")[-1]] = obj["Size"]

    missing = [
        name for name in (summary_file_name, dump_file_name) if name not in uploaded
    ]
    if not any(
        "model" in name and name.endswith((".yml", ".yaml")) for name in uploaded
    ):
        missing.append("data model file(s)")
    if missing:
        raise RuntimeError(
            f"Backup incomplete in s3://{s3_bucket}/{s3_folder}: missing {missing}"
        )
    if uploaded[dump_file_name] == 0:
        raise RuntimeError(
            f"Dump file {dump_file_name} in s3://{s3_bucket}/{s3_folder} is empty"
        )
    log.info(
        f"Verified backup files in s3://{s3_bucket}/{s3_folder}: {sorted(uploaded)}"
    )


@flow(name="Memgraph Backup", log_prints=True)
def memgraph_backup_prefect(
    environment: environment_choices,  # type: ignore
    s3_folder,
    s3_bucket,
    tmp_folder,
    data_model_repo_url,
    data_model_version,
    memgraph_summary_file_name,
    memgraph_dump_file_name,
):
    log = get_logger("Memgraph Backup")
    memgraph_secret = Variable.get(config[environment][SUMMARY_SECRET])
    timestamp = get_time_stamp()
    if s3_folder == None or s3_folder == "":
        s3_folder = "memgraph-backup-" + timestamp
    secret = get_secret(memgraph_secret)
    memgraph_host = secret[MEMGRAPH_HOST]
    memgraph_user = secret[MEMGRAPH_USER]
    memgraph_password = secret[MEMGRAPH_PASSWORD]

    # generate memgraph summary
    memgraph_dict = neo4j_summary(
        memgraph_host,
        memgraph_user,
        memgraph_password,
        memgraph_summary_file_name,
        s3_bucket,
        s3_folder,
    )
    summary_md = create_mark_down(memgraph_dict)
    create_markdown_artifact(
        key="memgraph-summary",
        markdown=summary_md,
        description="Memgraph Summary",
    )

    # generate memgraph data model
    data_model_archiving(
        data_model_repo_url,
        data_model_version,
        s3_bucket,
        s3_folder,
        model_file_patterns=MODEL_FILE_PATTERNS,
    )

    # generate memgraph database dump file
    memgraph_export(
        memgraph_host,
        MEMGRAPH_PORT,
        memgraph_user,
        memgraph_password,
        tmp_folder,
        s3_bucket,
        s3_folder,
        memgraph_dump_file_name,
        log,
    )

    verify_backup_files(
        s3_bucket, s3_folder, memgraph_summary_file_name, memgraph_dump_file_name, log
    )


if __name__ == "__main__":
    # create your first deployment
    memgraph_backup_prefect.serve(name="memgraph_backup")
