from prefect import flow
from typing import Literal
from neo4j_summary import neo4j_summary
from memgraph_restore import memgraph_restore
from bento.common.s3 import S3Bucket
from bento.common.secret_manager import get_secret
from bento.common.utils import get_logger, LOG_PREFIX, APP_NAME
import yaml
import os
import prefect.variables as Variable
import json

MEMGRAPH_HOST = "memgraph_host"
MEMGRAPH_USER = "memgraph_user"
MEMGRAPH_PASSWORD = "memgraph_pass"
SUMMARY_SECRET = "memgraph_summary_secret"
MEMGRAPH_PORT = "7687"

if LOG_PREFIX not in os.environ:
    os.environ[LOG_PREFIX] = "Memgraph Restore"
    os.environ[APP_NAME] = "Memgraph Restore"
config_file = "config/prefect_drop_down_config_memgraph.yaml"
with open(config_file, "r") as file:
    config = yaml.safe_load(file)
environment_choices = Literal[tuple(list(config.keys()))]


@flow(name="Memgraph Restore", log_prints=True)
def memgraph_restore_prefect(
    environment: environment_choices,  # type: ignore
    s3_folder,
    s3_bucket,
    tmp_folder,
    memgraph_validation_summary_file_name,
    memgraph_restore_summary_file_name,
    memgraph_dump_file_name,
):
    log = get_logger("Memgraph Restore")
    if not s3_folder:
        raise ValueError("s3_folder is required: the backup folder to restore from")

    memgraph_secret = Variable.get(config[environment][SUMMARY_SECRET])
    secret = get_secret(memgraph_secret)
    memgraph_host = secret[MEMGRAPH_HOST]
    memgraph_user = secret[MEMGRAPH_USER]
    memgraph_password = secret[MEMGRAPH_PASSWORD]

    # Fetched before the restore so a missing summary stops the flow before any data is deleted
    os.makedirs(tmp_folder, exist_ok=True)
    validation_file_path = os.path.join(
        tmp_folder, memgraph_validation_summary_file_name
    )
    S3Bucket(s3_bucket).download_file(
        os.path.join(s3_folder, memgraph_validation_summary_file_name),
        validation_file_path,
    )
    with open(validation_file_path, "r") as file:
        expected_summary = json.load(file)

    memgraph_restore(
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

    restored_summary = neo4j_summary(
        memgraph_host,
        memgraph_user,
        memgraph_password,
        memgraph_restore_summary_file_name,
        s3_bucket,
        s3_folder,
    )
    if restored_summary != expected_summary:
        raise RuntimeError(
            f"Restored counts do not match backup summary in s3://{s3_bucket}/{s3_folder}: "
            f"expected {expected_summary}, got {restored_summary}"
        )
    log.info("Memgraph restore validated successfully")


if __name__ == "__main__":
    # create your first deployment
    memgraph_restore_prefect.serve(name="memgraph_restore")
