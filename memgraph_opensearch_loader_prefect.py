from prefect import flow
from typing import Literal
import os
import subprocess
import tempfile

import yaml
import boto3
import prefect.variables as Variable

from bento.common.utils import get_logger, LOG_PREFIX, APP_NAME
from bento.common.secret_manager import get_secret
from opensearch_loader import opensearch_loader

MEMGRAPH_SECRET = "memgraph_summary_secret"
MEMGRAPH_URI = "memgraph_uri"
MEMGRAPH_USER = "memgraph_user"
MEMGRAPH_PASSWORD = "memgraph_pass"

# Only Dev OpenSearch is loaded; upper tiers are populated with the OpenSearch backup/restore flows.
# Same secret and signing role as the existing ctdc-ctos-dataops-opensearch-backup deployment.
OPENSEARCH_ENVIRONMENT = "ctdc_dev"
OPENSEARCH_ROLE_ARN_VARIABLE = "ctdc_role_arn"
ES_HOST = "es_host"
REGION = "us-east-1"

BACKEND_REPO = "https://github.com/CBIIT/crdc-ctdc-backend.git"
INDICES_FILE_REL = "src/main/resources/yaml/es_indices_ctdc.yml"

ABOUT_PAGE_REPO = "https://github.com/CBIIT/bento-ctdc-static-content.git"
ABOUT_PAGE_BRANCH = "develop"
ABOUT_PAGE_FILE_REL = "aboutPagesContent.yaml"

MODEL_REPO = "https://github.com/CBIIT/ctdc-model.git"
MODEL_FILES_REL = [
    "model-desc/ctdc_model_file.yaml",
    "model-desc/ctdc_model_properties_file.yaml",
]
PROP_FILE = "config/os_loader/props-ctdc.yml"

if LOG_PREFIX not in os.environ:
    os.environ[LOG_PREFIX] = "Memgraph OpenSearch Loading"
    os.environ[APP_NAME] = "Memgraph OpenSearch Loading"

config_file = "config/prefect_drop_down_config_memgraph.yaml"
with open(config_file, "r") as file:
    config = yaml.safe_load(file)
environment_choices = Literal[tuple(list(config.keys()))]


def _git_clone(repo_url, branch, dest, log):
    log.info(f"Cloning {repo_url} (branch: {branch}) -> {dest}")
    subprocess.run(
        ["git", "clone", "--depth", "1", "--branch", branch, repo_url, dest],
        check=True,
    )


def _assume_role(role_arn):
    credentials = boto3.client("sts").assume_role(
        RoleArn=role_arn, RoleSessionName="memgraph-opensearch-loading"
    )["Credentials"]
    return boto3.Session(
        aws_access_key_id=credentials["AccessKeyId"],
        aws_secret_access_key=credentials["SecretAccessKey"],
        aws_session_token=credentials["SessionToken"],
    )


@flow(name="Memgraph OpenSearch Loading", log_prints=True)
def memgraph_opensearch_loader_prefect(
    environment: environment_choices,  # type: ignore
    backend_branch: str,
    data_model_version: str,
    indices_filter: str = "",
):
    """
    Load the Dev OpenSearch indices from Memgraph.

    backend_branch     : crdc-ctdc-backend branch containing the Memgraph-compatible indices YAML
    data_model_version : ctdc-model branch or tag for the model indices
    indices_filter     : optional comma-separated index names; empty loads all
    """
    log = get_logger("Memgraph OpenSearch Loading")

    memgraph_secret = get_secret(Variable.get(config[environment][MEMGRAPH_SECRET]))
    opensearch_secret = get_secret(
        Variable.get(config[OPENSEARCH_ENVIRONMENT][MEMGRAPH_SECRET])
    )
    es_host = opensearch_secret[ES_HOST]
    if not es_host.startswith("http"):
        es_host = f"https://{es_host}"
    aws_session = _assume_role(Variable.get(OPENSEARCH_ROLE_ARN_VARIABLE))
    filter_list = [i.strip() for i in indices_filter.split(",") if i.strip()]

    with tempfile.TemporaryDirectory() as tmpdir:
        backend_dir = os.path.join(tmpdir, "backend")
        about_dir = os.path.join(tmpdir, "about")
        model_dir = os.path.join(tmpdir, "model")
        _git_clone(BACKEND_REPO, backend_branch, backend_dir, log)
        _git_clone(ABOUT_PAGE_REPO, ABOUT_PAGE_BRANCH, about_dir, log)
        _git_clone(MODEL_REPO, data_model_version, model_dir, log)

        summary = opensearch_loader(
            {
                "indices_file": os.path.join(backend_dir, INDICES_FILE_REL),
                "es_host": es_host,
                "graph_uri": memgraph_secret[MEMGRAPH_URI],
                "graph_user": memgraph_secret[MEMGRAPH_USER],
                "graph_password": memgraph_secret[MEMGRAPH_PASSWORD],
                "about_file": os.path.join(about_dir, ABOUT_PAGE_FILE_REL),
                "model_files": [os.path.join(model_dir, p) for p in MODEL_FILES_REL],
                "prop_file": PROP_FILE,
                "region": REGION,
                "aws_session": aws_session,
                "indices_filter": filter_list,
            }
        )

    failed = [name for name, status in summary.items() if status == "ERROR!"]
    if failed:
        raise RuntimeError(f"Failed to load indices: {failed}")
    log.info("All indices loaded successfully")


if __name__ == "__main__":
    memgraph_opensearch_loader_prefect.serve(name="memgraph_opensearch_loading")
