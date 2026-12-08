import argparse
import os

import requests
import yaml
from requests.auth import HTTPBasicAuth
from urllib3.exceptions import InsecureRequestWarning

requests.packages.urllib3.disable_warnings(InsecureRequestWarning)

HEADERS = {"Content-Type": "application/json"}


def parse_arguments():
    parser = argparse.ArgumentParser(description="Create a local OpenSearch filesystem snapshot")
    parser.add_argument(
        "config_file",
        help="YAML config file",
    )
    return parser.parse_args()


def normalize_host(host, use_ssl):
    if not host:
        raise ValueError("opensearch.host is required in the config file")
    host = host.strip()
    if not host.startswith(("http://", "https://")):
        host = ("https://" if use_ssl else "http://") + host
    elif use_ssl and host.startswith("http://"):
        host = "https://" + host[len("http://"):]
    elif not use_ssl and host.startswith("https://"):
        host = "http://" + host[len("https://"):]
    if not host.endswith("/"):
        host += "/"
    return host


def normalize_indices(indices):
    if not indices:
        return []
    if isinstance(indices, str):
        return [name.strip() for name in indices.split(",") if name.strip()]
    return [str(name).strip() for name in indices if str(name).strip()]


def load_config(config_file):
    with open(config_file, "r") as f:
        raw = yaml.safe_load(f) or {}
    os_cfg = raw.get("opensearch") or {}

    username = os_cfg.get("username")
    password = os_cfg.get("password")
    repo = os_cfg.get("repo")
    snapshot_name = os_cfg.get("snapshot_name") or os_cfg.get("snapshot")
    if not repo:
        raise ValueError("opensearch.repo is required in the config file")
    if not snapshot_name:
        raise ValueError("opensearch.snapshot_name is required in the config file")
    repo = str(repo).rstrip("/")
    snapshot_name = str(snapshot_name).rstrip("/")
    if "/" in repo:
        raise ValueError(f"opensearch.repo cannot contain '/': {repo!r}")
    return {
        "oshost": normalize_host(os_cfg.get("host"), os_cfg.get("use_ssl", False)),
        "repo": repo,
        "snapshot": snapshot_name,
        "indices": normalize_indices(os_cfg.get("indices")),
        "auth": HTTPBasicAuth(username, password) if username and password else None,
        "verify": bool(os_cfg.get("verify_certs", False)),
    }


def request(method, url, config, quiet=False, **kwargs):
    kwargs.setdefault("auth", config["auth"])
    kwargs.setdefault("headers", HEADERS)
    kwargs.setdefault("verify", config["verify"])
    try:
        response = requests.request(method, url, **kwargs)
    except requests.exceptions.RequestException as exc:
        raise SystemExit(exc) from exc
    if not quiet:
        print(response.text)
    if not response.ok:
        raise Exception(f"{method} {url} failed: {response.text}")
    return response


def get_path_repo(config):
    url = f"{config['oshost']}_cluster/settings?include_defaults=true&filter_path=**.path.repo"
    body = request("GET", url, config, quiet=True).json()
    for section in body.values():
        path_cfg = section.get("path") if isinstance(section, dict) else None
        if isinstance(path_cfg, dict) and path_cfg.get("repo"):
            value = path_cfg["repo"]
            repos = value if isinstance(value, list) else [value]
            if repos:
                return str(repos[0])
    raise Exception("OpenSearch path.repo is not set")


def snapshot_location(config):
    path_repo = get_path_repo(config).rstrip("/")
    return f"{path_repo}/{config['repo']}/{config['snapshot']}"


def raw_request(method, url, config, **kwargs):
    kwargs.setdefault("auth", config["auth"])
    kwargs.setdefault("headers", HEADERS)
    kwargs.setdefault("verify", config["verify"])
    try:
        return requests.request(method, url, **kwargs)
    except requests.exceptions.RequestException as exc:
        raise SystemExit(exc) from exc


def repo_exists(config):
    url = f"{config['oshost']}_snapshot/{config['repo']}"
    return raw_request("GET", url, config).ok


def verify_repo(config):
    url = f"{config['oshost']}_snapshot/{config['repo']}/_verify"
    response = raw_request("POST", url, config)
    if not response.ok:
        print(f"repo {config['repo']} verify failed: {response.text}")
    return response.ok


def delete_repo(config):
    url = f"{config['oshost']}_snapshot/{config['repo']}"
    print(f"deleting repo {config['repo']}")
    raw_request("DELETE", url, config)


def register_new_repo(config, location):
    url = f"{config['oshost']}_snapshot/{config['repo']}"
    payload = {
        "type": "fs",
        "settings": {
            "location": location,
            "compress": True,
        },
    }
    print(f"registering fs repo {config['repo']} at {location}")
    request("PUT", url, config, json=payload)


def register_repo(config):
    location = snapshot_location(config)
    if repo_exists(config):
        if verify_repo(config):
            print(f"repo {config['repo']} already exists, skip register")
            return location
        delete_repo(config)
    register_new_repo(config, location)
    return location


def is_repo_unusable(response):
    text = response.text or ""
    return (
        "repository_exception" in text
        or "concurrent modification of the index-N" in text
        or "contents of the repository do not match" in text
    )


def create_snapshot(config):
    if config["indices"]:
        print("setting backup to use listed indices")
        indices = "-.*," + ",".join(config["indices"])
    else:
        print("setting backup to use all indices")
        indices = "*,-.*"

    url = (
        f"{config['oshost']}_snapshot/{config['repo']}/"
        f"{config['snapshot']}?wait_for_completion=true"
    )
    payload = {
        "indices": indices,
        "include_global_state": False,
    }
    print("taking opensearch snapshot")
    print(url, payload)
    response = raw_request("PUT", url, config, json=payload)
    print(response.text)
    return response


def main(config_file):
    config = load_config(config_file)
    if repo_exists(config):
        delete_repo(config)
    location = register_repo(config)
    result = create_snapshot(config)
    if not result.ok and is_repo_unusable(result):
        print("repository is unusable, deleting and recreating it")
        delete_repo(config)
        register_new_repo(config, location)
        result = create_snapshot(config)
    if not result.ok:
        raise Exception(f"PUT snapshot failed: {result.text}")
    if result.json().get("snapshot", {}).get("state") != "SUCCESS":
        raise Exception(f"Snapshot did not complete successfully: {result.text}")
    print(f"Snapshot {config['snapshot']} created in repo {config['repo']} ({location})")


if __name__ == "__main__":
    args = parse_arguments()
    main(args.config_file)
