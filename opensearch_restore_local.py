import argparse
import time

from opensearch_backup_local import (
    delete_repo,
    load_config,
    raw_request,
    register_new_repo,
    repo_exists,
    request,
    snapshot_location,
    verify_repo,
)


def parse_arguments():
    parser = argparse.ArgumentParser(description="Restore a local OpenSearch filesystem snapshot")
    parser.add_argument(
        "config_file",
        help="YAML config file",
    )
    return parser.parse_args()


def list_snapshots(config):
    url = f"{config['oshost']}_snapshot/{config['repo']}/_all"
    response = raw_request("GET", url, config)
    print(response.text)
    return response


def snapshot_exists(config):
    url = f"{config['oshost']}_snapshot/{config['repo']}/{config['snapshot']}"
    response = raw_request("GET", url, config)
    if not response.ok:
        print(f"snapshot {config['repo']}:{config['snapshot']} not found: {response.text}")
        return False
    return True


def delete_indexes(config):
    if config["indices"]:
        print("deleting the listed indices")
        targets = config["indices"]
        if any(target.startswith(".") for target in targets):
            raise ValueError("Hidden indices cannot be restored; no indices were deleted")
    else:
        print("deleting all non-hidden indices")
        targets = ["*,-.*"]

    for target in targets:
        url = f"{config['oshost']}{target}"
        check = raw_request("GET", url, config)
        if check.status_code != 200:
            print(f"index {target} not found, skip delete")
            continue
        print(f"deleting index {target}")
        response = raw_request("DELETE", url, config)
        print(response.text)
        if not response.ok:
            raise Exception(f"Failed to delete index {target}: {response.text}")

    deadline = time.time() + 120
    while time.time() < deadline:
        remaining = raw_request("GET", f"{config['oshost']}_cat/indices?h=index", config)
        names = [line.strip() for line in remaining.text.splitlines() if line.strip() and not line.startswith(".")]
        if config["indices"]:
            names = [name for name in names if name in config["indices"]]
        if not names:
            print("index deletion completed")
            return
        time.sleep(2)
    print("warning: some indices may still be deleting")


def restore_snapshot(config):
    if config["indices"]:
        print("setting restore to use listed indices")
        indices = ",".join(config["indices"]) + ",-.*"
    else:
        print("setting restore to use all indices")
        indices = "*,-.*"

    url = (
        f"{config['oshost']}_snapshot/{config['repo']}/"
        f"{config['snapshot']}/_restore?wait_for_completion=true"
    )
    payload = {
        "indices": indices,
        "include_global_state": False,
    }
    print("restoring opensearch snapshot")
    print(url, payload)
    response = request("POST", url, config, json=payload)
    if response.json()["snapshot"]["shards"]["failed"]:
        raise Exception(f"Snapshot restore had failed shards: {response.text}")
    return response


def main(config_file):
    config = load_config(config_file)
    location = snapshot_location(config)
    if not repo_exists(config):
        print(f"repo {config['repo']} does not exist, registering")
        register_new_repo(config, location)
    else:
        repo_url = f"{config['oshost']}_snapshot/{config['repo']}"
        registered = request("GET", repo_url, config, quiet=True).json()[config["repo"]]
        settings = registered.get("settings", {})
        if settings.get("location") != location or not verify_repo(config):
            print("repository location differs or verification failed, re-registering")
            delete_repo(config)
            register_new_repo(config, location)
    if not snapshot_exists(config):
        print("available snapshots:")
        list_snapshots(config)
        raise Exception(
            f"Snapshot {config['snapshot']} does not exist in repo {config['repo']} ({location})"
        )
    delete_indexes(config)
    restore_snapshot(config)
    print(f"Snapshot {config['snapshot']} restored from repo {config['repo']} ({location})")


if __name__ == "__main__":
    args = parse_arguments()
    main(args.config_file)
