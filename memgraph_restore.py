import subprocess
import os
from bento.common.s3 import S3Bucket
from memgraph_export import remove_information


def memgraph_restore(
    memgraph_host,
    memgraph_port,
    memgraph_username,
    memgraph_password,
    tmp_folder,
    s3_bucket,
    s3_prefix,
    dump_file_name,
    log,
):
    sensitive_values = [memgraph_password, memgraph_username, memgraph_port]
    try:
        os.makedirs(tmp_folder, exist_ok=True)
        dump_file_path = os.path.join(tmp_folder, dump_file_name)
        S3Bucket(s3_bucket).download_file(
            os.path.join(s3_prefix, dump_file_name), dump_file_path
        )
        log.info(
            f"Downloaded dump file {dump_file_name} from s3://{s3_bucket}/{s3_prefix}"
        )
        if os.path.getsize(dump_file_path) == 0:
            raise RuntimeError(
                f"Dump file {dump_file_name} is empty; database was not modified"
            )

        mgconsole_string = f'mgconsole --host {memgraph_host} --port {memgraph_port} --username {memgraph_username} --password "{memgraph_password}"'
        commands = [
            (
                "Switch to analytical storage mode",
                [
                    "sh",
                    "-c",
                    'echo "STORAGE MODE IN_MEMORY_ANALYTICAL;" | ' + mgconsole_string,
                ],
            ),
            (
                "Delete existing data",
                ["sh", "-c", 'echo "MATCH (n) DETACH DELETE n;" | ' + mgconsole_string],
            ),
            (
                "Import dump",
                [
                    "sh",
                    "-c",
                    mgconsole_string
                    + f" --batch-size=10000 --workers-number=64 --import-mode=batched-parallel < {dump_file_path}",
                ],
            ),
            (
                "Switch to transactional storage mode",
                [
                    "sh",
                    "-c",
                    'echo "STORAGE MODE IN_MEMORY_TRANSACTIONAL;" | '
                    + mgconsole_string,
                ],
            ),
            (
                "Create snapshot",
                ["sh", "-c", 'echo "CREATE SNAPSHOT;" | ' + mgconsole_string],
            ),
        ]
        for description, command in commands:
            result = subprocess.run(command, capture_output=True, text=True)
            if result.returncode != 0:
                raise RuntimeError(
                    f"{description} failed with return code {result.returncode}: {result.stderr}"
                )
            log.info(
                f"{description}: {remove_information(str(result), sensitive_values)}"
            )
    except Exception as e:
        updated_error_message = remove_information(str(e), sensitive_values)
        log.error(updated_error_message)
        raise RuntimeError(updated_error_message) from None
