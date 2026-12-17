import subprocess
import os
from bento.common.s3 import upload_log_file


def remove_information(err_string, remove_value_list):
    for remove_value in remove_value_list:
        err_string = err_string.replace(remove_value, "")
    return err_string


def upload_s3(s3_prefix, s3_bucket, file_key, log):

    dest = os.path.join(f"s3://{s3_bucket}", s3_prefix)
    log.info(
        f"Exported memgraph file successfully to {file_key}, now start uploading the memgraph export file to {dest}"
    )
    upload_log_file(dest, file_key)
    log.info(
        f"Uploading the memgraph export file {os.path.basename(file_key)} succeeded!"
    )


def memgraph_export(
    memgraph_host,
    memgraph_port,
    memgraph_username,
    memgraph_password,
    tmp_folder,
    s3_bucket,
    s3_prefix,
    export_filename,
    log,
):
    try:
        export_file_key = os.path.join(tmp_folder, export_filename)
        mgconsole_string = f'mgconsole --host {memgraph_host} --port {memgraph_port} --username {memgraph_username} --password "{memgraph_password}"'
        export_string = f" --output-format=cypherl > {export_file_key}"
        command_export = [
            "sh",
            "-c",
            f'echo "DUMP DATABASE;" | ' + mgconsole_string + export_string,
        ]
        command_create_sanpshot = [
            "sh",
            "-c",
            f'echo "CREATE SNAPSHOT;"' + " | " + mgconsole_string,
        ]
        commands = [command_export, command_create_sanpshot]
        for command in commands:
            result = subprocess.run(command, capture_output=True, text=True)
            if result.returncode != 0:
                raise RuntimeError(
                    f"Command failed with return code {result.returncode}: {result.stderr}"
                )
            str_result = remove_information(
                str(result), [memgraph_password, memgraph_username, memgraph_port]
            )
            log.info(str_result)
        upload_s3(s3_prefix, s3_bucket, export_file_key, log)
    except Exception as e:
        updated_error_message = remove_information(
            str(e), [memgraph_password, memgraph_username, memgraph_port]
        )
        log.error(updated_error_message)
        raise RuntimeError(updated_error_message) from None
