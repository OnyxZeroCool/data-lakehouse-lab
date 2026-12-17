"""Initialize the bucket and render Hadoop configuration only inside the project volumes."""
import os
from pathlib import Path
import re
from urllib.parse import urlsplit
import xml.etree.ElementTree as ET

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


def render(target, settings, filenames, uid):
    directory = Path("/generated") / target
    for name in filenames:
        tree = ET.parse(Path("/templates") / target / name)
        for field in tree.iter():
            if field.text and "{{" in field.text:
                field.text = re.sub(r"\{\{([A-Z0-9_]+)\}\}", lambda match: settings[match[1]], field.text)
        dest = directory / name
        tmp = dest.with_suffix(".tmp")
        tree.write(tmp, encoding="utf-8", xml_declaration=True)
        # Restrict the rendered settings to the user in the target image.
        tmp.chmod(0o600)
        os.chown(tmp, uid, uid)
        os.replace(tmp, dest)


def main():
    bucket = os.environ["WAREHOUSE_BUCKET"]
    endpoint = os.environ["S3_ENDPOINT"]
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", bucket):
        raise ValueError("Use a 3-63 character DNS bucket name with lowercase letters, digits and hyphens")
    if urlsplit(endpoint).hostname != "rustfs":
        raise ValueError("Use the internal RustFS service endpoint")
    api = boto3.client("s3", endpoint_url=endpoint, region_name=os.environ["AWS_REGION"],
                       config=Config(signature_version="s3v4", s3={"addressing_style": "path"}))
    try:
        api.head_bucket(Bucket=bucket)
    except ClientError as exc:
        if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
            raise
        api.create_bucket(Bucket=bucket)
    api.list_objects_v2(Bucket=bucket, MaxKeys=1)
    settings = {key: os.environ[key] for key in
                ("S3_ENDPOINT", "WAREHOUSE_BUCKET", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY")}
    for target in ("hms-cdp", "impala"):
        render(target, settings, ("core-site.xml", "hive-site.xml"), 1000)
    render("clickhouse/config.d", settings, ("s3.xml", "listen.xml"), 101)
    print("Warehouse and Hadoop configuration ready")


if __name__ == "__main__":
    main()
