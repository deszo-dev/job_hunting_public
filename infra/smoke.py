"""Проверка в отдельном чистом Compose-проекте до и после down/up."""
import argparse
import asyncio
from pathlib import Path

import boto3
import nats
import psycopg
from botocore.config import Config
from nats.js.api import StorageType

env = dict(line.split("=", 1) for line in Path(__file__).with_name(".env")
           .read_text().splitlines() if line and not line.startswith("#"))
roles = ("operations", "sources", "originals", "telegram")
payload = b"job-hunting-smoke"
bucket = "job-hunting-test"


def postgres(write):
    for role in roles:
        for db in roles:
            try:
                conn = psycopg.connect(host="127.0.0.1", dbname=db, user=role,
                                       password=env[role.upper() + "_PASSWORD"],
                                       connect_timeout=5)
            except psycopg.OperationalError as error:
                if role == db or "permission denied for database" not in str(error):
                    raise
                continue
            with conn:
                if role != db:
                    raise RuntimeError(f"{role} получил доступ к {db}")
                if write:
                    conn.execute("CREATE TABLE infra_probe (value bytea)")
                    conn.execute("INSERT INTO infra_probe VALUES (%s)", (payload,))
                if conn.execute("SELECT value FROM infra_probe").fetchall() != [(payload,)]:
                    raise RuntimeError(db)
    print("PostgreSQL: 4/4, denied 12/12")


async def jetstream(write):
    nc = await nats.connect("nats://127.0.0.1:4222", allow_reconnect=False)
    try:
        js = nc.jetstream()
        if write:
            await js.add_stream(name="PROBE", subjects=["probe"], storage=StorageType.FILE)
            await js.publish("probe", payload)
        message = await js.get_msg("PROBE", seq=1)
        if message.data != payload:
            raise RuntimeError("JetStream")
        print("JetStream: OK")
    finally:
        await nc.close()


def rustfs(write):
    s3 = boto3.client("s3", endpoint_url="http://127.0.0.1:9000",
                      region_name="us-east-1", aws_access_key_id=env["RUSTFS_ACCESS_KEY"],
                      aws_secret_access_key=env["RUSTFS_SECRET_KEY"],
                      config=Config(s3={"addressing_style": "path"}, proxies={}))
    obj = dict(Bucket=bucket, Key="probe")
    if write:
        s3.create_bucket(Bucket=bucket)
        s3.put_object(**obj, Body=payload)
    if s3.get_object(**obj)["Body"].read() != payload:
        raise RuntimeError("RustFS")
    if not write:
        s3.delete_object(**obj)
        if s3.list_objects_v2(Bucket=bucket, Prefix="probe")["KeyCount"]:
            raise RuntimeError("Объект остался в бакете")
    print("RustFS: OK")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("phase", choices=["write", "verify"])
    write = parser.parse_args().phase == "write"
    postgres(write)
    asyncio.run(jetstream(write))
    rustfs(write)
