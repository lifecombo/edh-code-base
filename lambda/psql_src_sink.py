import os
import json
from typing import List, Dict, Any, Union, Optional

import boto3
import psycopg2


def get_secret(secret_name: str, service_name: str, region_name: str) -> Dict[str, Any]:
    """
    Fetch and parse a JSON secret from AWS Secrets Manager.

    Expected payload structure (keys are configurable per your secret):
      {
        "host": "...",
        "port": 5432,
        "username": "...",
        "password": "...",
        "dbname": "..."
      }
    """
    session = boto3.session.Session()
    client = session.client(service_name=service_name, region_name=region_name)
    response = client.get_secret_value(SecretId=secret_name)
    secret_str = response["SecretString"]
    return json.loads(secret_str)


class PostgresClient:
    """
    Simple PostgreSQL client backed by AWS Secrets Manager credentials.

    By default, configuration is taken from environment variables:
      edh_PsqlSecretName   - name of the secret in Secrets Manager
      edh_PsqlSecretService (optional, default 'secretsmanager')
      edh_PsqlSecretRegion  (optional, default 'us-west-2')
    """

    def __init__(
        self,
        secret_name: Optional[str] = None,
        service_name: Optional[str] = None,
        region_name: Optional[str] = None,
    ):
        self.secret_name = secret_name or os.environ.get("edh_PsqlSecretName")
        if not self.secret_name:
            raise ValueError("edh_PsqlSecretName must be provided via arg or env var")

        self.service_name = service_name or os.environ.get(
            "edh_PsqlSecretService", "secretsmanager"
        )
        self.region_name = region_name or os.environ.get(
            "edh_PsqlSecretRegion", "us-west-2"
        )

        self._conn = None
        self._creds = None

    def _load_creds(self) -> Dict[str, Any]:
        if self._creds is None:
            self._creds = get_secret(
                self.secret_name, self.service_name, self.region_name
            )
        return self._creds

    def get_connection(self):
        """
        Lazily create and cache a psycopg2 connection using secret values.
        """
        if self._conn is None or self._conn.closed:
            creds = self._load_creds()
            host = creds.get("host")
            port = creds.get("port")
            user = creds.get("username")
            password = creds.get("password")
            dbname = creds.get("dbname")

            if not all([host, port, user, password, dbname]):
                raise ValueError(
                    "PostgreSQL secret must include host, port, username, password, dbname"
                )

            self._conn = psycopg2.connect(
                host=host,
                port=int(port),
                user=user,
                password=password,
                dbname=dbname,
            )
            self._conn.autocommit = True

        return self._conn

    def read_rows(self, query: str) -> List[Dict[str, Any]]:
        """
        Execute a SELECT query and return rows as a list of dicts.
        """
        conn = self.get_connection()
        with conn.cursor() as cur:
            cur.execute(query)
            rows = cur.fetchall()
            columns = [desc[0] for desc in cur.description]

        results: List[Dict[str, Any]] = []
        for row in rows:
            results.append(dict(zip(columns, row)))

        return results

    def write_rows(
        self, table: str, records: Union[Dict[str, Any], List[Dict[str, Any]]]
    ) -> int:
        """
        Insert one or many records (dicts) into the given table.

        Columns are inferred from the keys of the first record.
        """
        if isinstance(records, dict):
            records_list = [records]
        else:
            records_list = list(records) if records else []

        if not records_list:
            return 0

        first = records_list[0]
        columns = list(first.keys())
        placeholders = ", ".join(["%s"] * len(columns))
        col_list = ", ".join([f'"{c}"' for c in columns])

        sql = f'INSERT INTO {table} ({col_list}) VALUES ({placeholders})'

        values = []
        for rec in records_list:
            values.append([rec.get(col) for col in columns])

        conn = self.get_connection()
        with conn.cursor() as cur:
            cur.executemany(sql, values)

        return len(records_list)

