"""
File Loader
Reads CSV/Excel/TSV files and loads them into PostgreSQL raw tables.
Features: SHA256 dedup, load tracking, bulk insert, metadata columns.
"""

import os
import hashlib
import logging
from pathlib import Path
from datetime import datetime

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

logger = logging.getLogger("file_loader")


class FileLoader:
    """Loads flat files into PostgreSQL raw schema with tracking."""

    def __init__(self):
        self.conn_params = {
            "host": os.environ.get("POSTGRES_HOST", "localhost"),
            "port": int(os.environ.get("POSTGRES_PORT", 5432)),
            "user": os.environ.get("POSTGRES_USER", "pipeline_user"),
            "password": os.environ.get("POSTGRES_PASSWORD", "pipeline_pass"),
            "dbname": os.environ.get("POSTGRES_DB", "batch_pipeline"),
        }

    def _get_connection(self):
        return psycopg2.connect(**self.conn_params)

    def _compute_hash(self, filepath: str) -> str:
        """SHA256 hash of file for deduplication."""
        sha256 = hashlib.sha256()
        with open(filepath, "rb") as f:
            for chunk in iter(lambda: f.read(8192), b""):
                sha256.update(chunk)
        return sha256.hexdigest()

    def _is_duplicate(self, conn, file_hash: str) -> bool:
        """Check if this exact file was already loaded."""
        with conn.cursor() as cur:
            cur.execute(
                "SELECT load_id FROM raw.file_load_log "
                "WHERE file_hash = %s AND status = 'loaded'",
                (file_hash,),
            )
            return cur.fetchone() is not None

    def _create_load_record(self, conn, filepath: str, file_hash: str, target_table: str) -> int:
        """Insert a tracking record and return load_id."""
        p = Path(filepath)
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO raw.file_load_log
                    (file_name, file_path, file_size_bytes, file_hash, target_table, status, started_at)
                VALUES (%s, %s, %s, %s, %s, 'loading', %s)
                RETURNING load_id
                """,
                (p.name, str(p), p.stat().st_size, file_hash, target_table, datetime.utcnow()),
            )
            load_id = cur.fetchone()[0]
            conn.commit()
            return load_id

    def _update_load_record(self, conn, load_id: int, status: str, row_count: int = None, error: str = None):
        """Update tracking record with final status."""
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE raw.file_load_log
                SET status = %s, row_count = %s, error_message = %s, completed_at = %s
                WHERE load_id = %s
                """,
                (status, row_count, error, datetime.utcnow(), load_id),
            )
            conn.commit()

    def _read_file(self, filepath: str) -> pd.DataFrame:
        """Read CSV, TSV, or Excel into a DataFrame (all strings)."""
        ext = Path(filepath).suffix.lower()
        if ext == ".csv":
            return pd.read_csv(filepath, dtype=str, keep_default_na=False)
        elif ext == ".tsv":
            return pd.read_csv(filepath, sep="\t", dtype=str, keep_default_na=False)
        elif ext in (".xlsx", ".xls"):
            return pd.read_excel(filepath, dtype=str, keep_default_na=False)
        else:
            raise ValueError(f"Unsupported file type: {ext}")

    def _insert_dataframe(self, conn, df: pd.DataFrame, target_table: str, file_name: str, load_id: int):
        """Bulk insert DataFrame into target raw table."""
        # Normalize column names
        df.columns = [c.strip().lower().replace(" ", "_") for c in df.columns]

        # Add metadata
        df["_file_name"] = file_name
        df["_load_id"] = load_id

        # Get target table columns (skip auto-generated _loaded_at)
        schema, table = target_table.split(".")
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT column_name FROM information_schema.columns
                WHERE table_schema = %s AND table_name = %s
                AND column_name != '_loaded_at'
                ORDER BY ordinal_position
                """,
                (schema, table),
            )
            target_columns = [row[0] for row in cur.fetchall()]

        # Match file columns to table columns
        common_cols = [c for c in target_columns if c in df.columns]
        if not common_cols:
            raise ValueError(
                f"No matching columns between file ({list(df.columns)}) "
                f"and table ({target_columns})"
            )

        logger.info(f"Matched columns: {common_cols}")

        insert_df = df[common_cols].copy()
        insert_df = insert_df.where(insert_df != "", None)  # Empty string → NULL

        cols_str = ", ".join(common_cols)
        values = [tuple(row) for row in insert_df.values]

        with conn.cursor() as cur:
            execute_values(
                cur,
                f"INSERT INTO {target_table} ({cols_str}) VALUES %s",
                values,
                template="(" + ", ".join(["%s"] * len(common_cols)) + ")",
                page_size=1000,
            )
        conn.commit()

    def load_file(self, filepath: str, target_table: str) -> dict:
        """Main entry: load a file into PostgreSQL raw table."""
        conn = self._get_connection()
        load_id = None

        try:
            file_hash = self._compute_hash(filepath)
            if self._is_duplicate(conn, file_hash):
                logger.info(f"DUPLICATE skipped: {Path(filepath).name}")
                return {"status": "skipped", "reason": "duplicate"}

            load_id = self._create_load_record(conn, filepath, file_hash, target_table)
            logger.info(f"Load #{load_id}: Reading {filepath}")

            df = self._read_file(filepath)
            logger.info(f"Load #{load_id}: {len(df)} rows read")

            self._insert_dataframe(conn, df, target_table, Path(filepath).name, load_id)

            self._update_load_record(conn, load_id, "loaded", row_count=len(df))
            logger.info(f"Load #{load_id}: SUCCESS ({len(df)} rows → {target_table})")

            return {"status": "loaded", "load_id": load_id, "rows": len(df)}

        except Exception as e:
            logger.error(f"Load #{load_id}: FAILED — {e}")
            if load_id:
                self._update_load_record(conn, load_id, "failed", error=str(e))
            raise
        finally:
            conn.close()