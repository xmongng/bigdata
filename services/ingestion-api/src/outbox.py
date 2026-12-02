import json
import sqlite3
from contextlib import closing


class Outbox:
    def __init__(self, path, storage, publisher, reader=None, remover=None):
        self.path = path
        self.storage = storage
        self.publisher = publisher
        self.reader = reader
        self.remover = remover
        with closing(self.connect()) as connection, connection:
            connection.execute("""CREATE TABLE IF NOT EXISTS pending (
                id TEXT PRIMARY KEY, kafka_key TEXT NOT NULL, event TEXT NOT NULL,
                payload BLOB, stored INTEGER NOT NULL DEFAULT 0, sent INTEGER NOT NULL DEFAULT 0
            )""")
            connection.execute("""CREATE TABLE IF NOT EXISTS drive_folders (
                id TEXT PRIMARY KEY, parent_id TEXT REFERENCES drive_folders(id),
                name TEXT NOT NULL, created_at TEXT NOT NULL
            )""")
            connection.execute("""CREATE UNIQUE INDEX IF NOT EXISTS drive_folder_names
                ON drive_folders(COALESCE(parent_id, ''), name COLLATE NOCASE)""")
            connection.execute("""CREATE TABLE IF NOT EXISTS drive_files (
                id TEXT PRIMARY KEY, folder_id TEXT REFERENCES drive_folders(id),
                name TEXT NOT NULL, size INTEGER NOT NULL, s3_key TEXT NOT NULL,
                created_at TEXT NOT NULL
            )""")

    def connect(self):
        return sqlite3.connect(self.path, timeout=20, isolation_level="IMMEDIATE")

    def add(self, items):
        with closing(self.connect()) as connection, connection:
            connection.executemany("INSERT INTO pending (id, kafka_key, event, payload) VALUES (?, ?, ?, ?)", [
                (event["event_id"], key, json.dumps(event, ensure_ascii=False), payload)
                for key, event, payload in items
            ])

    def pending_ids(self):
        with closing(self.connect()) as connection:
            return [row[0] for row in connection.execute(
                "SELECT id FROM pending WHERE sent=0 ORDER BY rowid"
            )]

    def folder_path(self, folder_id):
        if not folder_id:
            return []
        path = []
        with closing(self.connect()) as connection:
            while folder_id:
                row = connection.execute(
                    "SELECT id, parent_id, name FROM drive_folders WHERE id=?", (folder_id,)
                ).fetchone()
                if row is None:
                    raise KeyError(folder_id)
                path.append({"id": row[0], "parent_id": row[1], "name": row[2]})
                folder_id = row[1]
        return list(reversed(path))

    def list_folder(self, folder_id):
        path = self.folder_path(folder_id)
        with closing(self.connect()) as connection:
            folders = connection.execute("""SELECT id, name, created_at FROM drive_folders
                WHERE parent_id IS ? ORDER BY name COLLATE NOCASE""", (folder_id or None,)).fetchall()
            files = connection.execute("""SELECT id, name, size, s3_key, created_at FROM drive_files
                WHERE folder_id IS ? ORDER BY created_at DESC""", (folder_id or None,)).fetchall()
        return {
            "path": path,
            "folders": [dict(zip(("id", "name", "created_at"), row)) for row in folders],
            "files": [dict(zip(("id", "name", "size", "s3_key", "created_at"), row)) for row in files],
        }

    def create_folder(self, folder_id, parent_id, name, created_at):
        self.folder_path(parent_id)
        with closing(self.connect()) as connection, connection:
            connection.execute("INSERT INTO drive_folders(id,parent_id,name,created_at) VALUES(?,?,?,?)",
                               (folder_id, parent_id or None, name, created_at))

    def add_file(self, file_id, folder_id, name, size, s3_key, created_at):
        with closing(self.connect()) as connection, connection:
            connection.execute("""INSERT INTO drive_files(id,folder_id,name,size,s3_key,created_at)
                VALUES(?,?,?,?,?,?)""", (file_id, folder_id or None, name, size, s3_key, created_at))

    def get_file(self, file_id):
        with closing(self.connect()) as connection:
            row = connection.execute(
                "SELECT id, folder_id, name, size, s3_key, created_at FROM drive_files WHERE id=?",
                (file_id,),
            ).fetchone()
        if row is None:
            raise KeyError(file_id)
        return dict(zip(("id", "folder_id", "name", "size", "s3_key", "created_at"), row))

    def read_file(self, file_id):
        item = self.get_file(file_id)
        if self.reader is None:
            raise RuntimeError("Storage reader is not configured")
        return item, self.reader(item["s3_key"])

    def rename_file(self, file_id, name):
        with closing(self.connect()) as connection, connection:
            changed = connection.execute(
                "UPDATE drive_files SET name=? WHERE id=?", (name, file_id)
            ).rowcount
        if not changed:
            raise KeyError(file_id)
        return self.get_file(file_id)

    def delete_file(self, file_id):
        item = self.get_file(file_id)
        if self.remover is None:
            raise RuntimeError("Storage remover is not configured")
        self.remover(item["s3_key"])
        with closing(self.connect()) as connection, connection:
            connection.execute("DELETE FROM drive_files WHERE id=?", (file_id,))
        return item

    def deliver(self, event_id):
        # Persist the Bronze step separately so Kafka retry uses the original object.
        with closing(self.connect()) as connection, connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute("SELECT event,payload,stored,sent FROM pending WHERE id=?", (event_id,)).fetchone()
            if row is None:
                raise KeyError(event_id)
            raw, payload, stored, sent = row
            if not sent and not stored and payload is not None:
                self.storage(json.loads(raw)["s3_key"], payload)
                connection.execute("UPDATE pending SET stored=1,payload=NULL WHERE id=?", (event_id,))
        with closing(self.connect()) as connection, connection:
            connection.execute("BEGIN IMMEDIATE")
            key, raw, sent, sequence = connection.execute(
                "SELECT kafka_key,event,sent,rowid FROM pending WHERE id=?", (event_id,)
            ).fetchone()
            if not sent:
                earlier = connection.execute(
                    "SELECT 1 FROM pending WHERE kafka_key=? AND sent=0 AND rowid<? LIMIT 1", (key, sequence)
                ).fetchone()
                if earlier:
                    raise RuntimeError("Earlier event for this key is still pending")
                self.publisher(key, json.loads(raw))
                connection.execute("UPDATE pending SET sent=1 WHERE id=?", (event_id,))
