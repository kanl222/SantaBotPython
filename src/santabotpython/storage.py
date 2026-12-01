import sqlite3
from collections import Counter
from collections.abc import Iterator
from contextlib import closing, contextmanager
from enum import IntEnum
from pathlib import Path

from .draw import assign_recipients, message_parts


class Registration(IntEnum):
    NONE = 0
    NAME = 1
    LETTER = 2
    COMPLETE = 3


class Storage:
    def __init__(self, path: Path) -> None:
        self.path = path

    @contextmanager
    def connect(self, *, write: bool = False) -> Iterator[sqlite3.Connection]:
        with closing(sqlite3.connect(self.path, isolation_level=None)) as db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys = ON")
            if write:
                db.execute("BEGIN IMMEDIATE")
            with db:
                yield db

    def initialize(self) -> None:
        with self.connect(write=True) as db:
            db.execute("""
                CREATE TABLE IF NOT EXISTS Users (
                    Id INTEGER PRIMARY KEY AUTOINCREMENT,
                    TelegramID INTEGER NOT NULL,
                    FullName TEXT,
                    State INTEGER NOT NULL
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS Messages (
                    Id INTEGER PRIMARY KEY AUTOINCREMENT,
                    UserId INTEGER NOT NULL REFERENCES Users(Id) ON DELETE CASCADE,
                    Content TEXT NOT NULL
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS Participants (
                    Id INTEGER PRIMARY KEY AUTOINCREMENT,
                    GiverId INTEGER NOT NULL REFERENCES Users(Id) ON DELETE CASCADE,
                    ReceiverId INTEGER NOT NULL REFERENCES Users(Id) ON DELETE CASCADE
                )
            """)
            for table, field in (("Users", "TelegramID"), ("Messages", "UserId")):
                duplicate = db.execute(f"""
                    SELECT 1 FROM {table} GROUP BY {field} HAVING COUNT(*) > 1 LIMIT 1
                """).fetchone()
                if duplicate:
                    raise ValueError(f"В SQLite найдены дубликаты {table}.{field}.")
                db.execute(f"""
                    CREATE UNIQUE INDEX IF NOT EXISTS UX_{table}_{field} ON {table}({field})
                """)
            if db.execute("PRAGMA foreign_key_check").fetchone():
                raise ValueError("В SQLite найдены нарушенные внешние ключи.")
            if db.execute("SELECT 1 FROM Users WHERE State NOT BETWEEN 0 AND 3").fetchone():
                raise ValueError("В SQLite обнаружено неизвестное состояние регистрации.")
            db.execute("""
                CREATE TABLE IF NOT EXISTS RegistrationInputs (
                    UserId INTEGER NOT NULL REFERENCES Users(Id) ON DELETE CASCADE,
                    UpdateId INTEGER NOT NULL,
                    PRIMARY KEY (UserId, UpdateId)
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS Deliveries (
                    ParticipantId INTEGER NOT NULL REFERENCES Participants(Id) ON DELETE CASCADE,
                    Part INTEGER NOT NULL,
                    Content TEXT NOT NULL,
                    Status TEXT NOT NULL CHECK (Status IN ('pending', 'sent', 'failed', 'unknown')),
                    PRIMARY KEY (ParticipantId, Part)
                )
            """)
            db.execute("""
                INSERT INTO Deliveries (ParticipantId, Part, Content, Status)
                SELECT p.Id, 0, '', 'unknown' FROM Participants AS p
                WHERE NOT EXISTS (SELECT 1 FROM Deliveries WHERE ParticipantId = p.Id)
            """)

    def join(self, telegram_id: int) -> Registration:
        with self.connect(write=True) as db:
            row = db.execute("SELECT State FROM Users WHERE TelegramID = ?", (telegram_id,)).fetchone()
            if row is None:
                db.execute("INSERT INTO Users (TelegramID, State) VALUES (?, ?)",
                           (telegram_id, Registration.NAME))
                return Registration.NAME
            if row["State"] == Registration.NONE:
                db.execute("UPDATE Users SET State = ? WHERE TelegramID = ?",
                           (Registration.NAME, telegram_id))
                return Registration.NAME
            return Registration(row["State"])

    def register_text(self, telegram_id: int, text: str, update_id: int) -> Registration | None:
        text = text.strip()
        with self.connect(write=True) as db:
            row = db.execute("SELECT Id, State FROM Users WHERE TelegramID = ?", (telegram_id,)).fetchone()
            if row is None or row["State"] not in (Registration.NAME, Registration.LETTER):
                return None
            if not text:
                return Registration(row["State"])
            receipt = db.execute("""
                INSERT INTO RegistrationInputs (UserId, UpdateId) VALUES (?, ?)
                ON CONFLICT (UserId, UpdateId) DO NOTHING
            """, (row["Id"], update_id))
            if receipt.rowcount == 0:
                return Registration(row["State"])
            if row["State"] == Registration.NAME:
                db.execute("UPDATE Users SET FullName = ?, State = ? WHERE Id = ?",
                           (text, Registration.LETTER, row["Id"]))
                return Registration.LETTER
            db.execute("INSERT INTO Messages (UserId, Content) VALUES (?, ?)", (row["Id"], text))
            db.execute("UPDATE Users SET State = ? WHERE Id = ?", (Registration.COMPLETE, row["Id"]))
            return Registration.COMPLETE

    def users(self) -> list[sqlite3.Row]:
        with self.connect() as db:
            return db.execute("SELECT TelegramID, FullName FROM Users ORDER BY Id").fetchall()

    def prepare_draw(self) -> bool:
        with self.connect(write=True) as db:
            if db.execute("SELECT 1 FROM Participants LIMIT 1").fetchone():
                return True
            candidates = db.execute("""
                SELECT u.Id, u.FullName, m.Content FROM Users AS u
                JOIN Messages AS m ON m.UserId = u.Id WHERE u.State = ?
            """, (Registration.COMPLETE,))
            eligible = {
                row["Id"]: row for row in candidates
                if row["FullName"] and row["FullName"].strip() and row["Content"].strip()
            }
            assignments = assign_recipients(list(eligible))
            for giver, receiver in assignments:
                recipient = eligible[receiver]
                assignment = db.execute(
                    "INSERT INTO Participants (GiverId, ReceiverId) VALUES (?, ?)", (giver, receiver)
                )
                text = (
                    "🎅 Жеребьёвка состоялась!\n"
                    f"Ты даришь подарок: {recipient['FullName']}\n"
                    f"Письмо: {recipient['Content']}"
                )
                db.executemany(
                    "INSERT INTO Deliveries VALUES (?, ?, ?, 'pending')",
                    [(assignment.lastrowid, part, content)
                     for part, content in enumerate(message_parts(text))],
                )
            return bool(assignments)

    def retryable_deliveries(self) -> list[sqlite3.Row]:
        with self.connect() as db:
            return db.execute("""
                SELECT d.ParticipantId, d.Part, d.Content, u.TelegramID FROM Deliveries AS d
                JOIN Participants AS p ON p.Id = d.ParticipantId
                JOIN Users AS u ON u.Id = p.GiverId
                WHERE d.Status IN ('pending', 'failed')
                AND NOT EXISTS (
                    SELECT 1 FROM Deliveries AS prior WHERE prior.ParticipantId = d.ParticipantId
                    AND prior.Part < d.Part AND prior.Status = 'unknown'
                )
                ORDER BY d.ParticipantId, d.Part
            """).fetchall()

    def claim_delivery(self, participant: int, part: int) -> bool:
        with self.connect(write=True) as db:
            result = db.execute("""
                UPDATE Deliveries SET Status = 'unknown'
                WHERE ParticipantId = ? AND Part = ? AND Status IN ('pending', 'failed')
                AND NOT EXISTS (
                    SELECT 1 FROM Deliveries AS prior WHERE prior.ParticipantId = Deliveries.ParticipantId
                    AND prior.Part < Deliveries.Part AND prior.Status != 'sent'
                )
            """, (participant, part))
            return result.rowcount == 1

    def finish_delivery(self, participant: int, part: int, status: str) -> None:
        with self.connect(write=True) as db:
            db.execute("UPDATE Deliveries SET Status = ? WHERE ParticipantId = ? AND Part = ?",
                       (status, participant, part))

    def delivery_counts(self) -> Counter[str]:
        with self.connect() as db:
            results = db.execute("""
                SELECT CASE
                    WHEN SUM(Status = 'unknown') > 0 THEN 'unknown'
                    WHEN SUM(Status = 'failed') > 0 THEN 'failed'
                    WHEN SUM(Status = 'pending') > 0 THEN 'pending'
                    ELSE 'sent'
                END AS Result FROM Deliveries GROUP BY ParticipantId
            """)
            return Counter(row["Result"] for row in results)
