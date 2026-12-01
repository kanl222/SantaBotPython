import asyncio
import json
import os
import sqlite3
import tempfile
import unittest
import warnings
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import Barrier, Event
from unittest.mock import patch

from telegram import Update
from telegram.error import InvalidToken, TimedOut
from telegram.ext import Application
from telegram.request import BaseRequest

from santabotpython import main
from santabotpython.bot import SantaBot
from santabotpython.draw import assign_recipients, message_parts
from santabotpython.storage import Registration, Storage


class StorageTests(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(directory) / "test.db"
        self.storage = Storage(self.path)

    def test_registration_resumes_after_restart_and_draw_is_atomic(self):
        self.storage.initialize()
        self.assertEqual(self.storage.join(101), Registration.NAME)
        restarted = Storage(self.path)
        restarted.initialize()
        self.assertEqual(restarted.join(101), Registration.NAME)
        self.assertEqual(restarted.register_text(101, " ", 1), Registration.NAME)
        self.assertEqual(restarted.register_text(101, "Участник 101", 2), Registration.LETTER)
        self.assertEqual(Storage(self.path).join(101), Registration.LETTER)
        self.assertEqual(Storage(self.path).register_text(101, "Участник 101", 2), Registration.LETTER)
        self.assertEqual(restarted.register_text(101, "Письмо", 3), Registration.COMPLETE)
        self.assertEqual(restarted.join(101), Registration.COMPLETE)
        restarted.join(102)
        self.assertFalse(restarted.prepare_draw())
        restarted.register_text(102, "Участник 102", 4)
        restarted.register_text(102, "Письмо", 5)

        start = Barrier(2, timeout=5)

        def prepare(_):
            start.wait()
            return Storage(self.path).prepare_draw()

        with ThreadPoolExecutor(2) as executor:
            results = list(executor.map(prepare, range(2)))
        self.assertEqual(results, [True, True])
        with restarted.connect() as db:
            pairs = set(map(tuple, db.execute("SELECT GiverId, ReceiverId FROM Participants")))
        self.assertEqual(pairs, {(1, 2), (2, 1)})

        delivery = restarted.retryable_deliveries()[0]

        def claim(_):
            start.wait()
            return Storage(self.path).claim_delivery(delivery["ParticipantId"], delivery["Part"])

        with ThreadPoolExecutor(2) as executor:
            self.assertCountEqual(list(executor.map(claim, range(2))), [True, False])
        restarted.initialize()
        self.assertEqual(restarted.delivery_counts(), {"unknown": 1, "pending": 1})
        self.assertFalse(restarted.claim_delivery(delivery["ParticipantId"], delivery["Part"]))

    def create_legacy_database(self, rows):
        with closing(sqlite3.connect(self.path)) as db:
            db.executescript("""
                CREATE TABLE Users (Id INTEGER PRIMARY KEY, TelegramID INTEGER NOT NULL,
                    FullName TEXT, State INTEGER NOT NULL);
                CREATE TABLE Messages (Id INTEGER PRIMARY KEY,
                    UserId INTEGER NOT NULL REFERENCES Users(Id), Content TEXT NOT NULL);
                CREATE TABLE Participants (Id INTEGER PRIMARY KEY,
                    GiverId INTEGER NOT NULL REFERENCES Users(Id),
                    ReceiverId INTEGER NOT NULL REFERENCES Users(Id));
            """)
            db.executescript(rows)

    def test_existing_database_preserves_registrations_letters_and_assignments(self):
        self.create_legacy_database("""
            INSERT INTO Users VALUES (5, 101, 'Старый участник', 3), (6, 102, 'Участник', 2);
            INSERT INTO Messages VALUES (11, 5, 'Старое письмо');
            INSERT INTO Participants VALUES (21, 6, 5);
        """)
        self.storage.initialize()
        self.assertEqual(self.storage.join(102), Registration.LETTER)
        self.assertTrue(self.storage.prepare_draw())
        self.assertEqual(self.storage.retryable_deliveries(), [])
        self.assertEqual(self.storage.delivery_counts(), {"unknown": 1})
        with self.storage.connect() as db:
            self.assertEqual(tuple(db.execute("SELECT * FROM Messages").fetchone()), (11, 5, "Старое письмо"))
            self.assertEqual(tuple(db.execute("SELECT * FROM Participants").fetchone()), (21, 6, 5))

    def test_legacy_registration_with_state_none_can_start(self):
        self.create_legacy_database("INSERT INTO Users VALUES (5, 101, NULL, 0)")
        self.storage.initialize()
        self.assertEqual(self.storage.join(101), Registration.NAME)
        with self.storage.connect() as db:
            self.assertEqual(db.execute("SELECT Id FROM Users").fetchone()[0], 5)

    def test_invalid_legacy_database_rolls_back_migration(self):
        cases = {
            "Users.TelegramID": "INSERT INTO Users VALUES (1, 101, NULL, 1), (2, 101, NULL, 1)",
            "Messages.UserId": """
                INSERT INTO Users VALUES (1, 101, 'Имя', 3);
                INSERT INTO Messages VALUES (1, 1, 'Первое'), (2, 1, 'Второе');
            """,
            "внешние ключи": "INSERT INTO Participants VALUES (1, 8, 9)",
            "состояние регистрации": "INSERT INTO Users VALUES (1, 101, NULL, 9)",
        }
        for index, (error, rows) in enumerate(cases.items()):
            with self.subTest(error=error):
                self.path = self.path.with_name(f"legacy-{index}.db")
                self.storage = Storage(self.path)
                self.create_legacy_database(rows)
                with self.assertRaisesRegex(ValueError, error):
                    self.storage.initialize()
                with self.storage.connect() as db:
                    names = {row[0] for row in db.execute("SELECT name FROM sqlite_schema")}
                self.assertEqual(names, {"Users", "Messages", "Participants"})

    def test_letter_failure_rolls_back_registration_and_update_id(self):
        self.storage.initialize()
        self.storage.join(101)
        self.storage.register_text(101, "Имя", 1)
        with self.storage.connect(write=True) as db:
            db.execute("""
                CREATE TRIGGER reject_letter BEFORE INSERT ON Messages
                BEGIN SELECT RAISE(ABORT, 'test rejection'); END
            """)
        with self.assertRaises(sqlite3.IntegrityError):
            self.storage.register_text(101, "Письмо", 2)
        self.assertEqual(self.storage.join(101), Registration.LETTER)
        with self.storage.connect(write=True) as db:
            db.execute("DROP TRIGGER reject_letter")
        self.assertEqual(self.storage.register_text(101, "Письмо", 2), Registration.COMPLETE)

    def test_draw_rolls_back_assignments_and_queue_on_insertion_failure(self):
        self.storage.initialize()
        for user in (101, 102):
            self.storage.join(user)
            self.storage.register_text(user, "Имя", 1)
            self.storage.register_text(user, "Письмо", 2)
        with self.storage.connect(write=True) as db:
            db.execute("""
                CREATE TRIGGER reject_delivery BEFORE INSERT ON Deliveries
                WHEN (SELECT COUNT(*) FROM Deliveries) = 1
                BEGIN SELECT RAISE(ABORT, 'test rejection'); END
            """)
        with self.assertRaises(sqlite3.IntegrityError):
            self.storage.prepare_draw()
        self.assertEqual(self.storage.retryable_deliveries(), [])
        with self.storage.connect(write=True) as db:
            self.assertIsNone(db.execute("SELECT 1 FROM Participants").fetchone())
            db.execute("DROP TRIGGER reject_delivery")
        self.assertTrue(self.storage.prepare_draw())
        self.assertEqual(self.storage.delivery_counts(), {"pending": 2})


class DrawTests(unittest.TestCase):
    def test_draw_forms_one_cycle_for_multiple_group_sizes(self):
        self.assertEqual(assign_recipients([]), [])
        self.assertEqual(assign_recipients([1]), [])
        for size in (2, 3, 10, 100):
            with self.subTest(size=size):
                users = list(range(size))
                pairs = assign_recipients(users)
                assignments = dict(pairs)
                self.assertCountEqual([giver for giver, receiver in pairs], users)
                self.assertCountEqual([receiver for giver, receiver in pairs], users)
                visited = {0}
                current = assignments[0]
                while current not in visited:
                    visited.add(current)
                    current = assignments[current]
                self.assertEqual(current, 0)
                self.assertEqual(visited, set(users))

    def test_parts_preserve_long_text_with_emoji(self):
        text = "А" * 4095 + "🎁" * 4096
        parts = message_parts(text)
        self.assertEqual("".join(parts), text)
        self.assertTrue(all(0 < len(part.encode("utf-16-le")) // 2 <= 4096 for part in parts))

    def test_message_at_limit_does_not_split(self):
        text = "🎁" * 2048
        self.assertEqual(message_parts(text), [text])


class TelegramStub(BaseRequest):
    read_timeout = None

    def __init__(self):
        self.calls = []
        self.fail_for = {}
        self.bot_user = {"id": 123456, "is_bot": True, "first_name": "Santa", "username": "santa_test_bot"}

    def sent(self):
        return [params for endpoint, params in self.calls if endpoint == "sendMessage"]

    async def initialize(self):
        pass

    async def shutdown(self):
        pass

    async def do_request(self, url, method, request_data=None, **timeouts):
        endpoint = url.rsplit("/", 1)[-1]
        params = request_data.parameters if request_data else {}
        self.calls.append((endpoint, params))
        if endpoint == "getMe":
            result = self.bot_user
        elif endpoint == "answerCallbackQuery":
            result = True
        elif endpoint == "sendMessage":
            chat_id = params["chat_id"]
            failure = self.fail_for.get((chat_id, params["text"]), self.fail_for.get(chat_id))
            if isinstance(failure, Exception):
                raise failure
            if failure is not None:
                status, error = failure
                return status, json.dumps({"ok": False, "error_code": status, **error}).encode()
            result = {"message_id": 1, "date": 1, "chat": {"id": chat_id, "type": "private"},
                      "text": params["text"]}
        else:
            raise AssertionError(endpoint)
        return 200, json.dumps({"ok": True, "result": result}).encode()


class BotTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.storage = Storage(Path(directory) / "test.db")
        self.storage.initialize()
        self.request = TelegramStub()
        application = (
            Application.builder().token("123456:test").request(self.request)
            .get_updates_request(self.request).build()
        )
        self.bot = SantaBot(self.storage, owner_id=100)
        self.bot.add_handlers(application)
        self.application = await self.enterAsyncContext(application)
        self.addAsyncCleanup(self.bot.stop_delivery, self.application)
        self.next_id = 0

    async def update(self, user_id, text=None, *, chat_type="private", callback=None,
                     edited=False, replay=False, missing_sender=False):
        if replay:
            self.next_id -= 1
        self.next_id += 1
        user = {"id": user_id, "is_bot": False, "first_name": "Тест"}
        chat = {"id": user_id if chat_type == "private" else -1, "type": chat_type}
        message = {"message_id": self.next_id, "date": 1, "chat": chat, "from": user}
        if missing_sender:
            del message["from"]
        data = {"update_id": self.next_id}
        if callback is not None:
            query = {"id": str(self.next_id), "from": user, "chat_instance": "test", "data": callback}
            if chat_type is None:
                query["inline_message_id"] = "inline-id"
            else:
                query["message"] = message
            data["callback_query"] = query
        else:
            if text is None:
                message["photo"] = [{"file_id": "photo", "file_unique_id": "id", "width": 1, "height": 1}]
            else:
                message["text"] = text
                if text.startswith("/"):
                    command = text.split(maxsplit=1)[0]
                    message["entities"] = [{"type": "bot_command", "offset": 0, "length": len(command)}]
            data["edited_message" if edited else "message"] = message
        await self.application.process_update(Update.de_json(data, self.application.bot))

    async def complete(self, user_id, *, name=None, letter=None):
        await self.update(user_id, callback="join")
        await self.update(user_id, name or f"Участник {user_id}")
        await self.update(user_id, letter or f"Письмо {user_id}")

    async def draw_and_wait(self):
        await self.update(100, "/draw")
        if self.bot.delivery_task is not None:
            await asyncio.wait_for(self.bot.delivery_task, 5)

    async def test_start_replies_in_private_and_group_with_join_button(self):
        for chat_type, chat_id in (("private", 101), ("group", -1)):
            with self.subTest(chat=chat_type):
                await self.update(101, "/start@santa_test_bot payload", chat_type=chat_type)
                reply = self.request.sent()[-1]
                self.assertEqual(reply["chat_id"], chat_id)
                self.assertIn("Тайного Санты", reply["text"])
                button = reply["reply_markup"]["inline_keyboard"][0][0]
                self.assertEqual(button["callback_data"], "join")
                self.assertIn("Участвую", button["text"])
        self.assertEqual(self.storage.users(), [])

    async def test_join_from_group_or_inline_message_does_not_register_user(self):
        for chat_type in ("group", "supergroup", None):
            with self.subTest(chat=chat_type):
                await self.update(101, callback="join", chat_type=chat_type)
                endpoint, params = self.request.calls[-1]
                self.assertEqual(endpoint, "answerCallbackQuery")
                self.assertTrue(params["show_alert"])
                self.assertIn("личный чат", params["text"])
        self.assertEqual(self.request.sent(), [])
        self.assertEqual(self.storage.users(), [])

    async def test_registration_resumes_each_step_and_stores_trimmed_values_once(self):
        await self.update(101, callback="join")
        self.assertEqual(self.request.calls[-2][0], "answerCallbackQuery")
        self.assertIn("ФИО", self.request.sent()[-1]["text"])
        await self.update(101, callback="join")
        await self.update(101, " \t ")
        self.assertIn("ФИО", self.request.sent()[-1]["text"])
        await self.update(101, "  Имя Фамилия  ")
        await self.update(101, "  Имя Фамилия  ", replay=True)
        await self.update(101, callback="join")
        await self.update(101, "\t ")
        self.assertIn("напиши письмо", self.request.sent()[-1]["text"])
        await self.update(101, "  Первое письмо\nВторая строка  ")
        self.assertIn("Регистрация завершена", self.request.sent()[-1]["text"])
        self.request.calls.clear()
        await self.update(101, "Посторонний текст")
        await self.update(101, callback="join")
        self.assertEqual(len(self.request.calls), 1)
        endpoint, params = self.request.calls[0]
        self.assertEqual(endpoint, "answerCallbackQuery")
        self.assertTrue(params["show_alert"])
        self.assertIn("уже зарегистрирован", params["text"])
        with self.storage.connect() as db:
            row = db.execute("""
                SELECT TelegramID, FullName, State, Content FROM Users JOIN Messages ON UserId = Users.Id
            """).fetchall()
        self.assertEqual(list(map(tuple, row)), [(101, "Имя Фамилия", 3, "Первое письмо\nВторая строка")])

    async def test_irrelevant_updates_do_not_advance_registration(self):
        await self.update(102, "Имя без регистрации")
        self.assertEqual(self.storage.users(), [])
        await self.update(101, callback="join")
        self.request.calls.clear()
        await self.update(101, callback="join-other")
        await self.update(101, "/unknown")
        await self.update(101, "/start@other_bot")
        await self.update(101, "/start", edited=True)
        await self.update(101, "Отредактированное имя", edited=True)
        await self.update(101, "Имя в группе", chat_type="group")
        await self.update(101)
        self.assertEqual(self.request.calls, [])
        self.assertEqual(self.storage.join(101), Registration.NAME)

    async def test_owner_commands_require_owner_and_private_chat(self):
        await self.complete(101)
        await self.complete(102)
        self.request.calls.clear()
        for command in ("/list", "/draw"):
            for user, chat_type, reply in ((101, "private", "нет прав"),
                                           (101, "group", "нет прав"),
                                           (100, "group", "личный чат")):
                with self.subTest(command=command, user=user, chat=chat_type):
                    await self.update(user, command, chat_type=chat_type)
                    self.assertIn(reply, self.request.sent()[-1]["text"])
        self.assertEqual(len(self.request.sent()), 6)
        self.assertTrue(all("Письмо" not in p["text"] for p in self.request.sent()))
        self.assertEqual(self.storage.delivery_counts(), {})

    async def test_message_without_sender_cannot_register_or_use_owner_commands(self):
        await self.update(100, callback="join")
        self.request.calls.clear()
        await self.update(100, "Имя", missing_sender=True)
        self.assertEqual(self.request.calls, [])
        self.assertEqual(self.storage.join(100), Registration.NAME)
        await self.update(100, "/list", missing_sender=True)
        self.assertIn("нет прав", self.request.sent()[-1]["text"])
        await self.update(100, "/draw", missing_sender=True)
        self.assertIn("нет прав", self.request.sent()[-1]["text"])
        self.assertEqual(self.storage.delivery_counts(), {})

    async def test_list_handles_empty_and_long_results_without_revealing_letters(self):
        await self.update(100, "/list")
        self.assertIn("пуст", self.request.sent()[-1]["text"])
        name = "🎁" * 2048
        await self.complete(5000000000, name=name, letter="Секретное письмо")
        await self.update(102, callback="join")
        self.request.calls.clear()
        await self.update(100, "/list")
        messages = self.request.sent()
        self.assertGreater(len(messages), 1)
        self.assertTrue(all(p["chat_id"] == 100 for p in messages))
        self.assertTrue(all(len(p["text"].encode("utf-16-le")) // 2 <= 4096 for p in messages))
        self.assertEqual("".join(p["text"] for p in messages), f"5000000000 - {name}\n102 - ")

    async def test_draw_waits_for_two_eligible_users(self):
        await self.update(100, "/draw")
        self.assertIn("Недостаточно", self.request.sent()[-1]["text"])
        await self.complete(101)
        await self.update(102, callback="join")
        await self.update(103, callback="join")
        await self.update(103, "Имя")
        with self.storage.connect(write=True) as db:
            db.execute("""
                INSERT INTO Users (Id, TelegramID, FullName, State) VALUES
                (104, 104, 'Без письма', 3), (105, 105, 'Имя', 3), (106, 106, ' ', 3), (107, 107, NULL, 3)
            """)
            db.execute("INSERT INTO Messages (UserId, Content) VALUES (105, ' '), (106, 'Письмо'), (107, 'Письмо')")
        self.request.calls.clear()
        await self.update(100, "/draw")
        self.assertEqual([p["chat_id"] for p in self.request.sent()], [100])
        self.assertIn("Недостаточно", self.request.sent()[0]["text"])
        self.assertEqual(self.storage.delivery_counts(), {})

    async def test_successful_draw_sends_only_matching_letters_and_never_resends(self):
        await self.complete(101)
        await self.complete(102)
        self.request.calls.clear()
        await self.draw_and_wait()
        self.assertEqual(len(self.request.sent()), 4)
        self.assertIn("Рассылка запущена", self.request.sent()[0]["text"])
        messages = {p["chat_id"]: p["text"] for p in self.request.sent()}
        self.assertEqual(set(messages), {100, 101, 102})
        self.assertIn("Участник 102\nПисьмо: Письмо 102", messages[101])
        self.assertIn("Участник 101\nПисьмо: Письмо 101", messages[102])
        self.assertIn("Назначения получили: 2", messages[100])
        self.assertEqual(self.storage.delivery_counts(), {"sent": 2})
        self.request.calls.clear()
        await self.update(100, "/draw")
        self.assertEqual([p["chat_id"] for p in self.request.sent()], [100])

    async def test_failed_delivery_retries_but_timeout_and_late_registration_do_not(self):
        for user in (101, 102, 103):
            await self.complete(user)
        self.request.fail_for = {101: (403, {"description": "Forbidden"}), 102: TimedOut()}
        with self.assertLogs("santabotpython.bot", level="WARNING") as logs:
            await self.draw_and_wait()
        self.assertIn("TimedOut", logs.output[0])
        self.assertEqual(self.storage.delivery_counts(), {"failed": 1, "unknown": 1, "sent": 1})
        self.assertIn("Статус неизвестен: 1", self.request.calls[-1][1]["text"])
        await self.complete(104)
        self.request.fail_for.clear()
        self.storage.initialize()
        self.request.calls.clear()
        await self.draw_and_wait()
        sends = self.request.sent()
        self.assertEqual([p["chat_id"] for p in sends], [100, 101, 100])
        self.assertEqual(self.storage.delivery_counts(), {"sent": 2, "unknown": 1})
        with self.storage.connect() as db:
            recipient = db.execute("""
                SELECT receiver.TelegramID FROM Participants AS p
                JOIN Users AS giver ON giver.Id = p.GiverId
                JOIN Users AS receiver ON receiver.Id = p.ReceiverId
                WHERE giver.TelegramID = 101
            """).fetchone()[0]
        self.assertNotEqual(recipient, 101)
        self.assertIn(f"Письмо: Письмо {recipient}", sends[1]["text"])
        self.assertNotIn("Письмо", sends[2]["text"])

    async def test_multipart_delivery_retries_rejected_part_before_sending_the_rest(self):
        letter = "🎁" * 3000
        await self.complete(101)
        await self.complete(102, letter=letter)
        self.request.calls.clear()
        self.request.fail_for[101] = (400, {"description": "Bad Request: test rejection"})
        await self.draw_and_wait()
        self.assertCountEqual([p["chat_id"] for p in self.request.sent()], [100, 101, 102, 100])
        self.assertEqual(self.storage.delivery_counts(), {"failed": 1, "sent": 1})
        self.request.fail_for.clear()
        self.request.calls.clear()
        await self.draw_and_wait()
        self.assertEqual([p["chat_id"] for p in self.request.sent()], [100, 101, 101, 100])
        full = "".join(p["text"] for p in self.request.sent() if p["chat_id"] == 101)
        self.assertTrue(full.endswith(letter))
        self.assertEqual(self.storage.delivery_counts(), {"sent": 2})

    async def test_unknown_first_part_blocks_continuation(self):
        await self.complete(101)
        await self.complete(102, letter="🎁" * 3000)
        self.request.fail_for[101] = TimedOut()
        self.request.calls.clear()
        with self.assertLogs("santabotpython.bot", level="WARNING"):
            await self.draw_and_wait()
        self.assertCountEqual([p["chat_id"] for p in self.request.sent()], [100, 101, 102, 100])
        self.assertEqual(self.storage.delivery_counts(), {"sent": 1, "unknown": 1})
        self.request.fail_for.clear()
        self.request.calls.clear()
        await self.update(100, "/draw")
        self.assertEqual([p["chat_id"] for p in self.request.sent()], [100])

    async def test_retry_resumes_from_failed_continuation_without_repeating_first_part(self):
        await self.complete(101)
        await self.complete(102, letter="🎁" * 3000)
        self.assertTrue(self.storage.prepare_draw())
        first, continuation = [row["Content"] for row in self.storage.retryable_deliveries()
                               if row["TelegramID"] == 101]
        self.request.fail_for[(101, continuation)] = (403, {"description": "Forbidden"})
        self.request.calls.clear()
        await self.draw_and_wait()
        self.assertEqual([p["text"] for p in self.request.sent() if p["chat_id"] == 101], [first, continuation])
        self.assertEqual(self.storage.delivery_counts(), {"failed": 1, "sent": 1})
        self.request.fail_for.clear()
        self.request.calls.clear()
        await self.draw_and_wait()
        self.assertEqual([p["chat_id"] for p in self.request.sent()], [100, 101, 100])
        self.assertEqual(self.request.sent()[1]["text"], continuation)
        self.assertEqual(self.storage.delivery_counts(), {"sent": 2})

    async def test_rate_limit_pauses_then_resumes_automatically_without_blocking_commands(self):
        for mode, users in (("false", (101, 102)), ("true", (103, 104))):
            with self.subTest(timedelta=mode):
                # Each run needs its own draw and a fresh delivery queue.
                self.storage.path = self.storage.path.with_name(f"rate-{mode}.db")
                self.storage.initialize()
                for user in users:
                    await self.complete(user)
                self.assertTrue(self.storage.prepare_draw())
                first = self.storage.retryable_deliveries()[0]["TelegramID"]
                paused = asyncio.Event()
                resume = asyncio.Event()
                delays = []

                async def pause(seconds):
                    delays.append(seconds)
                    paused.set()
                    await resume.wait()

                self.request.calls.clear()
                self.request.fail_for[first] = (
                    429, {"description": "Too Many Requests", "parameters": {"retry_after": 15}}
                )
                with (
                    patch.dict(os.environ, {"PTB_TIMEDELTA": mode}),
                    patch("santabotpython.bot.sleep", side_effect=pause),
                    warnings.catch_warnings(),
                ):
                    warnings.simplefilter("ignore", DeprecationWarning)
                    await self.update(100, "/draw")
                    self.assertIn("Рассылка запущена", self.request.sent()[0]["text"])
                    await asyncio.wait_for(paused.wait(), 5)
                    self.assertEqual(delays, [15])
                    self.assertEqual([p["chat_id"] for p in self.request.sent()], [100, first])
                    self.assertEqual(self.storage.delivery_counts(), {"failed": 1, "pending": 1})
                    task = self.bot.delivery_task
                    await asyncio.wait_for(self.update(100, "/draw"), 5)
                    self.assertIs(task, self.bot.delivery_task)
                    self.assertIn("Рассылка уже идёт", self.request.sent()[-1]["text"])
                    await self.update(105, "/start")
                    self.assertIn("Тайного Санты", self.request.sent()[-1]["text"])
                    await self.update(105, callback="join")
                    self.assertIn("ФИО", self.request.sent()[-1]["text"])
                    await self.update(100, "/list")
                    self.assertIn("105 -", self.request.sent()[-1]["text"])
                    self.request.fail_for.clear()
                    self.request.calls.clear()
                    resume.set()
                    await asyncio.wait_for(task, 5)
                    self.assertEqual(self.request.sent()[0]["chat_id"], first)
                    self.assertCountEqual([p["chat_id"] for p in self.request.sent()], [*users, 100])
                    self.assertEqual(self.storage.delivery_counts(), {"sent": 2})

    async def test_shutdown_during_retry_wait_leaves_queue_for_next_draw(self):
        await self.complete(101)
        await self.complete(102)
        self.assertTrue(self.storage.prepare_draw())
        first = self.storage.retryable_deliveries()[0]["TelegramID"]
        self.request.fail_for[first] = (
            429, {"description": "Too Many Requests", "parameters": {"retry_after": 60}}
        )
        paused = asyncio.Event()

        async def pause(seconds):
            paused.set()
            await asyncio.Event().wait()

        with patch("santabotpython.bot.sleep", side_effect=pause), patch.dict(os.environ, {"PTB_TIMEDELTA": "true"}):
            await self.update(100, "/draw")
            await asyncio.wait_for(paused.wait(), 5)
            await asyncio.wait_for(self.bot.stop_delivery(self.application), 5)
        self.assertTrue(self.bot.delivery_task.cancelled())
        self.assertEqual(self.storage.delivery_counts(), {"failed": 1, "pending": 1})
        self.storage.initialize()
        self.request.fail_for.clear()
        await self.draw_and_wait()
        self.assertEqual(self.storage.delivery_counts(), {"sent": 2})

    async def test_shutdown_during_send_preserves_unknown_and_next_draw_skips_it(self):
        await self.complete(101)
        await self.complete(102)
        self.assertTrue(self.storage.prepare_draw())
        first, second = [row["TelegramID"] for row in self.storage.retryable_deliveries()]
        entered = asyncio.Event()
        request = self.request.do_request

        async def hold_outgoing_message(url, method, request_data=None, **timeouts):
            if url.endswith("/sendMessage") and request_data.parameters["chat_id"] == first:
                entered.set()
                await asyncio.Event().wait()
            return await request(url, method, request_data, **timeouts)

        with patch.object(self.request, "do_request", side_effect=hold_outgoing_message):
            await self.update(100, "/draw")
            await asyncio.wait_for(entered.wait(), 5)
            await self.update(105, "/start")
            self.assertIn("Тайного Санты", self.request.sent()[-1]["text"])
            await asyncio.wait_for(self.bot.stop_delivery(self.application), 5)
        self.assertEqual(self.storage.delivery_counts(), {"unknown": 1, "pending": 1})
        self.storage.initialize()
        self.request.calls.clear()
        await self.draw_and_wait()
        self.assertEqual([p["chat_id"] for p in self.request.sent()], [100, second, 100])
        self.assertEqual(self.storage.delivery_counts(), {"unknown": 1, "sent": 1})

    async def test_shutdown_during_sqlite_claim_restores_pending_before_telegram_request(self):
        await self.complete(101)
        await self.complete(102)
        entered = asyncio.Event()
        allow_claim = Event()
        claim = self.storage.claim_delivery
        loop = asyncio.get_running_loop()

        def claim_after_shutdown(participant, part):
            loop.call_soon_threadsafe(entered.set)
            if not allow_claim.wait(5):
                raise TimeoutError("Test did not release the SQLite claim")
            return claim(participant, part)

        self.request.calls.clear()
        with patch.object(self.storage, "claim_delivery", side_effect=claim_after_shutdown):
            await self.update(100, "/draw")
            await asyncio.wait_for(entered.wait(), 5)
            stopping = asyncio.create_task(self.bot.stop_delivery(self.application))
            await asyncio.sleep(0)
            allow_claim.set()
            await asyncio.wait_for(stopping, 5)
        self.assertEqual([p["chat_id"] for p in self.request.sent()], [100])
        self.assertEqual(self.storage.delivery_counts(), {"pending": 2})

    async def test_shutdown_waits_for_confirmed_delivery_to_be_saved(self):
        await self.complete(101)
        await self.complete(102)
        entered = asyncio.Event()
        allow_write = Event()
        finish = self.storage.finish_delivery
        loop = asyncio.get_running_loop()

        def finish_after_shutdown(participant, part, status):
            loop.call_soon_threadsafe(entered.set)
            if not allow_write.wait(5):
                raise TimeoutError("Test did not release the SQLite write")
            return finish(participant, part, status)

        with patch.object(self.storage, "finish_delivery", side_effect=finish_after_shutdown):
            await self.update(100, "/draw")
            await asyncio.wait_for(entered.wait(), 5)
            stopping = asyncio.create_task(self.bot.stop_delivery(self.application))
            await asyncio.sleep(0)
            self.assertFalse(stopping.done())
            allow_write.set()
            await asyncio.wait_for(stopping, 5)
        self.assertEqual(self.storage.delivery_counts(), {"sent": 1, "pending": 1})

    async def test_error_handler_logs_exception_type_without_request_details(self):
        self.request.fail_for[101] = TimedOut("test private data")
        with self.assertLogs("santabotpython.bot", level="ERROR") as logs:
            await self.update(101, "/start")
        self.assertIn("TimedOut", logs.output[0])
        self.assertNotIn("test private data", logs.output[0])


class PollingTelegramStub(TelegramStub):
    async def do_request(self, url, method, request_data=None, **timeouts):
        endpoint = url.rsplit("/", 1)[-1]
        if endpoint == "deleteWebhook":
            return 200, b'{"ok":true,"result":true}'
        if endpoint == "getUpdates":
            self.calls.append((endpoint, request_data.parameters))
            if self.calls[-1][1].get("offset") not in (None, 0):
                await asyncio.sleep(0.01)
                return 200, b'{"ok":true,"result":[]}'
            update = {
                "update_id": 1,
                "message": {
                    "message_id": 1, "date": 1, "chat": {"id": 101, "type": "private"},
                    "from": {"id": 101, "is_bot": False, "first_name": "Test"},
                    "text": "/start", "entities": [{"type": "bot_command", "offset": 0, "length": 6}],
                },
            }
            return 200, json.dumps({"ok": True, "result": [update]}).encode()
        response = await super().do_request(url, method, request_data, **timeouts)
        if endpoint == "sendMessage":
            asyncio.get_running_loop().call_soon(self.application.stop_running)
        return response


class StartupTests(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(directory) / "test.db"
        self.environment = {"TOKEN": "123456:test", "OWNER_ID": "100", "DATABASE_PATH": str(self.path)}

    def test_missing_token_exits_before_creating_database(self):
        for value in ("", " "):
            with self.subTest(token=value):
                with patch.dict(os.environ, self.environment | {"TOKEN": value}):
                    with self.assertRaisesRegex(SystemExit, "Задай TOKEN"):
                        main()
                self.assertFalse(self.path.exists())

    def test_invalid_owner_id_exits_before_creating_database(self):
        for value in ("", "abc", "0", "-1"):
            with self.subTest(owner_id=value):
                with patch.dict(os.environ, self.environment | {"OWNER_ID": value}):
                    with self.assertRaisesRegex(SystemExit, "OWNER_ID"):
                        main()
                self.assertFalse(self.path.exists())

    def test_invalid_database_path_exits_before_building_application(self):
        self.path.write_bytes(b"not a database")
        with patch.dict(os.environ, self.environment), patch.object(Application, "builder") as builder:
            with self.assertRaisesRegex(SystemExit, "Ошибка запуска SQLite"):
                main()
        builder.assert_not_called()

    def test_telegram_startup_error_does_not_print_token(self):
        with patch.dict(os.environ, self.environment):
            with patch.object(Application, "run_polling", side_effect=InvalidToken(self.environment["TOKEN"])):
                with self.assertRaisesRegex(SystemExit, "Ошибка запуска Telegram: InvalidToken") as error:
                    main()
        self.assertNotIn(self.environment["TOKEN"], str(error.exception))

    def test_entry_point_polls_and_routes_start_without_network(self):
        request = PollingTelegramStub()

        async def post_init(application):
            request.application = application
            asyncio.get_running_loop().call_later(2, application.stop_running)

        builder = Application.builder().request(request).get_updates_request(request).post_init(post_init)
        self.addCleanup(asyncio.set_event_loop, None)
        with patch.dict(os.environ, self.environment), patch.object(Application, "builder", return_value=builder):
            main()
        self.assertTrue(self.path.is_file())
        polls = [params for endpoint, params in request.calls if endpoint == "getUpdates"]
        self.assertEqual(polls[0]["allowed_updates"], ["message", "callback_query"])
        self.assertEqual(request.application.post_stop.__name__, "stop_delivery")
        self.assertEqual([p["chat_id"] for p in request.sent()], [101])
        self.assertIn("Тайного Санты", request.sent()[0]["text"])
