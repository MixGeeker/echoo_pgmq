"""An unknown table layout disables the native batch engine instead of
writing columns by position. Runs last: it changes the shared schema."""
import uuid

from proton import Delivery, Message
import pytest

from conftest import eventually

pytestmark = pytest.mark.integration


def test_unknown_messages_layout_falls_back_to_sql_functions(admin, queue, connect_amqp):
    admin.execute("ALTER TABLE echoo_pgmq.messages ADD COLUMN layout_probe integer")
    try:
        connection = connect_amqp()
        sender = connection.create_sender(queue)
        receiver = connection.create_receiver(queue, credit=5)
        bodies = [f"layout-{index}" for index in range(3)]
        for body in bodies:
            # The first publish may be the batch that detects the layout and is
            # rejected; every later operation must go through the SQL path.
            sender.send(Message(body=body, id=uuid.uuid4()))
        assert sender.send(Message(body="after-fallback")).remote_state == Delivery.ACCEPTED
        stored = admin.execute(
            "SELECT count(*) FROM echoo_pgmq.messages m JOIN echoo_pgmq.queues q USING(queue_id) "
            "WHERE q.name=%s AND m.layout_probe IS NULL", (queue,)).fetchone()[0]
        assert stored >= 1
        received = []
        for _ in range(stored):
            received.append(receiver.receive(timeout=5).body)
            receiver.accept()
        assert "after-fallback" in received
        receiver.close()
        sender.close()
        eventually(lambda: admin.execute(
            "SELECT message_count FROM echoo_pgmq.queues WHERE name=%s", (queue,)).fetchone()[0] == 0)
    finally:
        admin.execute("ALTER TABLE echoo_pgmq.messages DROP COLUMN layout_probe")
