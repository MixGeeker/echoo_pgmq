"""The AMQP worker reports its table activity so autovacuum can see it."""
import uuid

from proton import Delivery, Message
import pytest

from conftest import eventually

pytestmark = pytest.mark.integration


def messages_activity(admin):
    admin.execute("SELECT pg_stat_clear_snapshot()")
    return admin.execute(
        "SELECT n_tup_ins, n_tup_del FROM pg_stat_user_tables "
        "WHERE relid='echoo_pgmq.messages'::regclass"
    ).fetchone()


def test_worker_message_writes_reach_table_statistics(admin, queue, connect_amqp):
    # A background worker never reaches the backend idle loop that flushes
    # pending statistics; without an explicit report its inserts and deletes
    # stay invisible to autovacuum until the worker exits.
    inserted, deleted = messages_activity(admin)
    connection = connect_amqp()
    sender = connection.create_sender(queue)
    receiver = connection.create_receiver(queue, credit=10)
    count = 5
    for index in range(count):
        assert sender.send(Message(body=f"stat-{index}".encode(), id=uuid.uuid4())).remote_state == Delivery.ACCEPTED
    for _ in range(count):
        receiver.receive(timeout=5)
        receiver.accept()
    receiver.close()
    sender.close()
    eventually(lambda: admin.execute(
        "SELECT message_count FROM echoo_pgmq.queues WHERE name=%s", (queue,)).fetchone()[0] == 0)
    eventually(lambda: (lambda now: now[0] >= inserted + count and now[1] >= deleted + count)(
        messages_activity(admin)), timeout=10)
