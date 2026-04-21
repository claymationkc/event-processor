import pytest
from processor import Event, EventProcessor, Operation, cons_apply_op, ObjectStorage
from typing import Callable


@pytest.fixture()
def object_storage_obj() -> ObjectStorage:
    return ObjectStorage({})


@pytest.fixture()
def apply_op(object_storage_obj) -> Callable:
    obj_stor = object_storage_obj
    return cons_apply_op(obj_stor)


@pytest.fixture()
def event() -> Event:
    event = Event(
        seq_num=1,
        record_id="1111",
        table_name="Person",
        payload={
            "serial": "1111",
            "name": "bob jones",
            "email": "bob_bones@email.com",
            "birth_date": "2025-01-01",
        },
        op=Operation.INSERT,
    )
    return event


@pytest.fixture()
def processor(apply_op) -> EventProcessor:
    processor = EventProcessor(1, apply_fn=apply_op)
    return processor


# ===============TEST HELPERS===================
def test_check_seq_num_already_processed_true(processor, event):
    unique_evt = processor._check_seq_num_already_processed(event)
    assert unique_evt is False


def test_check_seq_num_already_processed_false(processor, event):
    processor._add_to_processed(event)
    dupe_evt = processor._check_seq_num_already_processed(event)
    assert dupe_evt is True


def test_increment_seq_num(event, processor):
    processor._increment_nxt_expected_seq_num()
    assert processor.nxt_expected_seq_num == 2


def test_check_event_against_next_seq_num_true(event, processor):
    """Test that the private function correctly checks against the next seq_num
    Takes in event
    Should return True indicating the current seq_num is the next seq_num
    """
    is_next_seq_num = processor._check_event_is_next_seq_num(event)
    assert is_next_seq_num is True


def test_check_event_against_next_seq_num_false(event, processor):
    """Test that the private function correctly checks against the next seq_num
    Takes in event
    Should return False indicating the current seq_num is not the next seq_num
    """
    processor._increment_nxt_expected_seq_num()
    is_next_seq_num = processor._check_event_is_next_seq_num(event)
    assert is_next_seq_num is False


def test_flatten_event_dict(event, processor):
    """test _flatten_event_dict"""
    flattened_dict = processor._flatten_event_dict(event)
    assert isinstance(flattened_dict, dict)
    fields = ["op", "serial", "table_name", "record_id"]
    for field in fields:
        assert field in flattened_dict[1]


def test_flatten_event_dict_exception(): ...


def test_buffer_event(event, processor):
    """Test that the Processor correctly buffers an out of order event
    Parameterize multiple events, 2 in sequence, one out of sequence.
    Assert that the buffer contains the out of order event
    """
    processor._buffer_event(event)
    assert len(processor.out_of_order_buffer) == 1
    assert event.seq_num in processor.out_of_order_buffer


# some events to buffer so we can make sure they flush
@pytest.fixture()
def out_of_order_events() -> list[Event]:
    return [
        Event(
            seq_num=1,
            record_id="P-001",
            table_name="persons",
            payload={"name": "Alice"},
            op=Operation.INSERT,
        ),
        Event(
            seq_num=3,
            record_id="P-002",
            table_name="persons",
            payload={"name": "Bob"},
            op=Operation.INSERT,
        ),
        Event(
            seq_num=4,
            record_id="P-001",
            table_name="persons",
            payload={"name": "Alice Updated"},
            op=Operation.UPDATE,
        ),
        Event(
            seq_num=2,
            record_id="P-003",
            table_name="persons",
            payload={"name": "Carol"},
            op=Operation.INSERT,
        ),
    ]


def test_buffer_flush(out_of_order_events, processor):
    """Test the buffer is correctly flushed and events are played in order once we receive the correct next_sequence_num"""
    for event in out_of_order_events:
        processor.process_event(event)


def test_insert_operation(apply_op, object_storage_obj):
    """Test that the operation is applied correctly against the correct table"""
    ...


def test_update_operation(apply_op, object_storage_obj):
    """Test that the operation is applied correctly against the correct table"""
    ...


def test_delete_operation(apply_op, object_storage_obj):
    """Test that the operation is applied correctly against the correct table"""
    ...


def test_materialization_in_ordered():
    """Test the materialization of a table after a number of events have been processed.
    The input is sent in an ordered fashion in this test

    """


def test_materialization_in_unordered():
    """Test the materialization of a table after a number of events have been processed.
    The input is sent in an unordered fashion in this test

    """
