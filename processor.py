from dataclasses import dataclass
from enum import Enum, auto
from collections import abc
from typing import Protocol, Callable
import logging

logging.basicConfig(
    level=logging.DEBUG,
    filename="event_processor.log",
    filemode="a",
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)


class BaseStorage(Protocol): ...


@dataclass
class ObjectStorage(BaseStorage):
    table: dict[str, dict[str, dict[str, str]]]


@dataclass
class Database(BaseStorage):
    table: dict[str, dict[str, dict[str, str]]]


class Operation(Enum):
    INSERT = "insert"
    UPDATE = "update"
    DELETE = "delete"


@dataclass(frozen=True)
class Event:
    seq_num: int
    record_id: str
    table_name: str
    payload: dict
    op: Operation


class EventProcessor:

    def __init__(
        self, first_seq_num: str, apply_fn: Callable[[str, str, Operation, dict], None]
    ):
        self.nxt_expected_seq_num = first_seq_num
        self.processed: set = set()
        self.out_of_order_buffer: dict = {}
        self._apply_operation = apply_fn

    def _buffer_event(
        self, event: Event
    ) -> bool:  # this function will need to call _flatten_event_dict
        # flatten event to dict
        flattened_dict = self._flatten_event_dict(event)
        # add dict to self.out_of_oder_buffer
        try:
            self.out_of_order_buffer[event.seq_num] = flattened_dict
            return True
        except Exception:
            return False
        # return true if successful

    # def _flush_buffer(self): ... implement later. for now recursive process_event calls to flush the buffer

    def _flatten_event_dict(self, event: Event) -> dict[str, dict]:
        """This will reduce the op, table_name, and payload into one dict so we can store it in the buffer under the seq_num key
            Returns a dict. the Event should still be available in the context of the calling method
        Args:
            event (Event): _description_

        Returns:
            dict: Flattened dict
        """
        # rought implementation off the top of my head
        return {
            event.seq_num: {
                **event.payload,
                "op": event.op,
                "table_name": event.table_name,
                "record_id": event.record_id,
            }
        }

    def _unflatten_event_dict(self, flattened_dict: dict) -> Event: ...
    def _check_seq_num_already_processed(self, event: Event) -> bool:
        """Return True if the event has already been processed

        Args:
            event (Event): _description_

        Returns:
            bool: True if event processed else False
        """
        return event.seq_num in self.processed

    def _check_event_is_next_seq_num(self, event: Event) -> bool:
        """Return True if current event seq_num is the next one we are expecting

        Args:
            event (Event): _description_

        Returns:
            bool: _description_
        """
        return event.seq_num == self.nxt_expected_seq_num

    def _increment_nxt_expected_seq_num(self):
        self.nxt_expected_seq_num += 1

    def _add_to_processed(self, event: Event):
        self.processed.add(event.seq_num)

    def process_event(
        self, event: Event
    ):  # this will first call the _check_seq_num_already_processed. discard_event if so, continue processing if not. call the _check_event_against_next_seq_num, and either continue processing or buffer_event.

        # 1 check the event has not been processed. if it has discard, if it hasn't continue

        if self._check_seq_num_already_processed(event):
            logging.info(f"event {event.seq_num} already processed. returning..")
            return

        # 2 check the event is the correct next event. if it is continue. if it's not then buffer (buffer must flatten but that is abstracted) and end this run.
        if self._check_event_is_next_seq_num(event):
            logging.info(
                f"event {event.seq_num} was received out of order... buffering.."
            )
            self._buffer_event(event)

    # 3 apply the operation
    # 4 if successful then add to processed and increment next expected seq num
    # 5 check if the next expected seq num is in the buffer, if it is then call process_event()
    # 6 if not then end execution.


# curry apply_op
def cons_apply_op(storage: BaseStorage) -> Callable[[Event], None]:
    """Curry the storage with the returned function.

    Args:
        storage (BaseStorage): _description_

    Returns:
        bool: _description_
    """
    match storage:
        case ObjectStorage():

            def apply(event: Event) -> bool:

                try:
                    match event.op:
                        case Operation.INSERT:
                            storage.table[event.table_name][
                                event.record_id
                            ] = event.payload
                        case Operation.DELETE:
                            ...
                        case Operation.UPDATE:
                            ...
                    return True
                except Exception:
                    return False

        case _:
            raise ValueError(f"Unsupported storage: {type(storage)}")
    return apply


# scaffold out main
def main():
    """Instantiate a processor, listen to queue, process events as they get entered into the queue (deque)"""
    # actually, typically the queue would happen outside of the processor so this logic isn't needed right now. nice to show that we understanding queueing events though.
    # queue = deque()

    # multiple events
    events = {...}

    storage = ObjectStorage()

    apply_op = cons_apply_op(storage)

    processor = EventProcessor(1, apply_fn=apply_op)

    try:
        for event in events:
            processor.process_event(event)
    except Exception as e:
        e

    # maybe create some more events and keep it going?
