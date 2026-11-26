# _index_generator.py
# Copyright 2026 Roger Marsh
# Licence: See LICENCE (BSD licence)

"""Generate records to test ascending and descending order index access.

Single character index values are created.
"""

import os

from .. import record
from ..constants import (
    PRIMARY,
    SECONDARY,
    DEFER,
    BTOD_FACTOR,
    DEFAULT_RECORDS,
    DEFAULT_INCREASE_FACTOR,
    BTOD_CONSTANT,
    DDNAME,
    FILE,
    FOLDER,
    FIELDS,
    FILEDESC,
    FLT,
    INV,
    UAE,
    ORD,
    ONM,
    SPT,
    EO,
    RRN,
    BSIZE,
    BRECPPG,
    BRESERVE,
    BREUSE,
    DSIZE,
    DRESERVE,
    DPGSRES,
    FILEORG,
    DPT_PRIMARY_FIELD_LENGTH,
    ACCESS_METHOD,
    HASH,
    BTREE,
)
from .. import filespec


def generate_filespec(data_generator, default_records=20):
    """Define a minimal FileSpec and return it."""
    ordered, unordered = data_generator.fields()
    tablename = data_generator.tablename
    filedef = {
        PRIMARY: data_generator.primary,
        FILE: filespec.FileSpec.dpt_dsn(tablename),
        DDNAME: tablename.upper(),
    }
    filedef[SECONDARY] = {}
    filedef[FIELDS] = {filedef[PRIMARY]: None}
    for f in ordered:
        filedef[SECONDARY][f] = None
        filedef[FIELDS][f] = {INV: True, ORD: True, ACCESS_METHOD: BTREE}
    for f in unordered:
        filedef[SECONDARY][f] = None
        filedef[FIELDS][f] = {INV: True, ORD: True, ACCESS_METHOD: HASH}
    # Add adjustments to DPT defaults when suitable values are known.
    filedef[DEFAULT_RECORDS] = default_records
    # Return FileSpec
    return filespec.FileSpec(**{tablename: filedef})


class Value(record.ValueData):
    """A value for a record."""

    def __init__(self):
        """Extend, (does nothing else so method will be removed)."""
        super().__init__()

    def pack(self):
        """Extend to return tuple of value and populated indicies."""
        v = super().pack()
        v[1]["Tag"] = self.tags
        return v


def populate(database, data, transaction=True):
    """Create record on database using data, in a transaction by default."""
    Record = record.Record
    tablename = data.tablename
    for tags, text in data.records():
        r = Record(valueclass=Value)
        r.value.load(repr(text))
        r.value.tags = tags
        if transaction:
            database.start_transaction()
        database.put_instance(tablename, r)
        if transaction:
            database.commit()


def populate_many(database, data, transaction=True):
    """Create many records from data, in a transaction by default."""
    Record = record.Record
    tablename = data.tablename
    for tags, text in data.records():
        for t in text:
            r = Record(valueclass=Value)
            r.value.load(repr(t))
            r.value.tags = tags
            if transaction:
                database.start_transaction()
            database.put_instance(tablename, r)
            if transaction:
                database.commit()


def populate_many_two(database, data, transaction=True):
    """Create many records from data, in a transaction by default."""
    Record = record.Record
    tablename = data.tablename
    count = 0
    for tags, text in data.records_two():
        r = Record(valueclass=Value)
        r.value.load(repr(text))
        r.value.tags = tags
        if transaction:
            database.start_transaction()
        database.put_instance(tablename, r)
        count += 1
        if transaction:
            database.commit()


class DataGenerator:
    """Create test data generator for tablename, primary, and data."""

    def __init__(self, tablename=None, primary=None, data=()):
        """Add tablename, primary field name, and data, to instance state."""
        self.tablename = tablename
        self.primary = primary
        self.data = data

    def fields(self):
        """Return tuple of sets of ordered and unordered fields."""
        return {"Tag"}, {"Data"}

    def records(self):
        """Return tuple of index values and data."""
        for data in self.data:
            yield tuple(data), data

    def records_two(self):
        """Return tuple of index values and data."""
        for data in self.data:
            for value, keys in data:
                yield keys, value


if __name__ == "__main__":
    dg = _DataGenerator()
    dg.fields()  # Create a database with these fields.
    for i in dg.records():
        pass  # Populate the database with these records.
