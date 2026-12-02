# test__db.py
# Copyright 2019 Roger Marsh
# Licence: See LICENCE (BSD licence)

"""_db _database tests"""

import unittest
import os
import shutil

try:
    import berkeleydb
except ImportError:  # Not ModuleNotFoundError for Pythons earlier than 3.6
    berkeleydb = None
try:
    import bsddb3
except ImportError:  # Not ModuleNotFoundError for Pythons earlier than 3.6
    bsddb3 = None

from .. import _db
from .. import filespec
from .. import recordset
from .. import recordsetcursor
from .. import recordsetbasecursor
from ..segmentsize import SegmentSize
from ..wherevalues import ValuesClause
from ..bytebit import Bitarray
from ..constants import CONTROL_FILE


class _DB(unittest.TestCase):
    # SegmentSize.db_segment_size_bytes is not reset in this class because
    # only one pass through the test loop is done: for bsddb3.  Compare
    # with modules test__sqlite and test__nosql where two passes are done.

    def setUp(self):
        class _D(_db.Database):
            pass

        self._D = _D

    def tearDown(self):
        self.database = None
        self._D = None
        logdir = "___memlogs_memory_db"
        if os.path.exists(logdir):
            for f in os.listdir(logdir):
                if f.startswith("log."):
                    os.remove(os.path.join(logdir, f))
            os.rmdir(logdir)


def encode(value):
    """Return encoded value.

    This method exists because the bsddb3 package required the value,
    and the tests served both berkeleydb and bsddb3 until Python 3.9
    reached End of Life.

    Debian Pythons after 3.9 use the name bsddb3 which probably refers to
    bsddb3 but could be berkeleydb renamed.

    """
    return value.encode()


class Database___init__:
    def t01(self):
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"__init__\(\) takes from 2 to 7 positional ",
                    "arguments but 8 were given$",
                )
            ),
            self._D,
            *(None, None, None, None, None, None, None),
        )

    def t02(self):
        t = "".join(
            (
                r"(?:type object|solentware_base\.core\.filespec",
                r"\.FileSpec\(\))",
            )
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    t,
                    r" argument after \*\* must be a mapping, ",
                    "not NoneType$",
                )
            ),
            self._D,
            *(None,),
        )
        self.assertIsInstance(self._D({}), self._D)
        self.assertIsInstance(self._D(filespec.FileSpec()), self._D)

    def t03(self):
        self.assertRaisesRegex(
            _db.DatabaseError,
            "".join(("Database folder name {} is not valid$",)),
            self._D,
            *({},),
            **dict(folder={}),
        )

    def t04(self):
        self.assertRaisesRegex(
            _db.DatabaseError,
            "".join(("Database environment must be a dictionary$",)),
            self._D,
            *({},),
            **dict(environment=[]),
        )

    def t05(self):
        database = self._D({}, folder="a")
        self.assertIsInstance(database, self._D)
        self.assertEqual(os.path.basename(database.home_directory), "a")
        self.assertEqual(os.path.basename(database.database_file), "a")
        self.assertEqual(
            os.path.basename(os.path.dirname(database.database_file)), "a"
        )
        self.assertEqual(database.specification, {})
        self.assertEqual(database.segment_size_bytes, 4000)
        self.assertEqual(database.dbenv, None)
        self.assertEqual(database.table, {})
        self.assertEqual(database.dbtxn, None)
        self.assertEqual(database._dbe, None)
        self.assertEqual(database.segment_table, {})
        self.assertEqual(database.ebm_control, {})
        self.assertEqual(database._real_segment_size_bytes, False)
        self.assertEqual(database._initial_segment_size_bytes, 4000)
        self.assertEqual(database._file_per_database, False)
        self.assertEqual(database._initial_file_per_database, False)
        # Following test may not pass when run by unittest discovery
        # because other test modules may change the tested value.
        # self.assertEqual(SegmentSize.db_segment_size_bytes, 4096)
        database.set_segment_size()
        self.assertEqual(SegmentSize.db_segment_size_bytes, 4000)

    def t06(self):
        database = self._D({})
        self.assertEqual(database.home_directory, None)
        self.assertEqual(database.database_file, None)

    # This combination of folder and segment_size_bytes arguments is used
    # for unittests, except for one to see a non-memory database with a
    # realistic segment size.
    def t07(self):
        database = self._D({}, segment_size_bytes=None)
        self.assertEqual(database.segment_size_bytes, None)
        database.set_segment_size()
        self.assertEqual(SegmentSize.db_segment_size_bytes, 16)


# Transaction methods, except start_transaction, do not raise exceptions if
# called when no database open but do nothing.
class Database_transaction_methods:
    def setup_detail(self):
        self.database = self._D({})

    def t01_start_transaction(self):
        self.assertEqual(self.database.dbenv, None)
        # The _sqlite and _nosql modules just keep going without starting a
        # transaction.  Perhaps _db should too.
        self.assertRaisesRegex(
            AttributeError,
            "".join(("'NoneType' object has no attribute 'txn_begin'$",)),
            self.database.start_transaction,
        )

    def t02_backout(self):
        self.assertEqual(self.database.dbenv, None)
        self.database.backout()

    def t03_commit(self):
        self.assertEqual(self.database.dbenv, None)
        self.database.commit()

    def t04(self):
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"start_transaction\(\) takes 1 positional argument ",
                    "but 2 were given$",
                )
            ),
            self.database.start_transaction,
            *(None,),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"backout\(\) takes 1 positional argument ",
                    "but 2 were given$",
                )
            ),
            self.database.backout,
            *(None,),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"commit\(\) takes 1 positional argument ",
                    "but 2 were given$",
                )
            ),
            self.database.commit,
            *(None,),
        )


# Methods which do not require database to be open.
class DatabaseInstance:
    def setup_detail(self):
        self.database = self._D({})

    def t01_validate_segment_size_bytes(self):
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"_validate_segment_size_bytes\(\) missing 1 ",
                    "required positional argument: 'segment_size_bytes'$",
                )
            ),
            self.database._validate_segment_size_bytes,
        )
        self.assertRaisesRegex(
            _db.DatabaseError,
            "".join(("Database segment size must be an int$",)),
            self.database._validate_segment_size_bytes,
            *("a",),
        )
        self.assertRaisesRegex(
            _db.DatabaseError,
            "".join(("Database segment size must be more than 0$",)),
            self.database._validate_segment_size_bytes,
            *(0,),
        )
        self.assertEqual(
            self.database._validate_segment_size_bytes(None), None
        )
        self.assertEqual(self.database._validate_segment_size_bytes(1), None)

    def t02_environment_flags(self):
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"environment_flags\(\) missing 1 required ",
                    "positional argument: 'dbe'$",
                )
            ),
            self.database.environment_flags,
        )
        dbe = self.get_connection_class()
        self.assertEqual(
            self.database.environment_flags(dbe),
            (
                dbe.DB_CREATE
                | dbe.DB_RECOVER
                | dbe.DB_INIT_MPOOL
                | dbe.DB_INIT_LOCK
                | dbe.DB_INIT_LOG
                | dbe.DB_INIT_TXN
                | dbe.DB_PRIVATE
            ),
        )

    def t03_encode_record_number(self):
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"encode_record_number\(\) missing 1 required ",
                    "positional argument: 'key'$",
                )
            ),
            self.database.encode_record_number,
        )
        self.assertEqual(self.database.encode_record_number(1), b"1")

    def t04_decode_record_number(self):
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"decode_record_number\(\) missing 1 required ",
                    "positional argument: 'skey'$",
                )
            ),
            self.database.decode_record_number,
        )
        self.assertEqual(self.database.decode_record_number(b"1"), 1)

    def t05_encode_record_selector(self):
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"encode_record_selector\(\) missing 1 required ",
                    "positional argument: 'key'$",
                )
            ),
            self.database.encode_record_selector,
        )
        self.assertEqual(self.database.encode_record_selector("a"), b"a")

    def t06_make_recordset(self):
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"recordlist_nil\(\) takes from 2 to 3 ",
                    "positional arguments but 4 were given$",
                )
            ),
            self.database.recordlist_nil,
            *(None, None, None),
        )
        self.assertIsInstance(
            self.database.recordlist_nil("a"), recordset.RecordList
        )


# Memory databases are used for these tests.
class Database_open_database:
    def t01(self):
        self.database = self._D({})
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"open_database\(\) takes from 2 to 3 ",
                    "positional arguments but 4 were given$",
                )
            ),
            self.database.open_database,
            *(None, None, None),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"close_database\(\) takes 1 positional argument ",
                    "but 2 were given$",
                )
            ),
            self.database.close_database,
            *(None,),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"close_database_contexts\(\) takes from 1 to 2 ",
                    "positional arguments but 3 were given$",
                )
            ),
            self.database.close_database_contexts,
            *(None, None),
        )

    def t02(self):
        self.database = self._D({})
        self.database.open_database(self.get_connection_class())
        self.assertEqual(SegmentSize.db_segment_size_bytes, 4000)
        self.assertEqual(self.database.home_directory, None)
        self.assertEqual(self.database.database_file, None)
        self.assertEqual(self.database.dbenv.__class__.__name__, "DBEnv")

    def t03(self):
        self.database = self._D({}, segment_size_bytes=None)
        self.database.open_database(self.get_connection_class())
        self.assertEqual(SegmentSize.db_segment_size_bytes, 16)
        self.assertEqual(self.database.home_directory, None)
        self.assertEqual(self.database.database_file, None)
        self.assertEqual(self.database.dbenv.__class__.__name__, "DBEnv")

    def t04_close_database(self):
        self.database = self._D({}, segment_size_bytes=None)
        self.database.open_database(self.get_connection_class())
        self.database.close_database()
        self.assertEqual(self.database.dbenv, None)
        self.database.close_database()
        self.assertEqual(self.database.dbenv, None)

    def t05_close_database_contexts(self):
        self.database = self._D({}, segment_size_bytes=None)
        self.database.open_database(self.get_connection_class())
        self.database.close_database_contexts()
        self.assertEqual(self.database.dbenv, None)
        self.database.close_database_contexts()
        self.assertEqual(self.database.dbenv, None)

    def t06(self):
        self.database = self._D({"file1": {"field1"}})
        self.database.open_database(self.get_connection_class())
        self.check_specification()

    def t07(self):
        self.database = self._D(filespec.FileSpec(**{"file1": {"field1"}}))
        self.database.open_database(self.get_connection_class())
        self.check_specification()

    def t08(self):
        self.database = self._D(
            filespec.FileSpec(**{"file1": {"field1"}, "file2": {"field2"}})
        )
        self.database.open_database(
            self.get_connection_class(), files={"file1"}
        )
        self.check_specification()

    def t09(self):
        self.database = self._D(
            filespec.FileSpec(**{"file1": {"field1"}, "file2": ()})
        )
        d = self.database
        d.open_database(self.get_connection_class())
        self.assertEqual(
            set(d.table), {"file1", "___control", "file1_field1", "file2"}
        )
        self.assertEqual(set(d.segment_table), {"file1", "file2"})
        self.assertEqual(set(d.ebm_control), {"file1", "file2"})
        for v in d.ebm_control.values():
            self.assertIsInstance(v, _db.ExistenceBitmapControl)
        c = 0
        o = set()
        for t in (
            d.table,
            d.segment_table,
        ):
            for v in t.values():
                if isinstance(v, list):
                    for i in v:
                        self.assertEqual(i.__class__.__name__, "DB")
                        c += 1
                        o.add(i)
                else:
                    self.assertEqual(v.__class__.__name__, "DB")
                    c += 1
                    o.add(v)
        for t in (d.ebm_control,):
            for v in t.values():
                self.assertEqual(v.ebm_table.__class__.__name__, "DB")
                c += 1
                o.add(v)
        self.assertEqual(c, len(o))

    def t10_file_name_for_database(self):
        self.database = self._D(
            filespec.FileSpec(**{"file1": {"field1"}, "file2": ()})
        )
        d = self.database
        self.assertEqual(d._file_per_database, False)
        self.assertEqual(d.database_file, None)
        self.assertEqual(d.file_name_for_database("file1"), None)
        d._file_per_database = True
        self.assertEqual(d.home_directory, None)
        self.assertEqual(d.file_name_for_database("file1"), "file1")
        d.home_directory = "home"
        self.assertEqual(
            d.file_name_for_database("file1"),
            os.path.join("home", "file1"),
        )

    def t11_checkpoint_before_close_dbenv(self):
        self.database = self._D(filespec.FileSpec())
        d = self.database
        d.open_database(self.get_connection_class())
        self.assertEqual(d.checkpoint_before_close_dbenv(), None)

    # Comment in _db.py suggests this method is not needed.
    def t12_is_database_file_active(self):
        self.database = self._D(
            filespec.FileSpec(**{"file1": {"field1"}, "file2": ()})
        )
        d = self.database
        self.assertRaisesRegex(
            KeyError,
            "'file1'$",
            d.is_database_file_active,
            *("file1",),
        )
        d.open_database(self.get_connection_class())
        self.assertEqual(d.is_database_file_active("file1"), True)
        x = d.table["file1"]
        d.table["file1"] = None
        self.assertEqual(d.is_database_file_active("file1"), False)
        d.table["file1"] = x

    def check_specification(self):
        d = self.database
        self.assertEqual(set(d.table), {"file1", "___control", "file1_field1"})
        self.assertEqual(set(d.segment_table), {"file1"})
        self.assertEqual(set(d.ebm_control), {"file1"})
        for v in d.ebm_control.values():
            self.assertIsInstance(v, _db.ExistenceBitmapControl)
        c = 0
        o = set()
        for t in (
            d.table,
            d.segment_table,
        ):
            for v in t.values():
                if isinstance(v, list):
                    for i in v:
                        self.assertEqual(i.__class__.__name__, "DB")
                        c += 1
                        o.add(i)
                else:
                    self.assertEqual(v.__class__.__name__, "DB")
                    c += 1
                    o.add(v)
        for t in (d.ebm_control,):
            for v in t.values():
                self.assertEqual(v.ebm_table.__class__.__name__, "DB")
                c += 1
                o.add(v)
        self.assertEqual(c, len(o))


# Memory databases cannot be used for these tests.
class Database_add_field_to_existing_database:

    def t13_add_field_to_open_database(self):
        folder = "aaaa"
        database = self._D({"file1": {"field1"}}, folder=folder)
        database.open_database(self.get_connection_class())
        self.assertEqual(
            set(database.table.keys()),
            set(["___control", "file1", "file1_field1"]),
        )
        database.close_database()
        database.specification["file1"]["secondary"]["Newfield"] = None
        database.specification["file1"]["fields"]["Newfield"] = {}
        self.assertRaisesRegex(
            filespec.FileSpecError,
            "".join(
                (
                    "Specification does not have same fields for each ",
                    "file as defined in this FileSpec$",
                )
            ),
            database.open_database,
            *(self.get_connection_class(),),
        )
        self.assertEqual(set(database.table.keys()), set([]))
        shutil.rmtree(folder)


class Database_do_database_task:

    def t01_do_database_task(self):
        def m(*a, **k):
            pass

        self.database = self._AD(None)
        d = self.database
        d.open_database()
        self.assertEqual(d.do_database_task(m), None)


class DatabaseTransactions:
    # Second start_transaction does nothing.
    def t01(self):
        self.database.start_transaction()
        self.database.start_transaction()

    def t02(self):
        self.database.start_transaction()
        self.database.backout()

    def t03(self):
        self.database.start_transaction()
        self.database.commit()

    # Bare backout does nothing.
    def t04(self):
        self.database.backout()

    # Bare commit does nothing.
    def t05(self):
        self.database.commit()


class Database_put_replace_delete:
    def t01(self):
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"put\(\) missing 3 required positional arguments: ",
                    "'file', 'key', and 'value'$",
                )
            ),
            self.database.put,
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"replace\(\) missing 4 required positional ",
                    "arguments: ",
                    "'file', 'key', 'oldvalue', and 'newvalue'$",
                )
            ),
            self.database.replace,
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"delete\(\) missing 3 required positional ",
                    "arguments: 'file', 'key', and 'value'$",
                )
            ),
            self.database.delete,
        )

    def t02_put(self):
        recno = self.database.put("file1", None, "new value")
        self.assertEqual(recno, 1)

    def t03_put(self):
        self.assertEqual(self.database.put("file1", 2, "new value"), None)
        recno = self.database.put("file1", None, "new value")
        self.assertEqual(recno, 3)

    def t04_put(self):
        recno = self.database.put("file1", None, "new value")
        self.assertEqual(recno, 1)
        self.assertEqual(self.database.put("file1", 1, "renew value"), None)
        recno = self.database.put("file1", None, "other value")
        self.assertEqual(recno, 2)

    def t05_replace(self):
        self.assertEqual(
            self.database.replace("file1", 1, "new value", "renew value"),
            None,
        )

    def t06_delete(self):
        self.assertEqual(self.database.delete("file1", 1, "new value"), None)


class Database_methods:
    def t01(self):
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"get_primary_record\(\) missing 2 required ",
                    "positional arguments: 'file' and 'key'$",
                )
            ),
            self.database.get_primary_record,
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"remove_record_from_ebm\(\) missing 2 required ",
                    "positional arguments: 'file' and 'deletekey'$",
                )
            ),
            self.database.remove_record_from_ebm,
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"add_record_to_ebm\(\) missing 2 required ",
                    "positional arguments: 'file' and 'putkey'$",
                )
            ),
            self.database.add_record_to_ebm,
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"get_high_record_number\(\) missing 1 required ",
                    "positional argument: 'file'$",
                )
            ),
            self.database.get_high_record_number,
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"recordlist_record_number\(\) takes from 2 to 4 ",
                    "positional arguments but 5 were given$",
                )
            ),
            self.database.recordlist_record_number,
            *(None, None, None, None),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"recordlist_record_number_range\(\) takes from 2 ",
                    "to 5 positional arguments but 6 were given$",
                )
            ),
            self.database.recordlist_record_number_range,
            *(None, None, None, None, None),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"recordlist_ebm\(\) takes from 2 to 3 ",
                    "positional arguments but 4 were given$",
                )
            ),
            self.database.recordlist_ebm,
            *(None, None, None),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"get_table_connection\(\) missing 1 required ",
                    "positional argument: 'file'$",
                )
            ),
            self.database.get_table_connection,
        )

    def t02_get_primary_record(self):
        self.assertEqual(self.database.get_primary_record("file1", None), None)

    def t03_get_primary_record(self):
        self.assertEqual(self.database.get_primary_record("file1", 1), None)

    def t04_get_primary_record(self):
        self.database.put("file1", None, "new value")
        self.assertEqual(
            self.database.get_primary_record("file1", 1), (1, "new value")
        )

    def t05_remove_record_from_ebm(self):
        self.assertRaisesRegex(
            _db.DatabaseError,
            "Existence bit map for segment does not exist$",
            self.database.remove_record_from_ebm,
            *("file1", 2),
        )

    def t06_remove_record_from_ebm(self):
        self.assertEqual(self.database.add_record_to_ebm("file1", 2), (0, 2))
        self.assertEqual(
            self.database.remove_record_from_ebm("file1", 2), (0, 2)
        )

    def t07_add_record_to_ebm(self):
        self.assertEqual(self.database.add_record_to_ebm("file1", 2), (0, 2))
        self.assertEqual(self.database.add_record_to_ebm("file1", 4), (0, 4))

    def t08_get_high_record(self):
        self.assertEqual(self.database.get_high_record_number("file1"), None)

    def t14_recordset_record_number(self):
        self.assertIsInstance(
            self.database.recordlist_record_number("file1"),
            recordset.RecordList,
        )

    def t15_recordset_record_number(self):
        self.assertIsInstance(
            self.database.recordlist_record_number("file1", key=2),
            recordset.RecordList,
        )

    def t16_recordset_record_number(self):
        self.database.table["file1"].put(1, encode("Some value"))
        values = b"\x40" + b"\x00" * (SegmentSize.db_segment_size_bytes - 1)
        self.database.ebm_control["file1"].ebm_table.put(1, values)
        rl = self.database.recordlist_record_number("file1", key=1)
        self.assertIsInstance(rl, recordset.RecordList)
        self.assertEqual(rl.count_records(), 1)

    def t17_recordset_record_number_range(self):
        self.assertIsInstance(
            self.database.recordlist_record_number_range("file1"),
            recordset.RecordList,
        )

    def t18_recordset_record_number_range(self):
        self.create_ebm()
        rs = self.database.recordlist_record_number_range(
            "file1", keystart=0, keyend=2000
        )
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(
            rs[0].tobytes(),
            b"".join(
                (
                    b"\x7f\xff\xff\xff\xff\xff\xff\xff",
                    b"\xff\xff\xff\xff\xff\xff\xff\xff",
                )
            ),
        )

    def t19_recordset_record_number_range(self):
        self.create_ebm()
        rs = self.database.recordlist_record_number_range("file1", keystart=10)
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(
            rs[0].tobytes(),
            b"".join(
                (
                    b"\x00\x3f\xff\xff\xff\xff\xff\xff",
                    b"\xff\xff\xff\xff\xff\xff\xff\xff",
                )
            ),
        )

    def t20_recordset_record_number_range(self):
        self.create_ebm()
        rs = self.database.recordlist_record_number_range("file1", keyend=35)
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(
            rs[0].tobytes(),
            b"".join(
                (
                    b"\x7f\xff\xff\xff\xf0\x00\x00\x00",
                    b"\x00\x00\x00\x00\x00\x00\x00\x00",
                )
            ),
        )

    def t21_recordset_record_number_range(self):
        self.create_ebm()
        rs = self.database.recordlist_record_number_range(
            "file1", keystart=10, keyend=35
        )
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(
            rs[0].tobytes(),
            b"".join(
                (
                    b"\x00\x3f\xff\xff\xf0\x00\x00\x00",
                    b"\x00\x00\x00\x00\x00\x00\x00\x00",
                )
            ),
        )

    def t22_recordset_record_number_range(self):
        self.create_ebm()
        self.create_ebm_extra()
        self.create_ebm_extra()
        self.create_ebm_extra()
        rs = self.database.recordlist_record_number_range(
            "file1", keystart=170, keyend=350
        )
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 2)
        self.assertEqual(
            rs[1].tobytes(),
            b"".join(
                (
                    b"\x00\x00\x00\x00\x00\x3f\xff\xff",
                    b"\xff\xff\xff\xff\xff\xff\xff\xff",
                )
            ),
        )
        self.assertEqual(
            rs[2].tobytes(),
            b"".join(
                (
                    b"\xff\xff\xff\xff\xff\xff\xff\xff",
                    b"\xff\xff\xff\xfe\x00\x00\x00\x00",
                )
            ),
        )

    def t23_recordset_record_number_range(self):
        self.create_ebm()
        self.create_ebm_extra()
        self.create_ebm_extra()
        self.create_ebm_extra()
        rs = self.database.recordlist_record_number_range(
            "file1", keystart=350, keyend=170
        )
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 0)

    def t24_recordset_ebm(self):
        self.assertIsInstance(
            self.database.recordlist_ebm("file1"), recordset.RecordList
        )

    def t25_recordset_ebm(self):
        self.create_ebm()
        self.assertIsInstance(
            self.database.recordlist_ebm("file1"), recordset.RecordList
        )

    def t26_get_table_connection(self):
        self.assertEqual(
            self.database.get_table_connection("file1").__class__.__name__,
            "DB",
        )

    def create_ebm(self):
        values = b"\x7f" + b"\xff" * (SegmentSize.db_segment_size_bytes - 1)
        self.database.ebm_control["file1"].ebm_table.put(1, values)

    def create_ebm_extra(self):
        values = b"\xff" + b"\xff" * (SegmentSize.db_segment_size_bytes - 1)
        self.database.ebm_control["file1"].ebm_table.append(values)


class Database_find_values_empty:
    def setup_detail(self):
        self.valuespec = ValuesClause()
        self.valuespec.field = "field1"

    def get_keys(self):
        return [i for i in self.database.find_values(self.valuespec, "file1")]

    def t01_find_values(self):
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"find_values_ascending\(\) missing 2 required ",
                    "positional arguments: 'valuespec' and 'file'$",
                )
            ),
            self.database.find_values,
        )

    def t02_find_values(self):
        self.valuespec.above_value = "b"
        self.valuespec.below_value = "d"
        self.assertEqual(self.get_keys(), [])

    def t03_find_values(self):
        self.valuespec.above_value = "b"
        self.valuespec.to_value = "d"
        self.assertEqual(self.get_keys(), [])

    def t04_find_values(self):
        self.valuespec.from_value = "b"
        self.valuespec.to_value = "d"
        self.assertEqual(self.get_keys(), [])

    def t05_find_values(self):
        self.valuespec.from_value = "b"
        self.valuespec.below_value = "d"
        self.assertEqual(self.get_keys(), [])

    def t06_find_values(self):
        self.valuespec.above_value = "b"
        self.assertEqual(self.get_keys(), [])

    def t07_find_values(self):
        self.valuespec.from_value = "b"
        self.assertEqual(self.get_keys(), [])

    def t08_find_values(self):
        self.valuespec.to_value = "d"
        self.assertEqual(self.get_keys(), [])

    def t09_find_values(self):
        self.valuespec.below_value = "d"
        self.assertEqual(self.get_keys(), [])

    def t10_find_values(self):
        self.assertEqual(self.get_keys(), [])


class Database_find_values:
    def setup_detail(self):
        for key in ("d", "e", "c", "dk", "f"):
            self.database.table["file1_field1"].put(
                key.encode(), encode("values")
            )
        self.valuespec = ValuesClause()
        self.valuespec.field = "field1"

    def get_keys(self):
        return [i for i in self.database.find_values(self.valuespec, "file1")]

    def t11_find_values_01(self):
        ae = self.assertEqual
        keys = self.get_keys()
        ae(len(keys), 5)
        ae(set(keys), set(("d", "e", "c", "dk", "f")))

    def t11_find_values_02_above_below(self):
        ae = self.assertEqual
        self.valuespec.above_value = "c"
        self.valuespec.below_value = "f"
        keys = self.get_keys()
        ae(len(keys), 3)
        ae(set(keys), set(("d", "e", "dk")))

    def t11_find_values_03_above_to(self):
        ae = self.assertEqual
        self.valuespec.above_value = "c"
        self.valuespec.to_value = "e"
        keys = self.get_keys()
        ae(len(keys), 3)
        ae(set(keys), set(("d", "e", "dk")))

    def t11_find_values_04_from_to(self):
        ae = self.assertEqual
        self.valuespec.from_value = "c"
        self.valuespec.to_value = "dr"
        keys = self.get_keys()
        ae(len(keys), 3)
        ae(set(keys), set(("d", "c", "dk")))

    def t11_find_values_05_from_below(self):
        ae = self.assertEqual
        self.valuespec.from_value = "d"
        self.valuespec.below_value = "e"
        keys = self.get_keys()
        ae(len(keys), 2)
        ae(set(keys), set(("d", "dk")))

    def t11_find_values_06_above(self):
        ae = self.assertEqual
        self.valuespec.above_value = "d"
        keys = self.get_keys()
        ae(len(keys), 3)
        ae(set(keys), set(("e", "dk", "f")))

    def t11_find_values_07_from(self):
        ae = self.assertEqual
        self.valuespec.from_value = "d"
        keys = self.get_keys()
        ae(len(keys), 4)
        ae(set(keys), set(("d", "e", "dk", "f")))

    def t11_find_values_08_to(self):
        ae = self.assertEqual
        self.valuespec.to_value = "dk"
        keys = self.get_keys()
        ae(len(keys), 3)
        ae(set(keys), set(("d", "c", "dk")))

    def t11_find_values_09_below(self):
        ae = self.assertEqual
        self.valuespec.below_value = "dk"
        keys = self.get_keys()
        ae(len(keys), 2)
        ae(set(keys), set(("d", "c")))


class Database_find_values_ascending_empty:
    def setup_detail(self):
        self.valuespec = ValuesClause()
        self.valuespec.field = "field1"

    def get_keys(self):
        return [
            i
            for i in self.database.find_values_ascending(
                self.valuespec, "file1"
            )
        ]

    def t01_find_values_ascending(self):
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"find_values_ascending\(\) missing 2 required ",
                    "positional arguments: 'valuespec' and 'file'$",
                )
            ),
            self.database.find_values_ascending,
        )

    def t02_find_values_ascending(self):
        self.valuespec.above_value = "b"
        self.valuespec.below_value = "d"
        self.assertEqual(self.get_keys(), [])

    def t03_find_values_ascending(self):
        self.valuespec.above_value = "b"
        self.valuespec.to_value = "d"
        self.assertEqual(self.get_keys(), [])

    def t04_find_values_ascending(self):
        self.valuespec.from_value = "b"
        self.valuespec.to_value = "d"
        self.assertEqual(self.get_keys(), [])

    def t05_find_values_ascending(self):
        self.valuespec.from_value = "b"
        self.valuespec.below_value = "d"
        self.assertEqual(self.get_keys(), [])

    def t06_find_values_ascending(self):
        self.valuespec.above_value = "b"
        self.assertEqual(self.get_keys(), [])

    def t07_find_values_ascending(self):
        self.valuespec.from_value = "b"
        self.assertEqual(self.get_keys(), [])

    def t08_find_values_ascending(self):
        self.valuespec.to_value = "d"
        self.assertEqual(self.get_keys(), [])

    def t09_find_values_ascending(self):
        self.valuespec.below_value = "d"
        self.assertEqual(self.get_keys(), [])

    def t10_find_values_ascending(self):
        self.assertEqual(self.get_keys(), [])


class Database_find_values_ascending:
    def setup_detail(self):
        for key in ("d", "e", "c", "dk", "f"):
            self.database.table["file1_field1"].put(
                key.encode(), encode("values")
            )
        self.valuespec = ValuesClause()
        self.valuespec.field = "field1"

    def get_keys(self):
        return [
            i
            for i in self.database.find_values_ascending(
                self.valuespec, "file1"
            )
        ]

    def t11_find_values_ascending_01(self):
        ae = self.assertEqual
        keys = self.get_keys()
        ae(len(keys), 5)
        ae(keys, ["c", "d", "dk", "e", "f"])

    def t11_find_values_ascending_02_above_below(self):
        ae = self.assertEqual
        self.valuespec.above_value = "c"
        self.valuespec.below_value = "f"
        keys = self.get_keys()
        ae(len(keys), 3)
        ae(keys, ["d", "dk", "e"])

    def t11_find_values_ascending_03_above_to(self):
        ae = self.assertEqual
        self.valuespec.above_value = "c"
        self.valuespec.to_value = "e"
        keys = self.get_keys()
        ae(len(keys), 3)
        ae(keys, ["d", "dk", "e"])

    def t11_find_values_ascending_04_from_to(self):
        ae = self.assertEqual
        self.valuespec.from_value = "c"
        self.valuespec.to_value = "dr"
        keys = self.get_keys()
        ae(len(keys), 3)
        ae(keys, ["c", "d", "dk"])

    def t11_find_values_ascending_05_from_below(self):
        ae = self.assertEqual
        self.valuespec.from_value = "d"
        self.valuespec.below_value = "e"
        keys = self.get_keys()
        ae(len(keys), 2)
        ae(keys, ["d", "dk"])

    def t11_find_values_ascending_06_above(self):
        ae = self.assertEqual
        self.valuespec.above_value = "d"
        keys = self.get_keys()
        ae(len(keys), 3)
        ae(keys, ["dk", "e", "f"])

    def t11_find_values_ascending_07_from(self):
        ae = self.assertEqual
        self.valuespec.from_value = "d"
        keys = self.get_keys()
        ae(len(keys), 4)
        ae(keys, ["d", "dk", "e", "f"])

    def t11_find_values_ascending_08_to(self):
        ae = self.assertEqual
        self.valuespec.to_value = "dk"
        keys = self.get_keys()
        ae(len(keys), 3)
        ae(keys, ["c", "d", "dk"])

    def t11_find_values_ascending_09_below(self):
        ae = self.assertEqual
        self.valuespec.below_value = "dk"
        keys = self.get_keys()
        ae(len(keys), 2)
        ae(keys, ["c", "d"])


class Database_find_values_descending_empty:
    def setup_detail(self):
        self.valuespec = ValuesClause()
        self.valuespec.field = "field1"

    def get_keys(self):
        return [
            i
            for i in self.database.find_values_descending(
                self.valuespec, "file1"
            )
        ]

    def t01_find_values_descending(self):
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"find_values_descending\(\) missing 2 required ",
                    "positional arguments: 'valuespec' and 'file'$",
                )
            ),
            self.database.find_values_descending,
        )

    def t02_find_values_descending(self):
        self.valuespec.above_value = "b"
        self.valuespec.below_value = "d"
        self.assertEqual(self.get_keys(), [])

    def t03_find_values_descending(self):
        self.valuespec.above_value = "b"
        self.valuespec.to_value = "d"
        self.assertEqual(self.get_keys(), [])

    def t04_find_values_descending(self):
        self.valuespec.from_value = "b"
        self.valuespec.to_value = "d"
        self.assertEqual(self.get_keys(), [])

    def t05_find_values_descending(self):
        self.valuespec.from_value = "b"
        self.valuespec.below_value = "d"
        self.assertEqual(self.get_keys(), [])

    def t06_find_values_descending(self):
        self.valuespec.above_value = "b"
        self.assertEqual(self.get_keys(), [])

    def t07_find_values_descending(self):
        self.valuespec.from_value = "b"
        self.assertEqual(self.get_keys(), [])

    def t08_find_values_descending(self):
        self.valuespec.to_value = "d"
        self.assertEqual(self.get_keys(), [])

    def t09_find_values_descending(self):
        self.valuespec.below_value = "d"
        self.assertEqual(self.get_keys(), [])

    def t10_find_values_descending(self):
        self.assertEqual(self.get_keys(), [])


class Database_find_values_descending:
    def setup_detail(self):
        for key in ("d", "e", "c", "dk", "f"):
            self.database.table["file1_field1"].put(
                key.encode(), encode("values")
            )
        self.valuespec = ValuesClause()
        self.valuespec.field = "field1"

    def get_keys(self):
        return [
            i
            for i in self.database.find_values_descending(
                self.valuespec, "file1"
            )
        ]

    def t11_find_values_descending_01(self):
        ae = self.assertEqual
        keys = self.get_keys()
        ae(len(keys), 5)
        ae(keys, ["f", "e", "dk", "d", "c"])

    def t11_find_values_descending_02_above_below(self):
        ae = self.assertEqual
        self.valuespec.above_value = "c"
        self.valuespec.below_value = "f"
        keys = self.get_keys()
        ae(len(keys), 3)
        ae(keys, ["e", "dk", "d"])

    def t11_find_values_descending_03_above_to(self):
        ae = self.assertEqual
        self.valuespec.above_value = "c"
        self.valuespec.to_value = "e"
        keys = self.get_keys()
        ae(len(keys), 3)
        ae(keys, ["e", "dk", "d"])

    def t11_find_values_descending_04_from_to(self):
        ae = self.assertEqual
        self.valuespec.from_value = "c"
        self.valuespec.to_value = "dr"
        keys = self.get_keys()
        ae(len(keys), 3)
        ae(keys, ["dk", "d", "c"])

    def t11_find_values_descending_05_from_below(self):
        ae = self.assertEqual
        self.valuespec.from_value = "d"
        self.valuespec.below_value = "e"
        keys = self.get_keys()
        ae(len(keys), 2)
        ae(keys, ["dk", "d"])

    def t11_find_values_descending_06_above(self):
        ae = self.assertEqual
        self.valuespec.above_value = "d"
        keys = self.get_keys()
        ae(len(keys), 3)
        ae(keys, ["f", "e", "dk"])

    def t11_find_values_descending_07_from(self):
        ae = self.assertEqual
        self.valuespec.from_value = "d"
        keys = self.get_keys()
        ae(len(keys), 4)
        ae(keys, ["f", "e", "dk", "d"])

    def t11_find_values_descending_08_to(self):
        ae = self.assertEqual
        self.valuespec.to_value = "dk"
        keys = self.get_keys()
        ae(len(keys), 3)
        ae(keys, ["dk", "d", "c"])

    def t11_find_values_descending_09_below(self):
        ae = self.assertEqual
        self.valuespec.below_value = "dk"
        keys = self.get_keys()
        ae(len(keys), 2)
        ae(keys, ["d", "c"])


class Database_make_recordset:
    def setup_detail(self):
        self.database.start_transaction()
        segments = (
            b"".join(
                (
                    b"\x7f\xff\xff\xff\x00\x00\x00\x00",
                    b"\x00\x00\x00\x00\x00\x00\x00\x00",
                )
            ),
            b"".join(
                (
                    b"\x00\x00\x00\xff\xff\xff\x00\x00",
                    b"\x00\x00\x00\x00\x00\x00\x00\x00",
                )
            ),
            b"".join(
                (
                    b"\x00\x00\x00\x00\x00\xff\xff\xff",
                    b"\x00\x00\x00\x00\x00\x00\x00\x00",
                )
            ),
            b"".join(
                (
                    b"\x00\x00\x00\x00\x00\x00\x00\xff",
                    b"\xff\xff\x00\x00\x00\x00\x00\x00",
                )
            ),
            b"".join(
                (
                    b"\x00\x00\x00\x00\x00\x00\x00\x00",
                    b"\x00\xff\xff\xff\x00\x00\x00\x00",
                )
            ),
            b"".join(
                (
                    b"\x00\x00\x00\x00\x00\x00\x00\x00",
                    b"\x00\x00\x00\xff\xff\xff\x00\x00",
                )
            ),
            b"".join(
                (
                    b"\x00\x00\x00\x00\x00\x00\x00\x00",
                    b"\x00\x00\x00\x00\x00\xff\xff\xff",
                )
            ),
            b"\x00\x40\x00\x41",
            b"\x00\x42\x00\x43\x00\x44",
        )
        self.segments = {}
        keys = (
            "a_o",
            "aa_o",
            "ba_o",
            "bb_o",
            "c_o",
            "cep",
            "deq",
        )
        self.keyvalues = {}
        self.references = {}
        for s in segments:
            self.segments[self.database.segment_table["file1"].append(s)] = s
        cursor = self.database.table["file1_field1"].cursor(
            txn=self.database.dbtxn
        )
        try:
            for e, k in enumerate(keys):
                self.keyvalues[k] = e + 1
                self.references[k] = b"".join(
                    (
                        b"\x00\x00\x00\x00",
                        int(32 if e else 31).to_bytes(2, byteorder="big"),
                        self.keyvalues[k].to_bytes(4, byteorder="big"),
                    )
                )
                cursor.put(
                    k.encode(),
                    self.references[k],
                    self.get_connection_class().DB_KEYLAST,
                )
            self.keyvalues["tww"] = 8
            self.references["tww"] = b"".join(
                (
                    b"\x00\x00\x00\x00",
                    int(2).to_bytes(2, byteorder="big"),
                    self.keyvalues["tww"].to_bytes(4, byteorder="big"),
                )
            )
            cursor.put(
                "tww".encode(),
                b"".join(
                    (
                        b"\x00\x00\x00\x00",
                        int(2).to_bytes(2, byteorder="big"),
                        self.keyvalues["tww"].to_bytes(4, byteorder="big"),
                    )
                ),
                self.get_connection_class().DB_KEYLAST,
            )
            self.keyvalues["twy"] = 9
            cursor.put(
                "twy".encode(),
                b"".join(
                    (
                        b"\x00\x00\x00\x00",
                        int(2).to_bytes(2, byteorder="big"),
                        self.keyvalues["twy"].to_bytes(4, byteorder="big"),
                    )
                ),
                self.get_connection_class().DB_KEYLAST,
            )
            cursor.put(
                "one".encode(),
                b"".join(
                    (
                        b"\x00\x00\x00\x00",
                        int(50).to_bytes(2, byteorder="big"),
                    )
                ),
                self.get_connection_class().DB_KEYLAST,
            )
            cursor.put(
                "nin".encode(),
                b"".join(
                    (
                        b"\x00\x00\x00\x00",
                        int(100).to_bytes(2, byteorder="big"),
                    )
                ),
                self.get_connection_class().DB_KEYLAST,
            )

            # This pair of puts wrote their records to different files
            # before solentware-base-4.0, one for lists and one for
            # bitmaps.  At solentware-base-4.0 the original
            # test_55_file_records_under raises a bsddb3.db.DBKeyEmptyError
            # exception when attempting to delete the second record
            # referred to by self.keyvalues['twy'].
            # The test is changed to expect the exception.
            cursor.put(
                "www".encode(),
                b"".join(
                    (
                        b"\x00\x00\x00\x00",
                        int(2).to_bytes(2, byteorder="big"),
                        self.keyvalues["twy"].to_bytes(4, byteorder="big"),
                    )
                ),
                self.get_connection_class().DB_KEYLAST,
            )
            cursor.put(
                "www".encode(),
                b"".join(
                    (
                        b"\x00\x00\x00\x01",
                        int(2).to_bytes(2, byteorder="big"),
                        self.keyvalues["twy"].to_bytes(4, byteorder="big"),
                    )
                ),
                self.get_connection_class().DB_KEYLAST,
            )

        finally:
            cursor.close()

    def t01(self):
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"add_record_to_field_value\(\) missing 5 required ",
                    "positional arguments: 'file', 'field', 'key', ",
                    "'segment', and 'record_number'$",
                )
            ),
            self.database.add_record_to_field_value,
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"remove_record_from_field_value\(\) missing 5 ",
                    "required ",
                    "positional arguments: 'file', 'field', 'key', ",
                    "'segment', and 'record_number'$",
                )
            ),
            self.database.remove_record_from_field_value,
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"populate_segment\(\) missing 2 required ",
                    "positional arguments: ",
                    "'segment_reference' and 'file'$",
                )
            ),
            self.database.populate_segment,
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"recordlist_key_like\(\) takes from 3 to 5 ",
                    "positional arguments but 6 were given$",
                )
            ),
            self.database.recordlist_key_like,
            *(None, None, None, None, None),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"recordlist_key\(\) takes from 3 to 5 ",
                    "positional arguments but 6 were given$",
                )
            ),
            self.database.recordlist_key,
            *(None, None, None, None, None),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"recordlist_key_startswith\(\) takes from 3 to 5 ",
                    "positional arguments but 6 were given$",
                )
            ),
            self.database.recordlist_key_startswith,
            *(None, None, None, None, None),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"recordlist_key_range\(\) takes from 3 to 8 ",
                    "positional arguments but 9 were given$",
                )
            ),
            self.database.recordlist_key_range,
            *(None, None, None, None, None, None, None, None),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"recordlist_all\(\) takes from 3 to 4 ",
                    "positional arguments but 5 were given$",
                )
            ),
            self.database.recordlist_all,
            *(None, None, None, None),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"unfile_records_under\(\) missing 3 required ",
                    "positional arguments: 'file', 'field', and 'key'$",
                )
            ),
            self.database.unfile_records_under,
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"file_records_under\(\) missing 4 required ",
                    "positional arguments: ",
                    "'file', 'field', 'recordset', and 'key'$",
                )
            ),
            self.database.file_records_under,
        )

    def t02_add_record_to_field_value(self):
        self.database.add_record_to_field_value(
            "file1", "field1", "indexvalue", 1, 0
        )

    def t03_add_record_to_field_value(self):
        self.database.add_record_to_field_value(
            "file1", "field1", "nin", 0, 99
        )

    def t04_add_record_to_field_value(self):
        self.database.add_record_to_field_value(
            "file1", "field1", "twy", 0, 99
        )

    def t05_add_record_to_field_value(self):
        self.database.add_record_to_field_value(
            "file1", "field1", "aa_o", 0, 99
        )

    def t06_remove_record_from_field_value(self):
        self.database.remove_record_from_field_value(
            "file1", "field1", "indexvalue", 1, 0
        )

    def t07_remove_record_from_field_value(self):
        self.database.remove_record_from_field_value(
            "file1", "field1", "nin", 0, 99
        )

    def t08_remove_record_from_field_value(self):
        self.database.remove_record_from_field_value(
            "file1", "field1", "twy", 0, 68
        )

    def t09_remove_record_from_field_value(self):
        self.database.remove_record_from_field_value(
            "file1", "field1", "bb_o", 0, 68
        )

    def t10_remove_record_from_field_value(self):
        self.database.remove_record_from_field_value(
            "file1", "field1", "tww", 0, 65
        )

    def t11_remove_record_from_field_value(self):
        self.database.remove_record_from_field_value(
            "file1", "field1", "one", 0, 50
        )

    def t11_remove_record_from_field_value_09(self):
        # One record number in each gap in list, plus one after high
        # record number in segment and one before the low record.
        for key, record_number in (
            ("tww", 10),
            ("tww", 50),
            ("tww", 100),
        ):
            with self.subTest(key=key, record_number=record_number):
                self.assertEqual(
                    self.database.remove_record_from_field_value(
                        "file1", "field1", key, 0, record_number
                    ),
                    None,
                )

    def t12_populate_segment(self):
        s = self.database.populate_segment(
            b"\x00\x00\x00\x02\x00\x03", "file1"
        )
        self.assertIsInstance(s, recordset.RecordsetSegmentInt)

    def t13_populate_segment(self):
        cursor = self.database.table["file1_field1"].cursor(
            txn=self.database.dbtxn
        )
        try:
            while True:
                k, v = cursor.next()
                if k.decode() == "one":
                    if v[:4] == b"\x00\x00\x00\x00":
                        s = self.database.populate_segment(v, "file1")
                        self.assertIsInstance(s, recordset.RecordsetSegmentInt)
                        break
        finally:
            cursor.close()

    def t14_populate_segment(self):
        s = self.database.populate_segment(
            b"".join(
                (
                    b"\x00\x00\x00\x00\x00\x02",
                    self.keyvalues["tww"].to_bytes(4, byteorder="big"),
                )
            ),
            "file1",
        )
        self.assertIsInstance(s, recordset.RecordsetSegmentList)
        self.assertEqual(s.count_records(), 2)

    def t15_populate_segment(self):
        cursor = self.database.table["file1_field1"].cursor(
            txn=self.database.dbtxn
        )
        try:
            while True:
                k, v = cursor.next()
                if k.decode() == "tww":
                    if v[:4] == b"\x00\x00\x00\x00":
                        s = self.database.populate_segment(v, "file1")
                        self.assertIsInstance(
                            s, recordset.RecordsetSegmentList
                        )
                        self.assertEqual(s.count_records(), 2)
                        break
        finally:
            cursor.close()

    def t16_populate_segment(self):
        s = self.database.populate_segment(
            b"".join(
                (
                    b"\x00\x00\x00\x00\x00\x18",
                    self.keyvalues["c_o"].to_bytes(4, byteorder="big"),
                )
            ),
            "file1",
        )
        self.assertIsInstance(s, recordset.RecordsetSegmentBitarray)
        self.assertEqual(s.count_records(), 24)

    def t17_populate_segment(self):
        cursor = self.database.table["file1_field1"].cursor(
            txn=self.database.dbtxn
        )
        try:
            while True:
                k, v = cursor.next()
                if k.decode() == "c_o":
                    if v[:4] == b"\x00\x00\x00\x00":
                        s = self.database.populate_segment(v, "file1")
                        self.assertIsInstance(
                            s, recordset.RecordsetSegmentBitarray
                        )
                        self.assertEqual(s.count_records(), 24)
                        break
        finally:
            cursor.close()

    def t18_make_recordset_key_like(self):
        rs = self.database.recordlist_key_like("file1", "field1")
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 0)

    def t19_make_recordset_key_like(self):
        rs = self.database.recordlist_key_like("file1", "field1", keylike=b"z")
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 0)

    def t20_make_recordset_key_like(self):
        rs = self.database.recordlist_key_like("file1", "field1", keylike=b"n")
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 1)
        self.assertEqual(rs[0].count_records(), 2)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentBitarray)

    def t21_make_recordset_key_like(self):
        rs = self.database.recordlist_key_like("file1", "field1", keylike=b"w")
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 2)
        self.assertEqual(rs[0].count_records(), 5)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentBitarray)

    def t22_make_recordset_key_like(self):
        rs = self.database.recordlist_key_like("file1", "field1", keylike=b"e")
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 1)
        self.assertEqual(rs[0].count_records(), 41)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentBitarray)

    def t23_make_recordset_key(self):
        rs = self.database.recordlist_key("file1", "field1")
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 0)

    def t24_make_recordset_key(self):
        rs = self.database.recordlist_key("file1", "field1", key=b"one")
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 1)
        self.assertEqual(rs[0].count_records(), 1)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentInt)

    def t25_make_recordset_key(self):
        rs = self.database.recordlist_key("file1", "field1", key=b"tww")
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 1)
        self.assertEqual(rs[0].count_records(), 2)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentList)

    def t26_make_recordset_key(self):
        rs = self.database.recordlist_key("file1", "field1", key=b"a_o")
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 1)
        self.assertEqual(rs[0].count_records(), 31)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentBitarray)

    def t27_make_recordset_key_startswith(self):
        rs = self.database.recordlist_key_startswith("file1", "field1")
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 0)

    def t28_make_recordset_key_startswith(self):
        rs = self.database.recordlist_key_startswith(
            "file1", "field1", keystart=b"ppp"
        )
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 0)

    def t29_make_recordset_key_startswith(self):
        rs = self.database.recordlist_key_startswith(
            "file1", "field1", keystart=b"o"
        )
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(rs[0].count_records(), 1)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentInt)

    def t30_make_recordset_key_startswith(self):
        rs = self.database.recordlist_key_startswith(
            "file1", "field1", keystart=b"tw"
        )
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(rs[0].count_records(), 5)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentBitarray)

    def t31_make_recordset_key_startswith(self):
        rs = self.database.recordlist_key_startswith(
            "file1", "field1", keystart=b"d"
        )
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(rs[0].count_records(), 24)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentBitarray)

    def t32_make_recordset_key_range(self):
        rs = self.database.recordlist_key_range("file1", "field1")
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 2)
        self.assertEqual(rs[0].count_records(), 127)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentBitarray)

    def t33_make_recordset_key_range(self):
        rs = self.database.recordlist_key_range(
            "file1", "field1", ge=b"ppp", le=b"qqq"
        )
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 0)

    def t34_make_recordset_key_range(self):
        rs = self.database.recordlist_key_range(
            "file1", "field1", ge=b"n", le=b"q"
        )
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 1)
        self.assertEqual(rs[0].count_records(), 2)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentBitarray)

    def t35_make_recordset_key_range(self):
        rs = self.database.recordlist_key_range(
            "file1", "field1", ge=b"t", le=b"tz"
        )
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 1)
        self.assertEqual(rs[0].count_records(), 5)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentBitarray)

    def t36_make_recordset_key_range(self):
        rs = self.database.recordlist_key_range(
            "file1", "field1", ge=b"c", le=b"cz"
        )
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 1)
        self.assertEqual(rs[0].count_records(), 40)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentBitarray)

    def t37_make_recordset_key_range(self):
        rs = self.database.recordlist_key_range("file1", "field1", ge=b"c")
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 2)
        self.assertEqual(rs[0].count_records(), 62)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentBitarray)

    def t38_make_recordset_key_range(self):
        rs = self.database.recordlist_key_range("file1", "field1", le=b"cz")
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 1)
        self.assertEqual(rs[0].count_records(), 111)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentBitarray)

    def t39_make_recordset_key_range(self):
        rs = self.database.recordlist_key_range(
            "file1", "field1", ge=b"ppp", lt=b"qqq"
        )
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 0)

    def t40_make_recordset_key_range(self):
        rs = self.database.recordlist_key_range(
            "file1", "field1", gt=b"ppp", lt=b"qqq"
        )
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 0)

    def t41_make_recordset_key_range(self):
        rs = self.database.recordlist_key_range(
            "file1", "field1", gt=b"n", le=b"q"
        )
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 1)
        self.assertEqual(rs[0].count_records(), 2)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentBitarray)

    def t42_make_recordset_key_range(self):
        rs = self.database.recordlist_key_range(
            "file1", "field1", gt=b"t", le=b"tz"
        )
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 1)
        self.assertEqual(rs[0].count_records(), 5)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentBitarray)

    def t43_make_recordset_key_range(self):
        rs = self.database.recordlist_key_range(
            "file1", "field1", gt=b"c", lt=b"cz"
        )
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 1)
        self.assertEqual(rs[0].count_records(), 40)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentBitarray)

    def t44_make_recordset_key_range(self):
        rs = self.database.recordlist_key_range("file1", "field1", gt=b"c")
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 2)
        self.assertEqual(rs[0].count_records(), 62)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentBitarray)

    def t45_make_recordset_key_range(self):
        rs = self.database.recordlist_key_range("file1", "field1", lt=b"cz")
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 1)
        self.assertEqual(rs[0].count_records(), 111)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentBitarray)

    def t46_make_recordset_all(self):
        rs = self.database.recordlist_all("file1", "field1")
        self.assertIsInstance(rs, recordset.RecordList)
        self.assertEqual(len(rs), 2)
        self.assertEqual(rs[0].count_records(), 127)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentBitarray)

    def t47_unfile_records_under(self):
        self.database.unfile_records_under("file1", "field1", b"aa_o")

    def t48_unfile_records_under(self):
        self.database.unfile_records_under("file1", "field1", b"kkkk")

    def t49_file_records_under(self):
        rs = self.database.recordlist_all("file1", "field1")
        self.database.file_records_under("file1", "field1", rs, b"aa_o")

    def t50_file_records_under(self):
        rs = self.database.recordlist_all("file1", "field1")
        self.database.file_records_under("file1", "field1", rs, b"rrr")

    def t51_file_records_under(self):
        rs = self.database.recordlist_key("file1", "field1", key=b"twy")
        self.database.file_records_under("file1", "field1", rs, b"aa_o")

    def t52_file_records_under(self):
        rs = self.database.recordlist_key("file1", "field1", key=b"twy")
        self.database.file_records_under("file1", "field1", rs, b"rrr")

    def t53_file_records_under(self):
        rs = self.database.recordlist_key("file1", "field1", key=b"one")
        self.database.file_records_under("file1", "field1", rs, b"aa_o")

    def t54_file_records_under(self):
        rs = self.database.recordlist_key("file1", "field1", key=b"one")
        self.database.file_records_under("file1", "field1", rs, b"rrr")

    # Changed at solentware-base-4.0, see comments in setUp() for put
    # records.
    # Did I really miss the change in error message? Or change something
    # which causes a different error?  Spotted while working on _nosql.py.
    # There has been a FreeBSD OS and ports upgrade since
    # solentware-base-4.0.
    # Changed back after rebuild at end of March 2020.
    # When doing some testing on OpenBSD in September 2020 see that the
    # -30997 exception is raised.
    def t55_file_records_under(self):
        rs = self.database.recordlist_key("file1", "field1", key=b"ba_o")
        # self.database.file_records_under('file1', 'field1', rs, b'www')
        self.assertRaisesRegex(
            self.get_connection_class().DBKeyEmptyError,
            r"".join(
                (
                    r"(?:\(-30995, 'BDB0066 |\(-30997, ')",
                    r"DB_KEYEMPTY: Non-existent key/data pair'\)$",
                )
            ),
            self.database.file_records_under,
            *("file1", "field1", rs, b"www"),
        )

    # Did I really miss the change in error message? Or change something
    # which causes a different error?  Spotted while working on _nosql.py.
    # There has been a FreeBSD OS and ports upgrade since
    # solentware-base-4.0.
    # Changed back after rebuild at end of March 2020.
    # When doing some testing on OpenBSD in September 2020 see that BDB1002
    # is omitted from the exception text.
    def t56__get_segment_record_numbers(self):
        self.assertIsInstance(
            self.database._get_segment_record_numbers("file1", 7), Bitarray
        )
        self.assertIsInstance(
            self.database._get_segment_record_numbers("file1", 8), list
        )
        self.assertRaisesRegex(
            self.get_connection_class().DBInvalidArgError,
            r"".join(
                (
                    r"\(22, 'Invalid argument -- (?:BDB1002 )?",
                    r"illegal record number of 0'\)$",
                )
            ),
            # "\(22, 'Invalid argument -- \
            # BDB1002 illegal record number of 0'\)",
            # "\(22, 'Invalid argument -- illegal record number of 0'\)",
            self.database._get_segment_record_numbers,
            *("file1", 0),
        )
        self.assertRaisesRegex(
            TypeError,
            r"object of type 'NoneType' has no len\(\)$",
            self.database._get_segment_record_numbers,
            *("file1", 10),
        )

    def t57__populate_recordset_segment(self):
        d = self.database
        bs = self.references["c_o"]
        self.assertEqual(len(bs), 10)
        bl = self.references["tww"]
        self.assertEqual(len(bl), 10)
        rs = recordset.RecordList(d, "file1")
        self.assertEqual(len(rs), 0)
        self.assertEqual(d.populate_recordset_segment(rs, bl), None)
        self.assertEqual(len(rs), 1)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentList)
        self.assertEqual(d.populate_recordset_segment(rs, bs), None)
        self.assertEqual(len(rs), 1)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentBitarray)
        self.assertEqual(
            d.populate_recordset_segment(rs, b"\x00\x00\x00\x00\x00\x01"),
            None,
        )
        self.assertEqual(len(rs), 1)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentBitarray)
        self.assertEqual(
            d.populate_recordset_segment(rs, b"\x00\x00\x00\x01\x00\x05"),
            None,
        )
        self.assertEqual(len(rs), 2)
        self.assertIsInstance(rs[0], recordset.RecordsetSegmentBitarray)
        self.assertIsInstance(rs[1], recordset.RecordsetSegmentInt)

    def t58_database_cursor(self):
        d = self.database
        self.assertIsInstance(
            d.database_cursor("file1", "file1"), _db.CursorPrimary
        )
        self.assertIsInstance(
            d.database_cursor("file1", "field1"), _db.CursorSecondary
        )
        rs = recordset.RecordList(d, "field1")
        self.assertIsInstance(
            d.database_cursor("file1", "field1", recordset=rs),
            recordsetbasecursor.RecordSetBaseCursor,
        )

    def t59_create_recordset_cursor(self):
        d = self.database
        rs = self.database.recordlist_key("file1", "field1", key=b"ba_o")
        self.assertIsInstance(
            d.create_recordset_cursor(rs), recordsetcursor.RecordsetCursor
        )


class Database_freed_record_number:
    def setup_detail(self):
        self.database.start_transaction()
        self.database.ebm_control["file1"] = _db.ExistenceBitmapControl(
            "file1",
            self.database,
            self.get_connection_class(),
            self.get_connection_class().DB_CREATE,
        )
        for i in range(SegmentSize.db_segment_size * 3 - 1):
            self.database.add_record_to_ebm(
                "file1",
                self.database.table["file1"].append(
                    encode("value"), txn=self.database.dbtxn
                ),
            )
        self.high_record = self.database.get_high_record_number("file1")
        self.database.ebm_control["file1"].segment_count = divmod(
            self.high_record, SegmentSize.db_segment_size
        )[0]

    def t01(self):
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"get_lowest_freed_record_number\(\) missing 1 ",
                    "required positional argument: 'dbset'$",
                )
            ),
            self.database.get_lowest_freed_record_number,
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"note_freed_record_number_segment\(\) missing 4 ",
                    "required positional arguments: 'dbset', 'segment', ",
                    "'record_number_in_segment', and ",
                    "'high_record_number'$",
                )
            ),
            self.database.note_freed_record_number_segment,
        )

    def t02_note_freed_record_number_segment_01(self):
        self.assertEqual(
            self.database.ebm_control["file1"].freed_record_number_pages,
            None,
        )
        for i in (
            100,
            101,
            200,
            300,
        ):
            self.database.delete("file1", i, "_".join((str(i), "value")))
            sn, rn = self.database.remove_record_from_ebm("file1", i)
            self.database.note_freed_record_number_segment(
                "file1", sn, rn, self.high_record
            )
        self.assertEqual(
            self.database.ebm_control["file1"].freed_record_number_pages,
            [0, 1, 2],
        )
        records = []
        cursor = self.database.table[CONTROL_FILE].cursor(
            txn=self.database.dbtxn
        )
        try:
            record = cursor.set(self.database.ebm_control["file1"].ebmkey)
            while record:
                records.append(record)
                record = cursor.next_dup()
        finally:
            cursor.close()
        self.assertEqual(len(records), 3)
        self.assertEqual(
            records,
            [
                (b"Efile1", b"\x00"),
                (b"Efile1", b"\x01"),
                (b"Efile1", b"\x02"),
            ],
        )

    def t02_note_freed_record_number_segment_02(self):
        self.assertEqual(
            self.database.ebm_control["file1"].freed_record_number_pages,
            None,
        )
        for i in (
            100,
            101,
            200,
            300,
        ):
            self.database.delete("file1", i, "_".join((str(i), "value")))
            sn, rn = self.database.remove_record_from_ebm("file1", i)
            self.database.note_freed_record_number_segment(
                "file1", sn, rn, self.high_record
            )
        self.assertEqual(
            self.database.ebm_control["file1"].freed_record_number_pages,
            [0, 1, 2],
        )
        self.database.ebm_control["file1"].freed_record_number_pages = None
        self.assertEqual(
            self.database.ebm_control["file1"].freed_record_number_pages,
            None,
        )
        for i in (201,):
            self.database.delete("file1", i, "_".join((str(i), "value")))
            sn, rn = self.database.remove_record_from_ebm("file1", i)
            self.database.note_freed_record_number_segment(
                "file1", sn, rn, self.high_record
            )
        self.assertEqual(
            self.database.ebm_control["file1"].freed_record_number_pages,
            [0, 1, 2],
        )

    def t03_get_lowest_freed_record_number(self):
        rn = self.database.get_lowest_freed_record_number("file1")
        self.assertEqual(rn, None)

    def t04_get_lowest_freed_record_number(self):
        for i in (
            100,
            101,
            200,
            300,
        ):
            self.database.delete("file1", i, "_".join((str(i), "value")))
            sn, rn = self.database.remove_record_from_ebm("file1", i)
            self.database.note_freed_record_number_segment(
                "file1", sn, rn, self.high_record
            )
        rn = self.database.get_lowest_freed_record_number("file1")
        self.assertEqual(rn, 100)

    def t05_get_lowest_freed_record_number(self):
        for i in (380,):
            self.database.delete("file1", i, "_".join((str(i), "value")))
            sn, rn = self.database.remove_record_from_ebm("file1", i)
            self.database.note_freed_record_number_segment(
                "file1", sn, rn, self.high_record
            )
        rn = self.database.get_lowest_freed_record_number("file1")
        self.assertEqual(rn, None)

    def t06_get_lowest_freed_record_number(self):
        for i in (110,):
            self.database.delete("file1", i, "_".join((str(i), "value")))
            sn, rn = self.database.remove_record_from_ebm("file1", i)
            self.database.note_freed_record_number_segment(
                "file1", sn, rn, self.high_record
            )
        rn = self.database.get_lowest_freed_record_number("file1")
        self.assertEqual(rn, 110)

    # The freed record number in segment number 2, 'divmod(380, 128)', is
    # not seen until segment number 4 has records.
    # Segment 2 is not deleted from the 'freed record number' list until
    # the first search of the segment after all freed record numbers have
    # been re-used.
    def t07_get_lowest_freed_record_number(self):
        self.assertEqual(
            self.database.ebm_control["file1"].freed_record_number_pages,
            None,
        )
        for i in (380,):
            self.database.delete("file1", i, "_".join((str(i), "value")))
            sn, rn = self.database.remove_record_from_ebm("file1", i)
            self.database.note_freed_record_number_segment(
                "file1", sn, rn, self.high_record
            )
        self.assertEqual(
            len(self.database.ebm_control["file1"].freed_record_number_pages),
            1,
        )
        rn = self.database.get_lowest_freed_record_number("file1")
        self.assertEqual(rn, None)
        i = self.high_record
        for i in range(i, i + 129):
            self.database.add_record_to_ebm(
                "file1",
                self.database.table["file1"].append(
                    encode("value"), txn=self.database.dbtxn
                ),
            )
        self.assertEqual(
            len(self.database.ebm_control["file1"].freed_record_number_pages),
            1,
        )
        self.high_record = self.database.get_high_record_number("file1")
        self.database.ebm_control["file1"].segment_count = divmod(
            self.high_record, SegmentSize.db_segment_size
        )[0]
        rn = self.database.get_lowest_freed_record_number("file1")
        self.assertEqual(rn, 380)
        self.assertEqual(
            len(self.database.ebm_control["file1"].freed_record_number_pages),
            1,
        )
        self.database.add_record_to_ebm("file1", 380)
        # self.database.start_transaction()
        rn = self.database.get_lowest_freed_record_number("file1")
        # self.database.commit()
        self.assertEqual(rn, None)
        self.assertEqual(
            len(self.database.ebm_control["file1"].freed_record_number_pages),
            0,
        )

    # Deletion of record number 0 is silently ignored.
    def t08_get_lowest_freed_record_number(self):
        for i in (0, 1):
            self.database.delete("file1", i, "_".join((str(i), "value")))
            sn, rn = self.database.remove_record_from_ebm("file1", i)
            self.database.note_freed_record_number_segment(
                "file1", sn, rn, self.high_record
            )
        rn = self.database.get_lowest_freed_record_number("file1")
        self.assertEqual(rn, 1)


# Does this test add anything beyond Database_freed_record_number?
class Database_empty_freed_record_number:
    def setup_detail(self):
        self.database.ebm_control["file1"] = _db.ExistenceBitmapControl(
            "file1",
            self.database,
            self.get_connection_class(),
            self.get_connection_class().DB_CREATE,
        )
        self.high_record = self.database.get_high_record_number("file1")

    def t01(self):
        self.assertEqual(
            self.database.ebm_control["file1"].freed_record_number_pages,
            None,
        )
        self.database.note_freed_record_number_segment(
            "file1", 0, 100, self.high_record
        )
        self.assertEqual(
            self.database.ebm_control["file1"].freed_record_number_pages,
            None,
        )
        self.assertEqual(
            self.database.get_high_record_number("file1"), self.high_record
        )


class RecordsetCursor:
    def setup_detail(self):
        segments = (
            b"".join(
                (
                    b"\x7f\xff\xff\xff\x00\x00\x00\x00",
                    b"\x00\x00\x00\x00\x00\x00\x00\x00",
                )
            ),
            b"".join(
                (
                    b"\x00\x00\x00\xff\xff\xff\x00\x00",
                    b"\x00\x00\x00\x00\x00\x00\x00\x00",
                )
            ),
            b"".join(
                (
                    b"\x00\x00\x00\x00\x00\xff\xff\xff",
                    b"\x00\x00\x00\x00\x00\x00\x00\x00",
                )
            ),
        )
        keys = ("a_o",)
        for i in range(380):
            self.database.table["file1"].append(
                encode(str(i + 1) + "Any value")
            )
        bits = b"\x7f" + b"\xff" * (SegmentSize.db_segment_size_bytes - 1)
        self.database.ebm_control["file1"].ebm_table.put(1, bits)
        bits = b"\xff" * SegmentSize.db_segment_size_bytes
        self.database.ebm_control["file1"].ebm_table.put(2, bits)
        self.database.ebm_control["file1"].ebm_table.put(3, bits)
        for s in segments:
            self.database.segment_table["file1"].append(s)
        self.database.start_transaction()
        cursor = self.database.table["file1_field1"].cursor(
            txn=self.database.dbtxn
        )
        for e in range(len(segments)):
            cursor.put(
                b"a_o",
                b"".join(
                    (
                        e.to_bytes(4, byteorder="big"),
                        (128 if e else 127).to_bytes(2, byteorder="big"),
                        (e + 1).to_bytes(4, byteorder="big"),
                    )
                ),
                self.get_connection_class().DB_KEYLAST,
            )

    def t01(self):
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"__init__\(\) missing 1 required ",
                    "positional argument: 'recordset'$",
                )
            ),
            _db.RecordsetCursor,
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"_get_record\(\) missing 1 required ",
                    "positional argument: 'record_number'$",
                )
            ),
            _db.RecordsetCursor(None, None)._get_record,
        )

    def t02___init__01(self):
        rc = _db.RecordsetCursor(None)
        self.assertEqual(rc._transaction, None)
        self.assertEqual(rc._database, None)

    def t03___init__02(self):
        rs = self.database.recordlist_key("file1", "field1", key=b"a_o")
        rc = _db.RecordsetCursor(rs)
        self.assertIs(rc._dbset, rs)

    def t04__get_record(self):
        rc = _db.RecordsetCursor(
            self.database.recordlist_key("file1", "field1", key=b"a_o"),
            transaction=self.database.dbtxn,
            database=self.database.table["file1"],
        )
        self.assertEqual(rc._get_record(4000), None)
        self.assertEqual(rc._get_record(120), None)
        self.assertEqual(rc._get_record(10), (10, "10Any value"))
        self.assertEqual(rc._get_record(155), (155, "155Any value"))


if berkeleydb:

    class _DBBerkeleydb(_DB):

        def get_connection_class(self):
            return berkeleydb.db

    class Database___init__Berkeleydb(_DBBerkeleydb):

        test_01 = Database___init__.t01
        test_02 = Database___init__.t02
        test_03 = Database___init__.t03
        test_04 = Database___init__.t04
        test_05 = Database___init__.t05
        test_06 = Database___init__.t06
        test_07 = Database___init__.t07

    # Transaction methods, except start_transaction, do not raise exceptions if
    # called when no database open but do nothing.
    class Database_transaction_methodsBerkeleydb(_DBBerkeleydb):
        def setUp(self):
            super().setUp()
            Database_transaction_methods.setup_detail(self)

        test_01 = Database_transaction_methods.t01_start_transaction
        test_02 = Database_transaction_methods.t02_backout
        test_03 = Database_transaction_methods.t03_commit
        test_04 = Database_transaction_methods.t04

    # Methods which do not require database to be open.
    class DatabaseInstanceBerkeleydb(_DBBerkeleydb):
        def setUp(self):
            super().setUp()
            DatabaseInstance.setup_detail(self)

        test_01 = DatabaseInstance.t01_validate_segment_size_bytes
        test_02 = DatabaseInstance.t02_environment_flags
        test_03 = DatabaseInstance.t03_encode_record_number
        test_04 = DatabaseInstance.t04_decode_record_number
        test_05 = DatabaseInstance.t05_encode_record_selector
        test_06 = DatabaseInstance.t06_make_recordset

    # Memory databases are used for these tests.
    class Database_open_databaseBerkeleydb(_DBBerkeleydb):

        test_01 = Database_open_database.t01
        test_02 = Database_open_database.t02
        test_03 = Database_open_database.t03
        test_04 = Database_open_database.t04_close_database
        test_05 = Database_open_database.t05_close_database_contexts
        test_06 = Database_open_database.t06
        test_07 = Database_open_database.t07
        test_08 = Database_open_database.t08
        test_09 = Database_open_database.t09
        test_10 = Database_open_database.t10_file_name_for_database
        test_11 = Database_open_database.t11_checkpoint_before_close_dbenv
        test_12 = Database_open_database.t12_is_database_file_active
        check_specification = Database_open_database.check_specification

    # Memory databases cannot be used for these tests.
    class Database_add_field_to_existing_databaseBerkeleydb(_DBBerkeleydb):

        Dafted = Database_add_field_to_existing_database
        test_13 = Dafted.t13_add_field_to_open_database

    # Memory databases are used for these tests.
    # This one has to look like a real application (almost).
    # Do not need to catch the self.__class__.SegmentSizeError exception in
    # _ED.open_database() method.
    class Database_do_database_taskBerkeleydb(unittest.TestCase):
        # SegmentSize.db_segment_size_bytes is not reset in this class because
        # only one pass through the test loop is done: for bsddb3.  Compare
        # with modules test__sqlite and test__nosql where two passes are done.

        def setUp(self):
            class _ED(_db.Database):
                def open_database(self, **k):
                    super().open_database(berkeleydb.db, **k)

            class _AD(_ED):
                def __init__(self, folder, **k):
                    super().__init__({}, folder, **k)

            self._AD = _AD

        def tearDown(self):
            self.database = None
            self._AD = None
            logdir = "___memlogs_memory_db"
            if os.path.exists(logdir):
                for f in os.listdir(logdir):
                    if f.startswith("log."):
                        os.remove(os.path.join(logdir, f))
                os.rmdir(logdir)

        test01 = Database_do_database_task.t01_do_database_task

    # Memory databases are used for these tests.
    # Use the 'testing only' segment size for convenience of setup and
    # eyeballing.
    class _DBOpenBerkeleydb(_DBBerkeleydb):
        def setUp(self):
            super().setUp()
            self.database = self._D(
                filespec.FileSpec(**{"file1": {"field1"}}),
                segment_size_bytes=None,
            )
            self.database.open_database(self.get_connection_class())

        def tearDown(self):
            self.database.close_database()
            super().tearDown()

    class DatabaseTransactionsBerkeleydb(_DBOpenBerkeleydb):

        test_01 = DatabaseTransactions.t01
        test_02 = DatabaseTransactions.t02
        test_03 = DatabaseTransactions.t03
        test_04 = DatabaseTransactions.t04
        test_05 = DatabaseTransactions.t05

    class Database_put_replace_deleteBerkeleydb(_DBOpenBerkeleydb):

        test_01 = Database_put_replace_delete.t01
        test_02 = Database_put_replace_delete.t02_put
        test_03 = Database_put_replace_delete.t03_put
        test_04 = Database_put_replace_delete.t04_put
        test_05 = Database_put_replace_delete.t05_replace
        test_06 = Database_put_replace_delete.t06_delete

    class Database_methodsBerkeleydb(_DBOpenBerkeleydb):

        create_ebm = Database_methods.create_ebm
        create_ebm_extra = Database_methods.create_ebm_extra
        test_01 = Database_methods.t01
        test_02 = Database_methods.t02_get_primary_record
        test_03 = Database_methods.t03_get_primary_record
        test_04 = Database_methods.t04_get_primary_record
        test_05 = Database_methods.t05_remove_record_from_ebm
        test_06 = Database_methods.t06_remove_record_from_ebm
        test_07 = Database_methods.t07_add_record_to_ebm
        test_08 = Database_methods.t08_get_high_record
        test_14 = Database_methods.t14_recordset_record_number
        test_15 = Database_methods.t15_recordset_record_number
        test_16 = Database_methods.t16_recordset_record_number
        test_17 = Database_methods.t17_recordset_record_number_range
        test_18 = Database_methods.t18_recordset_record_number_range
        test_19 = Database_methods.t19_recordset_record_number_range
        test_20 = Database_methods.t20_recordset_record_number_range
        test_21 = Database_methods.t21_recordset_record_number_range
        test_22 = Database_methods.t22_recordset_record_number_range
        test_23 = Database_methods.t23_recordset_record_number_range
        test_24 = Database_methods.t24_recordset_ebm
        test_25 = Database_methods.t25_recordset_ebm
        test_26 = Database_methods.t26_get_table_connection

    class Database_find_values_emptyBerkeleydb(_DBOpenBerkeleydb):
        def setUp(self):
            super().setUp()
            Database_find_values_empty.setup_detail(self)

        get_keys = Database_find_values_empty.get_keys
        test_01 = Database_find_values_empty.t01_find_values
        test_02 = Database_find_values_empty.t02_find_values
        test_03 = Database_find_values_empty.t03_find_values
        test_04 = Database_find_values_empty.t04_find_values
        test_05 = Database_find_values_empty.t05_find_values
        test_06 = Database_find_values_empty.t06_find_values
        test_07 = Database_find_values_empty.t07_find_values
        test_08 = Database_find_values_empty.t08_find_values
        test_09 = Database_find_values_empty.t09_find_values
        test_10 = Database_find_values_empty.t10_find_values

    class Database_find_valuesBerkeleydb(_DBOpenBerkeleydb):
        def setUp(self):
            super().setUp()
            Database_find_values.setup_detail(self)

        get_keys = Database_find_values.get_keys
        test_01 = Database_find_values.t11_find_values_01
        test_02 = Database_find_values.t11_find_values_02_above_below
        test_03 = Database_find_values.t11_find_values_03_above_to
        test_04 = Database_find_values.t11_find_values_04_from_to
        test_05 = Database_find_values.t11_find_values_05_from_below
        test_06 = Database_find_values.t11_find_values_06_above
        test_07 = Database_find_values.t11_find_values_07_from
        test_08 = Database_find_values.t11_find_values_08_to
        test_09 = Database_find_values.t11_find_values_09_below

    class Database_find_values_ascending_emptyBerkeleydb(_DBOpenBerkeleydb):
        def setUp(self):
            super().setUp()
            Database_find_values_ascending_empty.setup_detail(self)

        Dfvae = Database_find_values_ascending_empty
        get_keys = Dfvae.get_keys
        test_01 = Dfvae.t01_find_values_ascending
        test_02 = Dfvae.t02_find_values_ascending
        test_03 = Dfvae.t03_find_values_ascending
        test_04 = Dfvae.t04_find_values_ascending
        test_05 = Dfvae.t05_find_values_ascending
        test_06 = Dfvae.t06_find_values_ascending
        test_07 = Dfvae.t07_find_values_ascending
        test_08 = Dfvae.t08_find_values_ascending
        test_09 = Dfvae.t09_find_values_ascending
        test_10 = Dfvae.t10_find_values_ascending

    class Database_find_values_ascendingBerkeleydb(_DBOpenBerkeleydb):
        def setUp(self):
            super().setUp()
            Database_find_values_ascending.setup_detail(self)

        Dfva = Database_find_values_ascending
        get_keys = Dfva.get_keys
        test_01 = Dfva.t11_find_values_ascending_01
        test_02 = Dfva.t11_find_values_ascending_02_above_below
        test_03 = Dfva.t11_find_values_ascending_03_above_to
        test_04 = Dfva.t11_find_values_ascending_04_from_to
        test_05 = Dfva.t11_find_values_ascending_05_from_below
        test_06 = Dfva.t11_find_values_ascending_06_above
        test_07 = Dfva.t11_find_values_ascending_07_from
        test_08 = Dfva.t11_find_values_ascending_08_to
        test_09 = Dfva.t11_find_values_ascending_09_below

    class Database_find_values_descending_emptyBerkeleydb(_DBOpenBerkeleydb):
        def setUp(self):
            super().setUp()
            Database_find_values_descending_empty.setup_detail(self)

        Dfvde = Database_find_values_descending_empty
        get_keys = Dfvde.get_keys
        test_01 = Dfvde.t01_find_values_descending
        test_02 = Dfvde.t02_find_values_descending
        test_03 = Dfvde.t03_find_values_descending
        test_04 = Dfvde.t04_find_values_descending
        test_05 = Dfvde.t05_find_values_descending
        test_06 = Dfvde.t06_find_values_descending
        test_07 = Dfvde.t07_find_values_descending
        test_08 = Dfvde.t08_find_values_descending
        test_09 = Dfvde.t09_find_values_descending
        test_10 = Dfvde.t10_find_values_descending

    class Database_find_values_descendingBerkeleydb(_DBOpenBerkeleydb):
        def setUp(self):
            super().setUp()
            Database_find_values_descending.setup_detail(self)

        Dfvd = Database_find_values_descending
        get_keys = Dfvd.get_keys
        test_11_01 = Dfvd.t11_find_values_descending_01
        test_11_02 = Dfvd.t11_find_values_descending_02_above_below
        test_11_03 = Dfvd.t11_find_values_descending_03_above_to
        test_11_04 = Dfvd.t11_find_values_descending_04_from_to
        test_11_05 = Dfvd.t11_find_values_descending_05_from_below
        test_11_06 = Dfvd.t11_find_values_descending_06_above
        test_11_07 = Dfvd.t11_find_values_descending_07_from
        test_11_08 = Dfvd.t11_find_values_descending_08_to
        test_11_09 = Dfvd.t11_find_values_descending_09_below

    class Database_make_recordsetBerkeleydb(_DBOpenBerkeleydb):
        def setUp(self):
            super().setUp()
            Database_make_recordset.setup_detail(self)

        def tearDown(self):
            self.database.commit()
            super().tearDown()

        test_01 = Database_make_recordset.t01
        test_02 = Database_make_recordset.t02_add_record_to_field_value
        test_03 = Database_make_recordset.t03_add_record_to_field_value
        test_04 = Database_make_recordset.t04_add_record_to_field_value
        test_05 = Database_make_recordset.t05_add_record_to_field_value
        test_06 = Database_make_recordset.t06_remove_record_from_field_value
        test_07 = Database_make_recordset.t07_remove_record_from_field_value
        test_08 = Database_make_recordset.t08_remove_record_from_field_value
        test_09 = Database_make_recordset.t09_remove_record_from_field_value
        test_10 = Database_make_recordset.t10_remove_record_from_field_value
        test_11 = Database_make_recordset.t11_remove_record_from_field_value
        test_11_09 = (
            Database_make_recordset.t11_remove_record_from_field_value_09
        )
        test_12 = Database_make_recordset.t12_populate_segment
        test_13 = Database_make_recordset.t13_populate_segment
        test_14 = Database_make_recordset.t14_populate_segment
        test_15 = Database_make_recordset.t15_populate_segment
        test_16 = Database_make_recordset.t16_populate_segment
        test_17 = Database_make_recordset.t17_populate_segment
        test_18 = Database_make_recordset.t18_make_recordset_key_like
        test_19 = Database_make_recordset.t19_make_recordset_key_like
        test_20 = Database_make_recordset.t20_make_recordset_key_like
        test_21 = Database_make_recordset.t21_make_recordset_key_like
        test_22 = Database_make_recordset.t22_make_recordset_key_like
        test_23 = Database_make_recordset.t23_make_recordset_key
        test_24 = Database_make_recordset.t24_make_recordset_key
        test_25 = Database_make_recordset.t25_make_recordset_key
        test_26 = Database_make_recordset.t26_make_recordset_key
        test_27 = Database_make_recordset.t27_make_recordset_key_startswith
        test_28 = Database_make_recordset.t28_make_recordset_key_startswith
        test_29 = Database_make_recordset.t29_make_recordset_key_startswith
        test_30 = Database_make_recordset.t30_make_recordset_key_startswith
        test_31 = Database_make_recordset.t31_make_recordset_key_startswith
        test_32 = Database_make_recordset.t32_make_recordset_key_range
        test_33 = Database_make_recordset.t33_make_recordset_key_range
        test_34 = Database_make_recordset.t34_make_recordset_key_range
        test_35 = Database_make_recordset.t35_make_recordset_key_range
        test_36 = Database_make_recordset.t36_make_recordset_key_range
        test_37 = Database_make_recordset.t37_make_recordset_key_range
        test_38 = Database_make_recordset.t38_make_recordset_key_range
        test_39 = Database_make_recordset.t39_make_recordset_key_range
        test_40 = Database_make_recordset.t40_make_recordset_key_range
        test_41 = Database_make_recordset.t41_make_recordset_key_range
        test_42 = Database_make_recordset.t42_make_recordset_key_range
        test_43 = Database_make_recordset.t43_make_recordset_key_range
        test_44 = Database_make_recordset.t44_make_recordset_key_range
        test_45 = Database_make_recordset.t45_make_recordset_key_range
        test_46 = Database_make_recordset.t46_make_recordset_all
        test_47 = Database_make_recordset.t47_unfile_records_under
        test_48 = Database_make_recordset.t48_unfile_records_under
        test_49 = Database_make_recordset.t49_file_records_under
        test_50 = Database_make_recordset.t50_file_records_under
        test_51 = Database_make_recordset.t51_file_records_under
        test_52 = Database_make_recordset.t52_file_records_under
        test_53 = Database_make_recordset.t53_file_records_under
        test_54 = Database_make_recordset.t54_file_records_under
        test_55 = Database_make_recordset.t55_file_records_under
        test_56 = Database_make_recordset.t56__get_segment_record_numbers
        test_57 = Database_make_recordset.t57__populate_recordset_segment
        test_58 = Database_make_recordset.t58_database_cursor
        test_59 = Database_make_recordset.t59_create_recordset_cursor

    class Database_freed_record_numberBerkeleydb(_DBOpenBerkeleydb):
        def setUp(self):
            super().setUp()
            Database_freed_record_number.setup_detail(self)

        def tearDown(self):
            self.database.commit()
            super().tearDown()

        Dfrn = Database_freed_record_number
        test_01 = Dfrn.t01
        test_02_01 = Dfrn.t02_note_freed_record_number_segment_01
        test_02_02 = Dfrn.t02_note_freed_record_number_segment_02
        test_03 = Dfrn.t03_get_lowest_freed_record_number
        test_04 = Dfrn.t04_get_lowest_freed_record_number
        test_05 = Dfrn.t05_get_lowest_freed_record_number
        test_06 = Dfrn.t06_get_lowest_freed_record_number
        test_07 = Dfrn.t07_get_lowest_freed_record_number
        test_08 = Dfrn.t08_get_lowest_freed_record_number

    # Does this test add anything beyond Database_freed_record_number?
    class Database_empty_freed_record_numberBerkeleydb(_DBOpenBerkeleydb):
        def setUp(self):
            super().setUp()
            Database_empty_freed_record_number.setup_detail(self)

        test_01 = Database_empty_freed_record_number.t01

    class RecordsetCursorBerkeleydb(_DBOpenBerkeleydb):
        def setUp(self):
            super().setUp()
            RecordsetCursor.setup_detail(self)

        test_01 = RecordsetCursor.t01
        test_02 = RecordsetCursor.t02___init__01
        test_03 = RecordsetCursor.t03___init__02
        test_04 = RecordsetCursor.t04__get_record


if bsddb3:

    class _DBBsddb3(_DB):

        def get_connection_class(self):
            return bsddb3.db

    class Database___init__Bsddb3(_DBBsddb3):

        test_01 = Database___init__.t01
        test_02 = Database___init__.t02
        test_03 = Database___init__.t03
        test_04 = Database___init__.t04
        test_05 = Database___init__.t05
        test_06 = Database___init__.t06
        test_07 = Database___init__.t07

    # Transaction methods, except start_transaction, do not raise exceptions if
    # called when no database open but do nothing.
    class Database_transaction_methodsBsddb3(_DBBsddb3):
        def setUp(self):
            super().setUp()
            Database_transaction_methods.setup_detail(self)

        test_01 = Database_transaction_methods.t01_start_transaction
        test_02 = Database_transaction_methods.t02_backout
        test_03 = Database_transaction_methods.t03_commit
        test_04 = Database_transaction_methods.t04

    # Methods which do not require database to be open.
    class DatabaseInstanceBsddb3(_DBBsddb3):
        def setUp(self):
            super().setUp()
            DatabaseInstance.setup_detail(self)

        test_01 = DatabaseInstance.t01_validate_segment_size_bytes
        test_02 = DatabaseInstance.t02_environment_flags
        test_03 = DatabaseInstance.t03_encode_record_number
        test_04 = DatabaseInstance.t04_decode_record_number
        test_05 = DatabaseInstance.t05_encode_record_selector
        test_06 = DatabaseInstance.t06_make_recordset

    # Memory databases are used for these tests.
    class Database_open_databaseBsddb3(_DBBsddb3):

        test_01 = Database_open_database.t01
        test_02 = Database_open_database.t02
        test_03 = Database_open_database.t03
        test_04 = Database_open_database.t04_close_database
        test_05 = Database_open_database.t05_close_database_contexts
        test_06 = Database_open_database.t06
        test_07 = Database_open_database.t07
        test_08 = Database_open_database.t08
        test_09 = Database_open_database.t09
        test_10 = Database_open_database.t10_file_name_for_database
        test_11 = Database_open_database.t11_checkpoint_before_close_dbenv
        test_12 = Database_open_database.t12_is_database_file_active
        check_specification = Database_open_database.check_specification

    # Memory databases cannot be used for these tests.
    class Database_add_field_to_existing_databaseBsddb3(_DBBsddb3):

        Dafted = Database_add_field_to_existing_database
        test_13 = Dafted.t13_add_field_to_open_database

    # Memory databases are used for these tests.
    # This one has to look like a real application (almost).
    # Do not need to catch the self.__class__.SegmentSizeError exception in
    # _ED.open_database() method.
    class Database_do_database_taskBsddb3(unittest.TestCase):
        # SegmentSize.db_segment_size_bytes is not reset in this class because
        # only one pass through the test loop is done: for bsddb3.  Compare
        # with modules test__sqlite and test__nosql where two passes are done.

        def setUp(self):
            class _ED(_db.Database):
                def open_database(self, **k):
                    super().open_database(bsddb3.db, **k)

            class _AD(_ED):
                def __init__(self, folder, **k):
                    super().__init__({}, folder, **k)

            self._AD = _AD

        def tearDown(self):
            self.database = None
            self._AD = None
            logdir = "___memlogs_memory_db"
            if os.path.exists(logdir):
                for f in os.listdir(logdir):
                    if f.startswith("log."):
                        os.remove(os.path.join(logdir, f))
                os.rmdir(logdir)

        test01 = Database_do_database_task.t01_do_database_task

    # Memory databases are used for these tests.
    # Use the 'testing only' segment size for convenience of setup and
    # eyeballing.
    class _DBOpenBsddb3(_DBBsddb3):
        def setUp(self):
            super().setUp()
            self.database = self._D(
                filespec.FileSpec(**{"file1": {"field1"}}),
                segment_size_bytes=None,
            )
            self.database.open_database(self.get_connection_class())

        def tearDown(self):
            self.database.close_database()
            super().tearDown()

    class DatabaseTransactionsBsddb3(_DBOpenBsddb3):

        test_01 = DatabaseTransactions.t01
        test_02 = DatabaseTransactions.t02
        test_03 = DatabaseTransactions.t03
        test_04 = DatabaseTransactions.t04
        test_05 = DatabaseTransactions.t05

    class Database_put_replace_deleteBsddb3(_DBOpenBsddb3):

        test_01 = Database_put_replace_delete.t01
        test_02 = Database_put_replace_delete.t02_put
        test_03 = Database_put_replace_delete.t03_put
        test_04 = Database_put_replace_delete.t04_put
        test_05 = Database_put_replace_delete.t05_replace
        test_06 = Database_put_replace_delete.t06_delete

    class Database_methodsBsddb3(_DBOpenBsddb3):

        create_ebm = Database_methods.create_ebm
        create_ebm_extra = Database_methods.create_ebm_extra
        test_01 = Database_methods.t01
        test_02 = Database_methods.t02_get_primary_record
        test_03 = Database_methods.t03_get_primary_record
        test_04 = Database_methods.t04_get_primary_record
        test_05 = Database_methods.t05_remove_record_from_ebm
        test_06 = Database_methods.t06_remove_record_from_ebm
        test_07 = Database_methods.t07_add_record_to_ebm
        test_08 = Database_methods.t08_get_high_record
        test_14 = Database_methods.t14_recordset_record_number
        test_15 = Database_methods.t15_recordset_record_number
        test_16 = Database_methods.t16_recordset_record_number
        test_17 = Database_methods.t17_recordset_record_number_range
        test_18 = Database_methods.t18_recordset_record_number_range
        test_19 = Database_methods.t19_recordset_record_number_range
        test_20 = Database_methods.t20_recordset_record_number_range
        test_21 = Database_methods.t21_recordset_record_number_range
        test_22 = Database_methods.t22_recordset_record_number_range
        test_23 = Database_methods.t23_recordset_record_number_range
        test_24 = Database_methods.t24_recordset_ebm
        test_25 = Database_methods.t25_recordset_ebm
        test_26 = Database_methods.t26_get_table_connection

    class Database_find_values_emptyBsddb3(_DBOpenBsddb3):
        def setUp(self):
            super().setUp()
            Database_find_values_empty.setup_detail(self)

        get_keys = Database_find_values_empty.get_keys
        test_01 = Database_find_values_empty.t01_find_values
        test_02 = Database_find_values_empty.t02_find_values
        test_03 = Database_find_values_empty.t03_find_values
        test_04 = Database_find_values_empty.t04_find_values
        test_05 = Database_find_values_empty.t05_find_values
        test_06 = Database_find_values_empty.t06_find_values
        test_07 = Database_find_values_empty.t07_find_values
        test_08 = Database_find_values_empty.t08_find_values
        test_09 = Database_find_values_empty.t09_find_values
        test_10 = Database_find_values_empty.t10_find_values

    class Database_find_valuesBsddb3(_DBOpenBsddb3):
        def setUp(self):
            super().setUp()
            Database_find_values.setup_detail(self)

        get_keys = Database_find_values.get_keys
        test_01 = Database_find_values.t11_find_values_01
        test_02 = Database_find_values.t11_find_values_02_above_below
        test_03 = Database_find_values.t11_find_values_03_above_to
        test_04 = Database_find_values.t11_find_values_04_from_to
        test_05 = Database_find_values.t11_find_values_05_from_below
        test_06 = Database_find_values.t11_find_values_06_above
        test_07 = Database_find_values.t11_find_values_07_from
        test_08 = Database_find_values.t11_find_values_08_to
        test_09 = Database_find_values.t11_find_values_09_below

    class Database_find_values_ascending_emptyBsddb3(_DBOpenBsddb3):
        def setUp(self):
            super().setUp()
            Database_find_values_ascending_empty.setup_detail(self)

        Dfvae = Database_find_values_ascending_empty
        get_keys = Dfvae.get_keys
        test_01 = Dfvae.t01_find_values_ascending
        test_02 = Dfvae.t02_find_values_ascending
        test_03 = Dfvae.t03_find_values_ascending
        test_04 = Dfvae.t04_find_values_ascending
        test_05 = Dfvae.t05_find_values_ascending
        test_06 = Dfvae.t06_find_values_ascending
        test_07 = Dfvae.t07_find_values_ascending
        test_08 = Dfvae.t08_find_values_ascending
        test_09 = Dfvae.t09_find_values_ascending
        test_10 = Dfvae.t10_find_values_ascending

    class Database_find_values_ascendingBsddb3(_DBOpenBsddb3):
        def setUp(self):
            super().setUp()
            Database_find_values_ascending.setup_detail(self)

        Dfva = Database_find_values_ascending
        get_keys = Dfva.get_keys
        test_01 = Dfva.t11_find_values_ascending_01
        test_02 = Dfva.t11_find_values_ascending_02_above_below
        test_03 = Dfva.t11_find_values_ascending_03_above_to
        test_04 = Dfva.t11_find_values_ascending_04_from_to
        test_05 = Dfva.t11_find_values_ascending_05_from_below
        test_06 = Dfva.t11_find_values_ascending_06_above
        test_07 = Dfva.t11_find_values_ascending_07_from
        test_08 = Dfva.t11_find_values_ascending_08_to
        test_09 = Dfva.t11_find_values_ascending_09_below

    class Database_find_values_descending_emptyBsddb3(_DBOpenBsddb3):
        def setUp(self):
            super().setUp()
            Database_find_values_descending_empty.setup_detail(self)

        Dfvde = Database_find_values_descending_empty
        get_keys = Dfvde.get_keys
        test_01 = Dfvde.t01_find_values_descending
        test_02 = Dfvde.t02_find_values_descending
        test_03 = Dfvde.t03_find_values_descending
        test_04 = Dfvde.t04_find_values_descending
        test_05 = Dfvde.t05_find_values_descending
        test_06 = Dfvde.t06_find_values_descending
        test_07 = Dfvde.t07_find_values_descending
        test_08 = Dfvde.t08_find_values_descending
        test_09 = Dfvde.t09_find_values_descending
        test_10 = Dfvde.t10_find_values_descending

    class Database_find_values_descendingBsddb3(_DBOpenBsddb3):
        def setUp(self):
            super().setUp()
            Database_find_values_descending.setup_detail(self)

        Dfvd = Database_find_values_descending
        get_keys = Dfvd.get_keys
        test_11_01 = Dfvd.t11_find_values_descending_01
        test_11_02 = Dfvd.t11_find_values_descending_02_above_below
        test_11_03 = Dfvd.t11_find_values_descending_03_above_to
        test_11_04 = Dfvd.t11_find_values_descending_04_from_to
        test_11_05 = Dfvd.t11_find_values_descending_05_from_below
        test_11_06 = Dfvd.t11_find_values_descending_06_above
        test_11_07 = Dfvd.t11_find_values_descending_07_from
        test_11_08 = Dfvd.t11_find_values_descending_08_to
        test_11_09 = Dfvd.t11_find_values_descending_09_below

    class Database_make_recordsetBsddb3(_DBOpenBsddb3):
        def setUp(self):
            super().setUp()
            Database_make_recordset.setup_detail(self)

        def tearDown(self):
            self.database.commit()
            super().tearDown()

        test_01 = Database_make_recordset.t01
        test_02 = Database_make_recordset.t02_add_record_to_field_value
        test_03 = Database_make_recordset.t03_add_record_to_field_value
        test_04 = Database_make_recordset.t04_add_record_to_field_value
        test_05 = Database_make_recordset.t05_add_record_to_field_value
        test_06 = Database_make_recordset.t06_remove_record_from_field_value
        test_07 = Database_make_recordset.t07_remove_record_from_field_value
        test_08 = Database_make_recordset.t08_remove_record_from_field_value
        test_09 = Database_make_recordset.t09_remove_record_from_field_value
        test_10 = Database_make_recordset.t10_remove_record_from_field_value
        test_11 = Database_make_recordset.t11_remove_record_from_field_value
        test_11_09 = (
            Database_make_recordset.t11_remove_record_from_field_value_09
        )
        test_12 = Database_make_recordset.t12_populate_segment
        test_13 = Database_make_recordset.t13_populate_segment
        test_14 = Database_make_recordset.t14_populate_segment
        test_15 = Database_make_recordset.t15_populate_segment
        test_16 = Database_make_recordset.t16_populate_segment
        test_17 = Database_make_recordset.t17_populate_segment
        test_18 = Database_make_recordset.t18_make_recordset_key_like
        test_19 = Database_make_recordset.t19_make_recordset_key_like
        test_20 = Database_make_recordset.t20_make_recordset_key_like
        test_21 = Database_make_recordset.t21_make_recordset_key_like
        test_22 = Database_make_recordset.t22_make_recordset_key_like
        test_23 = Database_make_recordset.t23_make_recordset_key
        test_24 = Database_make_recordset.t24_make_recordset_key
        test_25 = Database_make_recordset.t25_make_recordset_key
        test_26 = Database_make_recordset.t26_make_recordset_key
        test_27 = Database_make_recordset.t27_make_recordset_key_startswith
        test_28 = Database_make_recordset.t28_make_recordset_key_startswith
        test_29 = Database_make_recordset.t29_make_recordset_key_startswith
        test_30 = Database_make_recordset.t30_make_recordset_key_startswith
        test_31 = Database_make_recordset.t31_make_recordset_key_startswith
        test_32 = Database_make_recordset.t32_make_recordset_key_range
        test_33 = Database_make_recordset.t33_make_recordset_key_range
        test_34 = Database_make_recordset.t34_make_recordset_key_range
        test_35 = Database_make_recordset.t35_make_recordset_key_range
        test_36 = Database_make_recordset.t36_make_recordset_key_range
        test_37 = Database_make_recordset.t37_make_recordset_key_range
        test_38 = Database_make_recordset.t38_make_recordset_key_range
        test_39 = Database_make_recordset.t39_make_recordset_key_range
        test_40 = Database_make_recordset.t40_make_recordset_key_range
        test_41 = Database_make_recordset.t41_make_recordset_key_range
        test_42 = Database_make_recordset.t42_make_recordset_key_range
        test_43 = Database_make_recordset.t43_make_recordset_key_range
        test_44 = Database_make_recordset.t44_make_recordset_key_range
        test_45 = Database_make_recordset.t45_make_recordset_key_range
        test_46 = Database_make_recordset.t46_make_recordset_all
        test_47 = Database_make_recordset.t47_unfile_records_under
        test_48 = Database_make_recordset.t48_unfile_records_under
        test_49 = Database_make_recordset.t49_file_records_under
        test_50 = Database_make_recordset.t50_file_records_under
        test_51 = Database_make_recordset.t51_file_records_under
        test_52 = Database_make_recordset.t52_file_records_under
        test_53 = Database_make_recordset.t53_file_records_under
        test_54 = Database_make_recordset.t54_file_records_under
        test_55 = Database_make_recordset.t55_file_records_under
        test_56 = Database_make_recordset.t56__get_segment_record_numbers
        test_57 = Database_make_recordset.t57__populate_recordset_segment
        test_58 = Database_make_recordset.t58_database_cursor
        test_59 = Database_make_recordset.t59_create_recordset_cursor

    class Database_freed_record_numberBsddb3(_DBOpenBsddb3):
        def setUp(self):
            super().setUp()
            Database_freed_record_number.setup_detail(self)

        def tearDown(self):
            self.database.commit()
            super().tearDown()

        Dfrn = Database_freed_record_number
        test_01 = Dfrn.t01
        test_02_01 = Dfrn.t02_note_freed_record_number_segment_01
        test_02_02 = Dfrn.t02_note_freed_record_number_segment_02
        test_03 = Dfrn.t03_get_lowest_freed_record_number
        test_04 = Dfrn.t04_get_lowest_freed_record_number
        test_05 = Dfrn.t05_get_lowest_freed_record_number
        test_06 = Dfrn.t06_get_lowest_freed_record_number
        test_07 = Dfrn.t07_get_lowest_freed_record_number
        test_08 = Dfrn.t08_get_lowest_freed_record_number

    # Does this test add anything beyond Database_freed_record_number?
    class Database_empty_freed_record_numberBsddb3(_DBOpenBsddb3):
        def setUp(self):
            super().setUp()
            Database_empty_freed_record_number.setup_detail(self)

        test_01 = Database_empty_freed_record_number.t01

    class RecordsetCursorBsddb3(_DBOpenBsddb3):
        def setUp(self):
            super().setUp()
            RecordsetCursor.setup_detail(self)

        test_01 = RecordsetCursor.t01
        test_02 = RecordsetCursor.t02___init__01
        test_03 = RecordsetCursor.t03___init__02
        test_04 = RecordsetCursor.t04__get_record


if __name__ == "__main__":
    runner = unittest.TextTestRunner
    loader = unittest.defaultTestLoader.loadTestsFromTestCase
    if berkeleydb:
        runner().run(loader(Database___init__Berkeleydb))
        runner().run(loader(Database_transaction_methodsBerkeleydb))
        runner().run(loader(DatabaseInstanceBerkeleydb))
        runner().run(loader(Database_open_databaseBerkeleydb))
        runner().run(loader(Database_add_field_to_existing_databaseBerkeleydb))
        runner().run(loader(Database_do_database_taskBerkeleydb))
        runner().run(loader(DatabaseTransactionsBerkeleydb))
        runner().run(loader(Database_put_replace_deleteBerkeleydb))
        runner().run(loader(Database_methodsBerkeleydb))
        runner().run(loader(Database_find_valuesBerkeleydb))
        runner().run(loader(Database_find_values_ascendingBerkeleydb))
        runner().run(loader(Database_find_values_descendingBerkeleydb))
        runner().run(loader(Database_find_values_emptyBerkeleydb))
        runner().run(loader(Database_find_values_ascending_emptyBerkeleydb))
        runner().run(loader(Database_find_values_descending_emptyBerkeleydb))
        runner().run(loader(Database_make_recordsetBerkeleydb))
        runner().run(loader(Database_freed_record_numberBerkeleydb))
        runner().run(loader(Database_empty_freed_record_numberBerkeleydb))
        runner().run(loader(RecordsetCursorBerkeleydb))
    if bsddb3:
        runner().run(loader(Database___init__Bsddb3))
        runner().run(loader(Database_transaction_methodsBsddb3))
        runner().run(loader(DatabaseInstanceBsddb3))
        runner().run(loader(Database_open_databaseBsddb3))
        runner().run(loader(Database_add_field_to_existing_databaseBsddb3))
        runner().run(loader(Database_do_database_taskBsddb3))
        runner().run(loader(DatabaseTransactionsBsddb3))
        runner().run(loader(Database_put_replace_deleteBsddb3))
        runner().run(loader(Database_methodsBsddb3))
        runner().run(loader(Database_find_valuesBsddb3))
        runner().run(loader(Database_find_values_ascendingBsddb3))
        runner().run(loader(Database_find_values_descendingBsddb3))
        runner().run(loader(Database_find_values_emptyBsddb3))
        runner().run(loader(Database_find_values_ascending_emptyBsddb3))
        runner().run(loader(Database_find_values_descending_emptyBsddb3))
        runner().run(loader(Database_make_recordsetBsddb3))
        runner().run(loader(Database_freed_record_numberBsddb3))
        runner().run(loader(Database_empty_freed_record_numberBsddb3))
        runner().run(loader(RecordsetCursorBsddb3))
