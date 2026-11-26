# test_recordlist_methods.py
# Copyright 2026 Roger Marsh
# Licence: See LICENCE (BSD licence)

"""Verify correct records are selected by recordlist_* methods."""

import unittest
import os
import re

try:
    import unqlite
except ImportError:  # Not ModuleNotFoundError for Pythons earlier than 3.6
    unqlite = None
try:
    import vedis
except ImportError:  # Not ModuleNotFoundError for Pythons earlier than 3.6
    vedis = None
try:
    import berkeleydb
except ImportError:  # Not ModuleNotFoundError for Pythons earlier than 3.6
    berkeleydb = None
try:
    import bsddb3
except ImportError:  # Not ModuleNotFoundError for Pythons earlier than 3.6
    bsddb3 = None
try:
    import sqlite3
except ImportError:  # Not ModuleNotFoundError for Pythons earlier than 3.6
    sqlite3 = None
try:
    import apsw
except ImportError:  # Not ModuleNotFoundError for Pythons earlier than 3.6
    apsw = None
try:
    import lmdb
except ImportError:  # Not ModuleNotFoundError for Pythons earlier than 3.6
    lmdb = None
try:
    from dpt_dbms import dptapi
except ImportError:  # Not ModuleNotFoundError for Pythons earlier than 3.6
    dptapi = None

from . import _index_generator
from ..segmentsize import SegmentSize

try:
    from .. import _nosql
except ImportError:  # Not ModuleNotFoundError for Pythons earlier than 3.6
    _nosql = None
try:
    from .. import _sqlite
except ImportError:  # Not ModuleNotFoundError for Pythons earlier than 3.6
    _sqlite = None
try:
    from .. import _lmdb
except ImportError:  # Not ModuleNotFoundError for Pythons earlier than 3.6
    _lmdb = None
try:
    from .. import _db
except ImportError:  # Not ModuleNotFoundError for Pythons earlier than 3.6
    _db = None
try:
    from .. import _dpt
except ImportError:  # Not ModuleNotFoundError for Pythons earlier than 3.6
    _dpt = None
try:
    from ... import ndbm_module
except ImportError:  # Not ModuleNotFoundError for Pythons earlier than 3.6
    ndbm_module = None
try:
    from ... import gnu_module
except ImportError:  # Not ModuleNotFoundError for Pythons earlier than 3.6
    gnu_module = None

from ..constants import FILE

GE = "ge"
GT = "gt"
LE = "le"
LT = "lt"
data = ("acegikmoqsuwy", "chmrw")
TABLE = "Games"
TMP = "__tmp"
TAG = "Tag"

# Single character index values make the test results easier to evaluate.
subtests = (
    ({GT: "c", LT: "q"}, 18),
    ({GT: "d", LT: "q"}, 18),
    ({GT: "c", LT: "p"}, 18),
    ({GT: "d", LT: "p"}, 18),
    ({GT: "c", LE: "q"}, 18),
    ({GT: "d", LE: "q"}, 18),
    ({GT: "c", LE: "p"}, 18),
    ({GT: "d", LE: "p"}, 18),
    ({GE: "c", LE: "q"}, 18),
    ({GE: "d", LE: "q"}, 18),
    ({GE: "c", LE: "p"}, 18),
    ({GE: "d", LE: "p"}, 18),
    ({GE: "c", LT: "q"}, 18),
    ({GE: "d", LT: "q"}, 18),
    ({GE: "c", LT: "p"}, 18),
    ({GE: "d", LT: "p"}, 18),
    ({GT: "c"}, 18),
    ({GT: "d"}, 18),
    ({GE: "c"}, 18),
    ({GE: "d"}, 18),
    ({LE: "q"}, 18),
    ({LE: "p"}, 18),
    ({LT: "q"}, 18),
    ({LT: "p"}, 18),
    ({}, 18),
)


class _Database(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Overridden in _DatabaseDptapiGroup class.
        cls._number = ((1, 1), (5, 1))
        cls._range = ((2, 5, 4),)

        cls._tmp = TMP
        cls._folder = os.path.expanduser(os.path.join("~", cls._tmp))
        cls.dg = _index_generator.DataGenerator(
            tablename=TABLE, primary=TABLE, data=cls._data
        )
        cls.generated_filespec = _index_generator.generate_filespec(cls.dg)
        cls.__ssb = SegmentSize.db_segment_size_bytes
        cls.database = cls._engine.Database(
            cls.generated_filespec,
            folder=cls._folder,
            segment_size_bytes=None,
        )
        cls.database.open_database(*cls._oda)
        cls.database.start_transaction()
        try:
            _index_generator.populate_many(
                cls.database, cls.dg, transaction=False
            )
        finally:
            cls.database.commit()

    @classmethod
    def tearDownClass(cls):
        cls.database.close_database()
        cls.database = None
        SegmentSize.db_segment_size_bytes = cls.__ssb

    def record_number_test(self):
        for key, count in self._number:
            with self.subTest(key=key):
                self.database.start_read_only_transaction()
                try:
                    recordlist = self.database.recordlist_record_number(
                        TABLE, key=key
                    )
                    self.assertEqual(recordlist.count_records(), count)
                finally:
                    self.database.end_read_only_transaction()

    def record_number_range_test(self):
        for keystart, keyend, count in self._range:
            with self.subTest(keystart=keystart, keyend=keyend):
                self.database.start_read_only_transaction()
                try:
                    recordlist = self.database.recordlist_record_number_range(
                        TABLE, keystart=keystart, keyend=keyend
                    )
                    self.assertEqual(recordlist.count_records(), count)
                finally:
                    self.database.end_read_only_transaction()

    def ebm_test(self):
        self.database.start_read_only_transaction()
        try:
            recordlist = self.database.recordlist_ebm(TABLE)
            self.assertEqual(recordlist.count_records(), 18)
        finally:
            self.database.end_read_only_transaction()

    def key_like_test(self):
        for keylike, count in (("c", 18), ("i", 13), ("r", 5), ("t", 0)):
            with self.subTest(keylike=keylike, count=count):
                self.database.start_read_only_transaction()
                try:
                    recordlist = self.database.recordlist_key_like(
                        TABLE,
                        TAG,
                        keylike=self.database.encode_record_selector(keylike),
                    )
                    self.assertEqual(recordlist.count_records(), count)
                finally:
                    self.database.end_read_only_transaction()

    def key_test(self):
        for key, count in (("c", 18), ("i", 13), ("r", 5), ("t", 0)):
            with self.subTest(key=key, count=count):
                self.database.start_read_only_transaction()
                try:
                    recordlist = self.database.recordlist_key(
                        TABLE,
                        TAG,
                        key=self.database.encode_record_selector(key),
                    )
                    self.assertEqual(recordlist.count_records(), count)
                finally:
                    self.database.end_read_only_transaction()

    def key_startswith_test(self):
        for keystart, count in (("c", 18), ("i", 13), ("r", 5), ("t", 0)):
            with self.subTest(keystart=keystart, count=count):
                self.database.start_read_only_transaction()
                try:
                    recordlist = self.database.recordlist_key_startswith(
                        TABLE,
                        TAG,
                        keystart=self.database.encode_record_selector(
                            keystart
                        ),
                    )
                    self.assertEqual(recordlist.count_records(), count)
                finally:
                    self.database.end_read_only_transaction()

    def key_range_test(self):
        for spec, count in subtests:
            with self.subTest(spec=spec, count=count):
                spec = {
                    key: self.database.encode_record_selector(value)
                    for key, value in spec.items()
                }
                self.database.start_read_only_transaction()
                try:
                    recordlist = self.database.recordlist_key_range(
                        TABLE, TAG, **spec
                    )
                    self.assertEqual(recordlist.count_records(), count)
                finally:
                    self.database.end_read_only_transaction()

    def all_test(self):
        self.database.start_read_only_transaction()
        try:
            recordlist = self.database.recordlist_all(TABLE, TAG)
            self.assertEqual(recordlist.count_records(), 18)
        finally:
            self.database.end_read_only_transaction()

    def nil_test(self):
        self.database.start_read_only_transaction()
        try:
            recordlist = self.database.recordlist_nil(TABLE)
            self.assertEqual(recordlist.count_records(), 0)
        finally:
            self.database.end_read_only_transaction()


class _DatabaseBerkeley(_Database):
    @classmethod
    def setUpClass(cls):
        cls._data = data
        super().setUpClass()

    @classmethod
    def tearDownClass(cls):
        super().tearDownClass()
        logdir = "___memlogs_memory_db"
        if os.path.exists(logdir):
            for f in os.listdir(logdir):
                if f.startswith("log."):
                    os.remove(os.path.join(logdir, f))
            os.rmdir(logdir)
        if os.path.exists(cls._folder):
            logdir = os.path.join(cls._folder, "___logs_" + cls._tmp)
            if os.path.exists(logdir):
                for f in os.listdir(logdir):
                    if f.startswith("log."):
                        os.remove(os.path.join(logdir, f))
                os.rmdir(logdir)
            for f in os.listdir(cls._folder):
                os.remove(os.path.join(cls._folder, f))
            os.rmdir(cls._folder)


class _DatabaseDpt(_Database):
    @classmethod
    def tearDownClass(cls):
        super().tearDownClass()
        if os.path.exists(cls._folder):
            cls._delete_dpt(cls._folder)

    @classmethod
    def _delete_dpt(cls, pathname):
        if os.path.isdir(pathname):
            for item in os.listdir(pathname):
                cls._delete_dpt(os.path.join(pathname, item))
            os.rmdir(pathname)
        else:
            os.remove(pathname)


class _DatabaseOther(_Database):
    @classmethod
    def setUpClass(cls):
        cls._data = data
        super().setUpClass()

    @classmethod
    def tearDownClass(cls):
        super().tearDownClass()
        if os.path.exists(cls._folder):
            for f in os.listdir(cls._folder):
                os.remove(os.path.join(cls._folder, f))
            os.rmdir(cls._folder)


if unqlite:

    class _DatabaseUnqlite(_DatabaseOther):
        @classmethod
        def setUpClass(cls):
            cls._oda = unqlite, unqlite.UnQLite, unqlite.UnQLiteError
            cls._engine = _nosql
            super().setUpClass()

        test_01_record_number = _Database.record_number_test
        test_02_record_number_range = _Database.record_number_range_test
        test_03_ebm = _Database.ebm_test
        test_04_key_like = _Database.key_like_test
        test_05_key = _Database.key_test
        test_06_key_startswith = _Database.key_startswith_test
        test_07_key_range = _Database.key_range_test
        test_08_all = _Database.all_test
        test_09_nil = _Database.nil_test


if vedis:

    class _DatabaseVedis(_DatabaseOther):
        @classmethod
        def setUpClass(cls):
            cls._oda = vedis, vedis.Vedis, None
            cls._engine = _nosql
            super().setUpClass()

        test_01_record_number = _Database.record_number_test
        test_02_record_number_range = _Database.record_number_range_test
        test_03_ebm = _Database.ebm_test
        test_04_key_like = _Database.key_like_test
        test_05_key = _Database.key_test
        test_06_key_startswith = _Database.key_startswith_test
        test_07_key_range = _Database.key_range_test
        test_08_all = _Database.all_test
        test_09_nil = _Database.nil_test


if berkeleydb:

    class _DatabaseBerkeleydb(_DatabaseBerkeley):
        @classmethod
        def setUpClass(cls):
            cls._oda = (berkeleydb.db,)
            cls._engine = _db
            super().setUpClass()

        test_01_record_number = _Database.record_number_test
        test_02_record_number_range = _Database.record_number_range_test
        test_03_ebm = _Database.ebm_test
        test_04_key_like = _Database.key_like_test
        test_05_key = _Database.key_test
        test_06_key_startswith = _Database.key_startswith_test
        test_07_key_range = _Database.key_range_test
        test_08_all = _Database.all_test
        test_09_nil = _Database.nil_test


if bsddb3:

    class _DatabaseBsddb3(_DatabaseBerkeley):
        @classmethod
        def setUpClass(cls):
            cls._oda = (bsddb3.db,)
            cls._engine = _db
            super().setUpClass()

        test_01_record_number = _Database.record_number_test
        test_02_record_number_range = _Database.record_number_range_test
        test_03_ebm = _Database.ebm_test
        test_04_key_like = _Database.key_like_test
        test_05_key = _Database.key_test
        test_06_key_startswith = _Database.key_startswith_test
        test_07_key_range = _Database.key_range_test
        test_08_all = _Database.all_test
        test_09_nil = _Database.nil_test


if sqlite3:

    class _DatabaseSqlite3(_DatabaseOther):
        @classmethod
        def setUpClass(cls):
            cls._oda = (sqlite3,)
            cls._engine = _sqlite
            super().setUpClass()

        test_01_record_number = _Database.record_number_test
        test_02_record_number_range = _Database.record_number_range_test
        test_03_ebm = _Database.ebm_test
        test_04_key_like = _Database.key_like_test
        test_05_key = _Database.key_test
        test_06_key_startswith = _Database.key_startswith_test
        test_07_key_range = _Database.key_range_test
        test_08_all = _Database.all_test
        test_09_nil = _Database.nil_test


if apsw:

    class _DatabaseApsw(_DatabaseOther):
        @classmethod
        def setUpClass(cls):
            cls._oda = (apsw,)
            cls._engine = _sqlite
            super().setUpClass()

        test_01_record_number = _Database.record_number_test
        test_02_record_number_range = _Database.record_number_range_test
        test_03_ebm = _Database.ebm_test
        test_04_key_like = _Database.key_like_test
        test_05_key = _Database.key_test
        test_06_key_startswith = _Database.key_startswith_test
        test_07_key_range = _Database.key_range_test
        test_08_all = _Database.all_test
        test_09_nil = _Database.nil_test


if lmdb:

    class _DatabaseLmdb(_DatabaseOther):
        @classmethod
        def setUpClass(cls):
            cls._oda = (lmdb,)
            cls._engine = _lmdb
            super().setUpClass()

        test_01_record_number = _Database.record_number_test
        test_02_record_number_range = _Database.record_number_range_test
        test_03_ebm = _Database.ebm_test
        test_04_key_like = _Database.key_like_test
        test_05_key = _Database.key_test
        test_06_key_startswith = _Database.key_startswith_test
        test_07_key_range = _Database.key_range_test
        test_08_all = _Database.all_test
        test_09_nil = _Database.nil_test


if dptapi:

    class _DatabaseDptapi(_DatabaseDpt):
        @classmethod
        def setUpClass(cls):
            cls._oda = ()
            cls._engine = _dpt
            cls._data = data
            super().setUpClass()

        test_01_record_number = _Database.record_number_test
        test_02_record_number_range = _Database.record_number_range_test
        test_03_ebm = _Database.ebm_test
        test_04_key_like = _Database.key_like_test
        test_05_key = _Database.key_test
        test_06_key_startswith = _Database.key_startswith_test
        test_07_key_range = _Database.key_range_test
        test_08_all = _Database.all_test
        test_09_nil = _Database.nil_test

    class _DatabaseDptapiGroup(_DatabaseDpt):
        @classmethod
        def setUpClass(cls):
            cls._oda = ()
            cls._engine = _dpt
            cls._data = ()

            # Setup first file in group with same name as group and
            # records from data[0].
            first_folder = os.path.expanduser(os.path.join("~", TMP))
            dg = _index_generator.DataGenerator(
                tablename=TABLE, primary=TABLE, data=data[:1]
            )
            generated_filespec = _index_generator.generate_filespec(dg)
            first_file_name = generated_filespec[TABLE][FILE]
            ssb = SegmentSize.db_segment_size_bytes
            database = cls._engine.Database(
                generated_filespec,
                folder=first_folder,
                segment_size_bytes=None,
            )
            database.open_database(*cls._oda)
            try:
                database.start_transaction()
                try:
                    _index_generator.populate_many(
                        database, dg, transaction=False
                    )
                finally:
                    database.commit()
            finally:
                database.close_database()
            SegmentSize.db_segment_size_bytes = ssb

            # Setup second file in group with name starting with group name
            # and records from data[1].
            second_folder = os.path.expanduser(os.path.join("~", TMP, TMP))
            second_table = TABLE + "1"
            dg = _index_generator.DataGenerator(
                tablename=second_table, primary=TABLE, data=data[-1:]
            )
            generated_filespec = _index_generator.generate_filespec(dg)
            second_file_name = generated_filespec[second_table][FILE]
            ssb = SegmentSize.db_segment_size_bytes
            database = cls._engine.Database(
                generated_filespec,
                folder=second_folder,
                segment_size_bytes=None,
            )
            database.open_database(*cls._oda)
            try:
                database.start_transaction()
                try:
                    _index_generator.populate_many(
                        database, dg, transaction=False
                    )
                finally:
                    database.commit()
            finally:
                database.close_database()
            SegmentSize.db_segment_size_bytes = ssb

            # Move <second folder>/games1.dpt to cls._folder.
            os.rename(
                os.path.join(second_folder, second_file_name),
                os.path.join(first_folder, second_file_name),
            )

            # This opens the file group but does not populate the database
            # because that was done for the two files earlier.
            super().setUpClass()

            # Both files in group have record numbers 1, 2, 3, 4, and 5, but
            # only one file in group has record number 5.
            cls._number = ((1, 2), (5, 1))
            cls._range = ((2, 5, 7),)

        test_01_record_number = _Database.record_number_test
        test_02_record_number_range = _Database.record_number_range_test
        test_03_ebm = _Database.ebm_test

        # GroupDVCursor class may enable recordlist_key_like method.
        def test_04_key_like(self):
            selector = self.database.encode_record_selector
            for keylike, count in (("c", 18), ("i", 13), ("r", 5), ("t", 0)):
                with self.subTest(keylike=keylike, count=count):
                    self.database.start_read_only_transaction()
                    try:
                        self.assertRaisesRegex(
                            RuntimeError,
                            r"Function is invalid in group context$",
                            self.database.recordlist_key_like,
                            *(TABLE, TAG),
                            **{"keylike": selector(keylike)},
                        )
                    finally:
                        self.database.end_read_only_transaction()

        test_05_key = _Database.key_test

        # GroupDVCursor class may enable recordlist_key_startswith method.
        def test_06_key_startswith(self):
            selector = self.database.encode_record_selector
            for keystart, count in (("c", 18), ("i", 13), ("r", 5), ("t", 0)):
                with self.subTest(keystart=keystart, count=count):
                    self.database.start_read_only_transaction()
                    try:
                        self.assertRaisesRegex(
                            RuntimeError,
                            r"Function is invalid in group context$",
                            self.database.recordlist_key_startswith,
                            *(TABLE, TAG),
                            **{"keystart": selector(keystart)},
                        )
                    finally:
                        self.database.end_read_only_transaction()

        test_07_key_range = _Database.key_range_test
        test_08_all = _Database.all_test
        test_09_nil = _Database.nil_test


if ndbm_module:

    class _DatabaseNdbm(_DatabaseOther):
        @classmethod
        def setUpClass(cls):
            cls._oda = ndbm_module, ndbm_module.Ndbm, None
            cls._engine = _nosql
            super().setUpClass()

        test_01_record_number = _Database.record_number_test
        test_02_record_number_range = _Database.record_number_range_test
        test_03_ebm = _Database.ebm_test
        test_04_key_like = _Database.key_like_test
        test_05_key = _Database.key_test
        test_06_key_startswith = _Database.key_startswith_test
        test_07_key_range = _Database.key_range_test
        test_08_all = _Database.all_test
        test_09_nil = _Database.nil_test


if gnu_module:

    class _DatabaseGnu(_DatabaseOther):
        @classmethod
        def setUpClass(cls):
            cls._oda = gnu_module, gnu_module.Gnu, None
            cls._engine = _nosql
            super().setUpClass()

        test_01_record_number = _Database.record_number_test
        test_02_record_number_range = _Database.record_number_range_test
        test_03_ebm = _Database.ebm_test
        test_04_key_like = _Database.key_like_test
        test_05_key = _Database.key_test
        test_06_key_startswith = _Database.key_startswith_test
        test_07_key_range = _Database.key_range_test
        test_08_all = _Database.all_test
        test_09_nil = _Database.nil_test


if __name__ == "__main__":
    runner = unittest.TextTestRunner
    loader = unittest.defaultTestLoader.loadTestsFromTestCase
    if unqlite:
        runner().run(loader(_DatabaseUnqlite))
    if vedis:
        runner().run(loader(_DatabaseVedis))
    if berkeleydb:
        runner().run(loader(_DatabaseBerkeleydb))
    if bsddb3:
        runner().run(loader(_DatabaseBsddb3))
    if sqlite3:
        runner().run(loader(_DatabaseSqlite3))
    if apsw:
        runner().run(loader(_DatabaseApsw))
    if lmdb:
        runner().run(loader(_DatabaseLmdb))
    if dptapi:
        runner().run(loader(_DatabaseDptapi))
    if ndbm_module:
        runner().run(loader(_DatabaseNdbm))
    if gnu_module:
        runner().run(loader(_DatabaseGnu))
