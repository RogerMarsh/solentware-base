# test_find_values_in_order.py
# Copyright 2026 Roger Marsh
# Licence: See LICENCE (BSD licence)

"""Verify all index values are returned in ascending or descending order.

The find_values_ascending and find_valuse_descending methods get the answers
to be tested.

The test_findvalues module verifies all index values are returned as a set.

"""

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

from .. import wherevalues
from ..constants import FILE

ABOVE = "above_value"
BELOW = "below_value"
FROM = "from_value"
TO = "to_value"
IN_SET = "in__set"
LIKE_PATTERN = "like_pattern"
IN = "in_"
LIKE = "like"
hjo = frozenset("hjo")
pat = re.compile("m")
data = ("acegikmoqsuwy", "chmrw")
TABLE = "Games"
TMP = "__tmp"

# Single character index values make the test results easier to evaluate.
subtests = (
    ({ABOVE: "c", BELOW: "q"}, "eghikmo"),
    ({ABOVE: "d", BELOW: "q"}, "eghikmo"),
    ({ABOVE: "c", BELOW: "p"}, "eghikmo"),
    ({ABOVE: "d", BELOW: "p"}, "eghikmo"),
    ({ABOVE: "c", TO: "q"}, "eghikmoq"),
    ({ABOVE: "d", TO: "q"}, "eghikmoq"),
    ({ABOVE: "c", TO: "p"}, "eghikmo"),
    ({ABOVE: "d", TO: "p"}, "eghikmo"),
    ({FROM: "c", TO: "q"}, "ceghikmoq"),
    ({FROM: "d", TO: "q"}, "eghikmoq"),
    ({FROM: "c", TO: "p"}, "ceghikmo"),
    ({FROM: "d", TO: "p"}, "eghikmo"),
    ({FROM: "c", BELOW: "q"}, "ceghikmo"),
    ({FROM: "d", BELOW: "q"}, "eghikmo"),
    ({FROM: "c", BELOW: "p"}, "ceghikmo"),
    ({FROM: "d", BELOW: "p"}, "eghikmo"),
    ({ABOVE: "c"}, "eghikmoqrsuwy"),
    ({ABOVE: "d"}, "eghikmoqrsuwy"),
    ({FROM: "c"}, "ceghikmoqrsuwy"),
    ({FROM: "d"}, "eghikmoqrsuwy"),
    ({TO: "q"}, "aceghikmoq"),
    ({TO: "p"}, "aceghikmo"),
    ({BELOW: "q"}, "aceghikmo"),
    ({BELOW: "p"}, "aceghikmo"),
    ({}, "aceghikmoqrsuwy"),
    ({ABOVE: "c", BELOW: "q", IN_SET: hjo}, "ho"),
    ({ABOVE: "d", BELOW: "q", IN_SET: hjo}, "ho"),
    ({ABOVE: "c", BELOW: "p", IN_SET: hjo}, "ho"),
    ({ABOVE: "d", BELOW: "p", IN_SET: hjo}, "ho"),
    ({ABOVE: "c", TO: "q", IN_SET: hjo}, "ho"),
    ({ABOVE: "d", TO: "q", IN_SET: hjo}, "ho"),
    ({ABOVE: "c", TO: "p", IN_SET: hjo}, "ho"),
    ({ABOVE: "d", TO: "p", IN_SET: hjo}, "ho"),
    ({FROM: "c", TO: "q", IN_SET: hjo}, "ho"),
    ({FROM: "d", TO: "q", IN_SET: hjo}, "ho"),
    ({FROM: "c", TO: "p", IN_SET: hjo}, "ho"),
    ({FROM: "d", TO: "p", IN_SET: hjo}, "ho"),
    ({FROM: "c", BELOW: "q", IN_SET: hjo}, "ho"),
    ({FROM: "d", BELOW: "q", IN_SET: hjo}, "ho"),
    ({FROM: "c", BELOW: "p", IN_SET: hjo}, "ho"),
    ({FROM: "d", BELOW: "p", IN_SET: hjo}, "ho"),
    ({ABOVE: "c", IN_SET: hjo}, "ho"),
    ({ABOVE: "d", IN_SET: hjo}, "ho"),
    ({FROM: "c", IN_SET: hjo}, "ho"),
    ({FROM: "d", IN_SET: hjo}, "ho"),
    ({TO: "q", IN_SET: hjo}, "ho"),
    ({TO: "p", IN_SET: hjo}, "ho"),
    ({BELOW: "q", IN_SET: hjo}, "ho"),
    ({BELOW: "p", IN_SET: hjo}, "ho"),
    ({IN_SET: hjo}, "ho"),
    ({ABOVE: "c", BELOW: "q", LIKE_PATTERN: pat}, "m"),
    ({ABOVE: "d", BELOW: "q", LIKE_PATTERN: pat}, "m"),
    ({ABOVE: "c", BELOW: "p", LIKE_PATTERN: pat}, "m"),
    ({ABOVE: "d", BELOW: "p", LIKE_PATTERN: pat}, "m"),
    ({ABOVE: "c", TO: "q", LIKE_PATTERN: pat}, "m"),
    ({ABOVE: "d", TO: "q", LIKE_PATTERN: pat}, "m"),
    ({ABOVE: "c", TO: "p", LIKE_PATTERN: pat}, "m"),
    ({ABOVE: "d", TO: "p", LIKE_PATTERN: pat}, "m"),
    ({FROM: "c", TO: "q", LIKE_PATTERN: pat}, "m"),
    ({FROM: "d", TO: "q", LIKE_PATTERN: pat}, "m"),
    ({FROM: "c", TO: "p", LIKE_PATTERN: pat}, "m"),
    ({FROM: "d", TO: "p", LIKE_PATTERN: pat}, "m"),
    ({FROM: "c", BELOW: "q", LIKE_PATTERN: pat}, "m"),
    ({FROM: "d", BELOW: "q", LIKE_PATTERN: pat}, "m"),
    ({FROM: "c", BELOW: "p", LIKE_PATTERN: pat}, "m"),
    ({FROM: "d", BELOW: "p", LIKE_PATTERN: pat}, "m"),
    ({ABOVE: "c", LIKE_PATTERN: pat}, "m"),
    ({ABOVE: "d", LIKE_PATTERN: pat}, "m"),
    ({FROM: "c", LIKE_PATTERN: pat}, "m"),
    ({FROM: "d", LIKE_PATTERN: pat}, "m"),
    ({TO: "q", LIKE_PATTERN: pat}, "m"),
    ({TO: "p", LIKE_PATTERN: pat}, "m"),
    ({BELOW: "q", LIKE_PATTERN: pat}, "m"),
    ({BELOW: "p", LIKE_PATTERN: pat}, "m"),
    ({LIKE_PATTERN: pat}, "m"),
    ({ABOVE: "c", BELOW: "q", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({ABOVE: "d", BELOW: "q", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({ABOVE: "c", BELOW: "p", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({ABOVE: "d", BELOW: "p", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({ABOVE: "c", TO: "q", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({ABOVE: "d", TO: "q", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({ABOVE: "c", TO: "p", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({ABOVE: "d", TO: "p", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({FROM: "c", TO: "q", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({FROM: "d", TO: "q", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({FROM: "c", TO: "p", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({FROM: "d", TO: "p", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({FROM: "c", BELOW: "q", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({FROM: "d", BELOW: "q", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({FROM: "c", BELOW: "p", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({FROM: "d", BELOW: "p", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({ABOVE: "c", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({ABOVE: "d", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({FROM: "c", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({FROM: "d", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({TO: "q", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({TO: "p", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({BELOW: "q", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({BELOW: "p", LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({LIKE_PATTERN: pat, IN_SET: hjo}, ""),
    ({LIKE_PATTERN: pat, IN_SET: hjo, IN: False}, "m"),
    ({LIKE_PATTERN: pat, IN_SET: hjo, IN: False, LIKE: False}, "acegikqrsuwy"),
)


class _Database(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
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
            _index_generator.populate(cls.database, cls.dg, transaction=False)
        finally:
            cls.database.commit()

    @classmethod
    def tearDownClass(cls):
        cls.database.close_database()
        cls.database = None
        SegmentSize.db_segment_size_bytes = cls.__ssb

    def find_values_test(self):
        for spec, answer in subtests:
            with self.subTest(spec=spec, answer=answer):
                valuespec = wherevalues.ValuesClause()
                valuespec.field = "Tag"
                valuespec.__dict__.update(**spec)
                self.database.start_read_only_transaction()
                try:
                    values = set(self.database.find_values(valuespec, TABLE))
                    self.assertEqual(values, set(answer))
                finally:
                    self.database.end_read_only_transaction()

    def find_values_ascending_test(self):
        for spec, answer in subtests:
            with self.subTest(spec=spec, answer=answer):
                valuespec = wherevalues.ValuesClause()
                valuespec.field = "Tag"
                valuespec.__dict__.update(**spec)
                self.database.start_read_only_transaction()
                try:
                    values = list(
                        self.database.find_values_ascending(valuespec, TABLE)
                    )
                    self.assertEqual(values, list(answer))
                finally:
                    self.database.end_read_only_transaction()

    def find_values_descending_test(self):
        for spec, answer in subtests:
            with self.subTest(spec=spec, answer=answer):
                valuespec = wherevalues.ValuesClause()
                valuespec.field = "Tag"
                valuespec.__dict__.update(**spec)
                self.database.start_read_only_transaction()
                try:
                    values = list(
                        self.database.find_values_descending(valuespec, TABLE)
                    )
                    self.assertEqual(values, list(reversed(answer)))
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

        test_01_find_values = _Database.find_values_test
        test_02_find_values_acsending = _Database.find_values_ascending_test
        test_03_find_values_decsending = _Database.find_values_descending_test


if vedis:

    class _DatabaseVedis(_DatabaseOther):
        @classmethod
        def setUpClass(cls):
            cls._oda = vedis, vedis.Vedis, None
            cls._engine = _nosql
            super().setUpClass()

        test_01_find_values = _Database.find_values_test
        test_02_find_values_acsending = _Database.find_values_ascending_test
        test_03_find_values_decsending = _Database.find_values_descending_test


if berkeleydb:

    class _DatabaseBerkeleydb(_DatabaseBerkeley):
        @classmethod
        def setUpClass(cls):
            cls._oda = (berkeleydb.db,)
            cls._engine = _db
            super().setUpClass()

        test_01_find_values = _Database.find_values_test
        test_02_find_values_acsending = _Database.find_values_ascending_test
        test_03_find_values_decsending = _Database.find_values_descending_test


if bsddb3:

    class _DatabaseBsddb3(_DatabaseBerkeley):
        @classmethod
        def setUpClass(cls):
            cls._oda = (bsddb3.db,)
            cls._engine = _db
            super().setUpClass()

        test_01_find_values = _Database.find_values_test
        test_02_find_values_acsending = _Database.find_values_ascending_test
        test_03_find_values_decsending = _Database.find_values_descending_test


if sqlite3:

    class _DatabaseSqlite3(_DatabaseOther):
        @classmethod
        def setUpClass(cls):
            cls._oda = (sqlite3,)
            cls._engine = _sqlite
            super().setUpClass()

        test_01_find_values = _Database.find_values_test
        test_02_find_values_acsending = _Database.find_values_ascending_test
        test_03_find_values_decsending = _Database.find_values_descending_test


if apsw:

    class _DatabaseApsw(_DatabaseOther):
        @classmethod
        def setUpClass(cls):
            cls._oda = (apsw,)
            cls._engine = _sqlite
            super().setUpClass()

        test_01_find_values = _Database.find_values_test
        test_02_find_values_acsending = _Database.find_values_ascending_test
        test_03_find_values_decsending = _Database.find_values_descending_test


if lmdb:

    class _DatabaseLmdb(_DatabaseOther):
        @classmethod
        def setUpClass(cls):
            cls._oda = (lmdb,)
            cls._engine = _lmdb
            super().setUpClass()

        test_01_find_values = _Database.find_values_test
        test_02_find_values_acsending = _Database.find_values_ascending_test
        test_03_find_values_decsending = _Database.find_values_descending_test


if dptapi:

    class _DatabaseDptapi(_DatabaseDpt):
        @classmethod
        def setUpClass(cls):
            cls._oda = ()
            cls._engine = _dpt
            cls._data = data
            super().setUpClass()

        test_01_find_values = _Database.find_values_test
        test_02_find_values_acsending = _Database.find_values_ascending_test
        test_03_find_values_decsending = _Database.find_values_descending_test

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
                    _index_generator.populate(database, dg, transaction=False)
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
                    _index_generator.populate(database, dg, transaction=False)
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

        test_01_find_values = _Database.find_values_test
        test_02_find_values_acsending = _Database.find_values_ascending_test
        test_03_find_values_decsending = _Database.find_values_descending_test


if ndbm_module:

    class _DatabaseNdbm(_DatabaseOther):
        @classmethod
        def setUpClass(cls):
            cls._oda = ndbm_module, ndbm_module.Ndbm, None
            cls._engine = _nosql
            super().setUpClass()

        test_01_find_values = _Database.find_values_test
        test_02_find_values_acsending = _Database.find_values_ascending_test
        test_03_find_values_decsending = _Database.find_values_descending_test


if gnu_module:

    class _DatabaseGnu(_DatabaseOther):
        @classmethod
        def setUpClass(cls):
            cls._oda = gnu_module, gnu_module.Gnu, None
            cls._engine = _nosql
            super().setUpClass()

        test_01_find_values = _Database.find_values_test
        test_02_find_values_acsending = _Database.find_values_ascending_test
        test_03_find_values_decsending = _Database.find_values_descending_test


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
