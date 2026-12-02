# test__db_cursor.py
# Copyright 2012 Roger Marsh
# Licence: See LICENCE (BSD licence)

"""_db cursor tests."""

import unittest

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
from ..segmentsize import SegmentSize


class _DB(unittest.TestCase):
    def setUp(self):
        class _D(_db.Database):
            pass

        self._D = _D
        self.database = self._D(
            filespec.FileSpec(**{"file1": {"field1"}}),
            segment_size_bytes=None,
        )

    def tearDown(self):
        self.database.close_database()
        self.database = None
        self._D = None


class Cursor_db:
    def t01(self):
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"__init__\(\) takes from 2 to 4 positional ",
                    "arguments but 5 were given$",
                )
            ),
            _db.Cursor,
            *(None, None, None, None),
        )
        cursor = _db.Cursor(self.database.table["file1"])

        # Superclass of _db.Cursor defines close().
        # Confirm self.database.table['file1'] object has close() method.
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"close\(\) takes 1 positional argument but 2 were ",
                    "given$",
                )
            ),
            cursor.close,
            *(None,),
        )

        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"get_converted_partial\(\) takes 1 positional ",
                    "argument but 2 were given$",
                )
            ),
            cursor.get_converted_partial,
            *(None,),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"get_partial_with_wildcard\(\) takes 1 ",
                    "positional argument but 2 were given$",
                )
            ),
            cursor.get_partial_with_wildcard,
            *(None,),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"get_converted_partial_with_wildcard\(\) takes 1 ",
                    "positional argument but 2 were given$",
                )
            ),
            cursor.get_converted_partial_with_wildcard,
            *(None,),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"refresh_recordset\(\) takes from 1 to 2 ",
                    "positional arguments but 3 were given$",
                )
            ),
            cursor.refresh_recordset,
            *(None, None),
        )

    def t02___init__(self):
        cursor = _db.Cursor(self.database.table["file1"])
        self.assertEqual(cursor._transaction, None)
        self.assertEqual(cursor._current_segment, None)
        self.assertEqual(cursor.current_segment_number, None)
        self.assertEqual(cursor._current_record_number_in_segment, None)
        self.assertIsInstance(
            cursor._cursor, self.database.table["file1"].cursor().__class__
        )

    def t03_close(self):
        # Superclass of _db.Cursor defines close().
        # Confirm self.database.table['file1'] object has close() method.
        cursor = _db.Cursor(self.database.table["file1"])
        cursor.close()
        self.assertEqual(cursor._cursor, None)

    def t04_get_converted_partial(self):
        cursor = _db.Cursor(self.database.table["file1"])
        cursor._partial = ""
        self.assertEqual(cursor.get_converted_partial(), b"")

    def t05_get_partial_with_wildcard(self):
        cursor = _db.Cursor(self.database.table["file1"])
        self.assertRaisesRegex(
            _db.DatabaseError,
            "get_partial_with_wildcard not implemented$",
            cursor.get_partial_with_wildcard,
        )

    def t06_get_converted_partial_with_wildcard(self):
        cursor = _db.Cursor(self.database.table["file1"])
        self.assertRaisesRegex(
            AttributeError,
            "'NoneType' object has no attribute 'encode'$",
            cursor.get_converted_partial_with_wildcard,
        )
        cursor._partial = "part"
        self.assertEqual(cursor.get_converted_partial_with_wildcard(), b"part")

    def t07_refresh_recordset(self):
        cursor = _db.Cursor(self.database.table["file1"])
        self.assertEqual(cursor.refresh_recordset(), None)


class Cursor_primary:
    def setup_detail(self):
        self.cursor = _db.CursorPrimary(
            self.database.table["file1"],
            ebm=self.database.ebm_control["file1"].ebm_table,
            engine=self.get_connection_class(),
        )

    def t01(self):
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"__init__\(\) takes from 2 to 4 positional ",
                    "arguments but 5 were given$",
                )
            ),
            _db.CursorPrimary,
            *(None, None, None, None),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"count_records\(\) takes 1 positional argument ",
                    "but 2 were given$",
                )
            ),
            self.cursor.count_records,
            *(None,),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"first\(\) takes 1 positional argument ",
                    "but 2 were given$",
                )
            ),
            self.cursor.first,
            *(None,),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"get_position_of_record\(\) takes from 1 to 2 ",
                    "positional arguments but 3 were given$",
                )
            ),
            self.cursor.get_position_of_record,
            *(None, None),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"get_record_at_position\(\) takes from 1 to 2 ",
                    "positional arguments but 3 were given$",
                )
            ),
            self.cursor.get_record_at_position,
            *(None, None),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"last\(\) takes 1 positional argument ",
                    "but 2 were given$",
                )
            ),
            self.cursor.last,
            *(None,),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"nearest\(\) missing 1 required ",
                    "positional argument: 'key'$",
                )
            ),
            self.cursor.nearest,
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"next\(\) takes 1 positional argument ",
                    "but 2 were given$",
                )
            ),
            self.cursor.next,
            *(None,),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"prev\(\) takes 1 positional argument ",
                    "but 2 were given$",
                )
            ),
            self.cursor.prev,
            *(None,),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"setat\(\) missing 1 required ",
                    "positional argument: 'record'$",
                )
            ),
            self.cursor.setat,
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"refresh_recordset\(\) takes from 1 to 2 ",
                    "positional arguments but 3 were given$",
                )
            ),
            self.cursor.refresh_recordset,
            *(None, None),
        )

    def t02___init__(self):
        self.assertEqual(self.cursor._ebm.__class__.__name__, "DB")

    def t04_count_records(self):
        self.assertEqual(self.cursor.count_records(), 0)

    def t05_first(self):
        self.assertEqual(self.cursor.first(), None)

    def t06_get_position_of_record_01(self):
        self.assertEqual(self.cursor.get_position_of_record(), 0)

    def t06_get_position_of_record_02(self):
        self.assertEqual(self.cursor.get_position_of_record((5, None)), 0)

    def t06_get_position_of_record_03(self):
        self.create_ebm()
        self.create_ebm_extra(2)
        # Records 304 and 317, in segment 3, have bits set.
        self.create_ebm_extra(
            3,
            b"".join(
                (
                    b"\x00\x00\x00\x00\x00\x00\x80\x04",
                    b"\x00\x00\x00\x00\x00\x00\x00\x00",
                )
            ),
        )
        self.assertEqual(self.cursor.get_position_of_record((304, None)), 256)
        self.assertEqual(self.cursor.get_position_of_record((310, None)), 257)
        self.assertEqual(self.cursor.get_position_of_record((317, None)), 257)
        self.assertEqual(self.cursor.get_position_of_record((319, None)), 258)
        self.assertEqual(self.cursor.get_position_of_record((320, None)), 258)

    def t08_get_record_at_position_01(self):
        self.assertEqual(self.cursor.get_record_at_position(), None)

    def t08_get_record_at_position_02(self):
        self.assertEqual(self.cursor.get_record_at_position(-1), None)

    def t08_get_record_at_position_03(self):
        self.assertEqual(self.cursor.get_record_at_position(0), None)

    def t08_get_record_at_position_04(self):
        # Records 1 to 255, 299, 304 and 317, in segment 3, exist.
        self.create_ebm()
        self.create_ebm_extra(2)
        self.create_ebm_extra(
            3,
            b"".join(
                (
                    b"\x00\x00\x00\x00\x00\x10\x80\x04",
                    b"\x00\x00\x00\x00\x00\x00\x00\x00",
                )
            ),
        )
        for start, stop in ((1, 256), (299, 300), (304, 305), (317, 318)):
            for record_number in range(start, stop):
                self.create_record(record_number)
        for position, answer in (
            (260, None),
            (259, None),
            (257, (317, str(317))),
            (256, (304, str(304))),
            (255, (299, str(299))),
            (254, (255, str(255))),
            (253, (254, str(254))),
            (127, (128, str(128))),
            (126, (127, str(127))),
            (125, (126, str(126))),
            (0, (1, str(1))),
        ):
            with self.subTest(position=position, answer=answer):
                self.assertEqual(
                    self.cursor.get_record_at_position(position), answer
                )

    def t08_get_record_at_position_05(self):
        # Records 1 to 255, 299, 304 and 317, in segment 3, exist.
        self.create_ebm()
        self.create_ebm_extra(2)
        self.create_ebm_extra(
            3,
            b"".join(
                (
                    b"\x00\x00\x00\x00\x00\x10\x80\x04",
                    b"\x00\x00\x00\x00\x00\x00\x00\x00",
                )
            ),
        )
        for start, stop in ((1, 256), (299, 300), (304, 305), (317, 318)):
            for record_number in range(start, stop):
                self.create_record(record_number)
        for position, answer in (
            (-260, None),
            (-259, None),
            (-258, (1, str(1))),
            (-257, (2, str(2))),
            (-256, (3, str(3))),
            (-1, (317, str(317))),
        ):
            with self.subTest(position=position, answer=answer):
                self.assertEqual(
                    self.cursor.get_record_at_position(position), answer
                )

    def t11_last(self):
        self.assertEqual(self.cursor.last(), None)

    def t12_nearest(self):
        self.assertEqual(self.cursor.nearest(12), None)

    def t13_next(self):
        self.assertEqual(self.cursor.next(), None)

    def t14_prev(self):
        self.assertEqual(self.cursor.prev(), None)

    def t15_setat(self):
        self.assertEqual(self.cursor.setat((10, None)), None)

    def t16_refresh_recordset(self):
        self.cursor.refresh_recordset()

    def create_ebm(self, bmb=None):
        if bmb is None:
            bmb = b"\x7f" + b"\xff" * (SegmentSize.db_segment_size_bytes - 1)
        self.database.ebm_control["file1"].ebm_table.put(1, bmb)

    def create_ebm_extra(self, segment, bmb=None):
        if bmb is None:
            bmb = b"\xff" + b"\xff" * (SegmentSize.db_segment_size_bytes - 1)
        self.database.ebm_control["file1"].ebm_table.put(segment, bmb)

    def create_record(self, record_number):
        self.database.table["file1"].put(
            record_number, str(record_number).encode()
        )


class Cursor_secondary:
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
        for s in segments:
            self.segments[self.database.segment_table["file1"].append(s)] = s
        self.database.start_transaction()
        cursor = self.database.table["file1_field1"].cursor(
            txn=self.database.dbtxn
        )
        try:
            for e, k in enumerate(keys):
                self.keyvalues[k] = e + 1
                cursor.put(
                    k.encode(),
                    b"".join(
                        (
                            b"\x00\x00\x00\x00",
                            int(24 if e else 31).to_bytes(2, byteorder="big"),
                            self.keyvalues[k].to_bytes(4, byteorder="big"),
                        )
                    ),
                    self.get_connection_class().DB_KEYLAST,
                )
            cursor.put(
                "ba_o".encode(),
                b"".join(
                    (
                        b"\x00\x00\x00\x01",
                        int(2).to_bytes(2, byteorder="big"),
                        int(8).to_bytes(4, byteorder="big"),
                    )
                ),
                self.get_connection_class().DB_KEYLAST,
            )
            self.keyvalues["twy"] = 9
            cursor.put(
                "twy".encode(),  # 'cep'
                b"".join(
                    (
                        b"\x00\x00\x00\x01",
                        int(3).to_bytes(2, byteorder="big"),
                        int(9).to_bytes(4, byteorder="big"),
                    )
                ),
                self.get_connection_class().DB_KEYLAST,
            )
            cursor.put(
                "ba_o".encode(),
                b"".join(
                    (
                        b"\x00\x00\x00\x02",
                        int(50).to_bytes(2, byteorder="big"),
                    )
                ),
                self.get_connection_class().DB_KEYLAST,
            )
            cursor.put(
                "cep".encode(),
                b"".join(
                    (
                        b"\x00\x00\x00\x02",
                        int(100).to_bytes(2, byteorder="big"),
                    )
                ),
                self.get_connection_class().DB_KEYLAST,
            )
        finally:
            cursor.close()
        self.cursor = _db.CursorSecondary(
            self.database.table["file1_field1"],
            segment=self.database.segment_table["file1"],
            transaction=self.database.dbtxn,
        )

    def t01(self):
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"__init__\(\) takes from 2 to 3 positional ",
                    "arguments but 4 were given$",
                )
            ),
            _db.CursorSecondary,
            *(None, None, None),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"count_records\(\) takes 1 positional argument ",
                    "but 2 were given$",
                )
            ),
            self.cursor.count_records,
            *(None,),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"first\(\) takes 1 positional argument ",
                    "but 2 were given$",
                )
            ),
            self.cursor.first,
            *(None,),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"get_position_of_record\(\) takes from 1 to 2 ",
                    "positional arguments but 3 were given$",
                )
            ),
            self.cursor.get_position_of_record,
            *(None, None),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"get_record_at_position\(\) takes from 1 to 2 ",
                    "positional arguments but 3 were given$",
                )
            ),
            self.cursor.get_record_at_position,
            *(None, None),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"last\(\) takes 1 positional argument ",
                    "but 2 were given$",
                )
            ),
            self.cursor.last,
            *(None,),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"nearest\(\) missing 1 required ",
                    "positional argument: 'key'$",
                )
            ),
            self.cursor.nearest,
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"next\(\) takes 1 positional argument ",
                    "but 2 were given$",
                )
            ),
            self.cursor.next,
            *(None,),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"prev\(\) takes 1 positional argument ",
                    "but 2 were given$",
                )
            ),
            self.cursor.prev,
            *(None,),
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"setat\(\) missing 1 required ",
                    "positional argument: 'record'$",
                )
            ),
            self.cursor.setat,
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"set_partial_key\(\) missing 1 required ",
                    "positional argument: 'partial'$",
                )
            ),
            self.cursor.set_partial_key,
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"_get_segment\(\) missing 3 required ",
                    "positional arguments: 'key', 'segment_number', ",
                    "and 'reference'$",
                )
            ),
            self.cursor._get_segment,
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"set_current_segment\(\) missing 2 required ",
                    "positional arguments: 'key' and 'reference'$",
                )
            ),
            self.cursor.set_current_segment,
        )
        self.assertRaisesRegex(
            TypeError,
            "".join(
                (
                    r"refresh_recordset\(\) takes from 1 to 2 ",
                    "positional arguments but 3 were given$",
                )
            ),
            self.cursor.refresh_recordset,
            *(None, None),
        )

    def t02___init__(self):
        self.assertEqual(self.cursor._segment.__class__.__name__, "DB")

    def t05_count_records_01(self):
        s = self.cursor.count_records()
        self.assertEqual(s, 182)

    def t06_count_records_02(self):
        self.cursor._partial = "b"
        s = self.cursor.count_records()
        self.assertEqual(s, 51)

    def t07_first_01(self):
        self.cursor._partial = False
        s = self.cursor.first()
        self.assertEqual(s, None)

    def t08_first_02(self):
        s = self.cursor.first()
        self.assertEqual(s, ("a_o", 1))

    def t09_first_03(self):
        self.cursor._partial = "b"
        s = self.cursor.first()
        self.assertEqual(s, ("ba_o", 40))

    def t10_first_04(self):
        self.cursor._partial = "A"
        s = self.cursor.first()
        self.assertEqual(s, None)

    def t11_get_position_of_record_01(self):
        s = self.cursor.get_position_of_record()
        self.assertEqual(s, 0)

    # Tests 12, 13, and 14, drive method through all record paths in the
    # loop on 'cursor.execute(...)' between them.  Tried arguments till
    # set that did so was found.

    def t12_get_position_of_record_02(self):
        s = self.cursor.get_position_of_record(("ba_o", 300))
        self.assertEqual(s, 81)

    def t13_get_position_of_record_03(self):
        self.cursor._partial = "b"
        s = self.cursor.get_position_of_record(("bb_o", 20))
        self.assertEqual(s, 28)

    def t14_get_position_of_record_04(self):
        s = self.cursor.get_position_of_record(("cep", 150))
        self.assertEqual(s, 154)

    def t30_last_01(self):
        self.cursor._partial = False
        s = self.cursor.last()
        self.assertEqual(s, None)

    def t31_last_02(self):
        s = self.cursor.last()
        self.assertEqual(s, ("twy", 196))  # ('deq', 127))

    def t32_last_03(self):
        ae = self.assertEqual
        last = self.cursor.last
        self.cursor._partial = "c"
        ae(last(), ("cep", 356))
        self.cursor._partial = "d"
        ae(last(), ("deq", 127))
        self.cursor._partial = "b"
        ae(last(), ("bb_o", 79))

    def t33_last_04(self):
        self.cursor._partial = "A"
        s = self.cursor.last()
        self.assertEqual(s, None)

    def t34_nearest_01(self):
        self.assertEqual(self.cursor.nearest(b"d"), ("deq", 104))

    def t35_nearest_02(self):
        self.cursor._partial = False
        self.assertEqual(self.cursor.nearest(b"d"), None)

    def t36_nearest_03(self):
        self.cursor._partial = "b"
        self.assertEqual(self.cursor.nearest(b"bb"), ("bb_o", 56))

    def t37_nearest_04(self):
        self.assertEqual(self.cursor.nearest(b"z"), None)

    def t38_next_01(self):
        ae = self.assertEqual
        next_ = self.cursor.next
        for i in range(1, 32):
            ae(next_(), ("a_o", i))
        for i in range(24, 48):
            ae(next_(), ("aa_o", i))
        for i in range(40, 64):
            ae(next_(), ("ba_o", i))
        for i in range(192, 194):
            ae(next_(), ("ba_o", i))
        ae(next_(), ("ba_o", 306))
        for i in range(56, 80):
            ae(next_(), ("bb_o", i))
        for i in range(
            72,
            96,
        ):
            ae(next_(), ("c_o", i))
        for i in range(88, 112):
            ae(next_(), ("cep", i))
        ae(next_(), ("cep", 356))
        for i in range(104, 128):
            ae(next_(), ("deq", i))
        for i in range(194, 197):
            ae(next_(), ("twy", i))
        ae(next_(), None)

    def t39_next_02(self):
        self.cursor._partial = False
        self.assertEqual(self.cursor.next(), None)

    def t40_next_03(self):
        ae = self.assertEqual
        next_ = self.cursor.next
        ae(next_(), ("a_o", 1))
        self.cursor._partial = False
        ae(next_(), None)
        self.cursor._partial = None
        ae(next_(), ("a_o", 2))
        self.assertNotEqual(self.cursor._current_segment, None)
        self.assertNotEqual(self.cursor.current_segment_number, None)
        self.cursor._partial = "bb"
        self.cursor._current_segment = None
        self.cursor.current_segment_number = None
        ae(next_(), ("bb_o", 56))

    def t41_next_04(self):
        ae = self.assertEqual
        next_ = self.cursor.next
        ae(self.cursor._current_segment, None)
        ae(self.cursor.current_segment_number, None)
        self.cursor._partial = "c"
        for i in range(72, 96):
            ae(next_(), ("c_o", i))
        for i in range(88, 112):
            ae(next_(), ("cep", i))
        ae(next_(), ("cep", 356))
        self.assertNotEqual(self.cursor._current_segment, None)
        self.assertNotEqual(self.cursor.current_segment_number, None)
        self.cursor._partial = "d"
        self.cursor._current_segment = None
        self.cursor.current_segment_number = None
        for i in range(104, 128):
            ae(next_(), ("deq", i))
        ae(next_(), None)
        self.cursor._partial = "b"
        self.cursor._current_segment = None
        self.cursor.current_segment_number = None
        ae(next_(), ("ba_o", 40))

    def t44_prev_01(self):
        ae = self.assertEqual
        prev = self.cursor.prev
        for i in range(196, 193, -1):
            ae(prev(), ("twy", i))
        for i in range(127, 103, -1):
            ae(prev(), ("deq", i))
        ae(prev(), ("cep", 356))
        for i in range(111, 87, -1):
            ae(prev(), ("cep", i))
        for i in range(95, 71, -1):
            ae(prev(), ("c_o", i))
        for i in range(79, 55, -1):
            ae(prev(), ("bb_o", i))
        ae(prev(), ("ba_o", 306))
        for i in range(193, 191, -1):
            ae(prev(), ("ba_o", i))
        for i in range(63, 39, -1):
            ae(prev(), ("ba_o", i))
        for i in range(47, 23, -1):
            ae(prev(), ("aa_o", i))
        for i in range(31, 0, -1):
            ae(prev(), ("a_o", i))
        ae(prev(), None)

    def t45_prev_02(self):
        self.cursor._partial = False
        self.assertEqual(self.cursor.prev(), None)

    def t46_prev_05(self):
        ae = self.assertEqual
        prev = self.cursor.prev
        ae(prev(), ("twy", 196))
        self.cursor._partial = False
        ae(prev(), None)
        self.cursor._partial = None
        ae(prev(), ("twy", 195))
        self.assertNotEqual(self.cursor._current_segment, None)
        self.assertNotEqual(self.cursor.current_segment_number, None)
        self.cursor._partial = "a"
        self.cursor._current_segment = None
        self.cursor.current_segment_number = None
        ae(prev(), ("aa_o", 47))

    def t47_prev_06(self):
        ae = self.assertEqual
        prev = self.cursor.prev
        ae(self.cursor._current_segment, None)
        ae(self.cursor.current_segment_number, None)
        self.cursor._partial = "c"
        ae(prev(), ("cep", 356))
        for i in range(111, 87, -1):
            ae(prev(), ("cep", i))
        for i in range(95, 71, -1):
            ae(prev(), ("c_o", i))
        self.assertNotEqual(self.cursor._current_segment, None)
        self.assertNotEqual(self.cursor.current_segment_number, None)
        self.cursor._partial = "d"
        self.cursor._current_segment = None
        self.cursor.current_segment_number = None
        for i in range(127, 103, -1):
            ae(prev(), ("deq", i))
        ae(prev(), None)
        self.cursor._partial = "b"
        self.cursor._current_segment = None
        self.cursor.current_segment_number = None
        ae(prev(), ("bb_o", 79))

    def t48_setat_01(self):
        self.cursor._partial = False
        s = self.cursor.setat(("cep", 100))
        self.assertEqual(s, None)

    def t49_setat_02(self):
        self.cursor._partial = "a"
        s = self.cursor.setat(("cep", 100))
        self.assertEqual(s, None)

    def t50_setat_03(self):
        self.cursor._partial = "c"
        s = self.cursor.setat(("cep", 100))
        self.assertEqual(s, ("cep", 100))

    def t51_setat_04(self):
        s = self.cursor.setat(("cep", 100))
        self.assertEqual(s, ("cep", 100))

    def t52_setat_05(self):
        s = self.cursor.setat(("cep", 500))
        self.assertEqual(s, None)

    def t53_setat_06(self):
        s = self.cursor.setat(("cep", 50))
        self.assertEqual(s, None)

    def t54_set_partial_key(self):
        self.cursor.set_partial_key("ce")
        self.assertEqual(self.cursor._partial, "ce")

    def t55__get_segment_01(self):
        s = self.cursor._get_segment(
            "cep",
            2,
            b"".join(
                (
                    int(2).to_bytes(4, byteorder="big"),
                    int(100).to_bytes(2, byteorder="big"),
                )
            ),
        )
        self.assertIsInstance(s, recordset.RecordsetSegmentInt)

    def t56__get_segment_02(self):
        self.assertEqual(self.cursor.current_segment_number, None)
        s = self.cursor._get_segment(
            "aa_o",
            0,
            b"".join(
                (
                    int(0).to_bytes(4, byteorder="big"),
                    int(24).to_bytes(2, byteorder="big"),
                    int(2).to_bytes(4, byteorder="big"),
                )
            ),
        )
        self.assertIsInstance(s, recordset.RecordsetSegmentBitarray)

    def t57__get_segment_03(self):
        self.assertEqual(self.cursor.current_segment_number, None)
        s = self.cursor._get_segment(
            "cep",
            1,
            b"".join(
                (
                    int(1).to_bytes(4, byteorder="big"),
                    int(3).to_bytes(2, byteorder="big"),
                    int(9).to_bytes(4, byteorder="big"),
                )
            ),
        )
        self.assertIsInstance(s, recordset.RecordsetSegmentList)
        self.assertEqual(self.cursor.current_segment_number, None)
        self.cursor._current_segment = s
        self.cursor.current_segment_number = 1
        t = self.cursor._get_segment(
            "cep",
            1,
            b"".join(
                (
                    int(1).to_bytes(4, byteorder="big"),
                    int(3).to_bytes(2, byteorder="big"),
                    int(9).to_bytes(4, byteorder="big"),
                )
            ),
        )
        self.assertIs(s, t)

    def t58_set_current_segment(self):
        s = self.cursor.set_current_segment(
            "cep",
            b"".join(
                (
                    int(2).to_bytes(4, byteorder="big"),
                    int(100).to_bytes(2, byteorder="big"),
                )
            ),
        )
        self.assertIsInstance(s, recordset.RecordsetSegmentInt)
        self.assertIs(s, self.cursor._current_segment)
        self.assertEqual(self.cursor.current_segment_number, 2)

    def t59_refresh_recordset(self):
        self.cursor.refresh_recordset()


class Cursor_secondary__get_record_at_position:
    def setup_detail(self):
        segments = (
            b"".join(
                (
                    b"\x7f\xff\xff\xff\x00\x00\x00\x00",
                    b"\x00\x00\x00\x00\x00\x00\x00\x00",
                )
            ),
            b"\x00\x42\x00\x43\x00\x44",
            b"".join(
                (
                    b"\x00\x00\x00\xff\xff\xff\x00\x00",
                    b"\x00\x00\x00\x00\x00\x00\x00\x00",
                )
            ),
        )
        self.segments = {}
        key = "a_o"
        for s in segments:
            self.segments[self.database.segment_table["file1"].append(s)] = s
        self.database.start_transaction()
        cursor = self.database.table["file1_field1"].cursor(
            txn=self.database.dbtxn
        )
        try:
            cursor.put(
                key.encode(),
                b"".join(
                    (
                        b"\x00\x00\x00\x00",
                        int(31).to_bytes(2, byteorder="big"),
                        int(0 + 1).to_bytes(4, byteorder="big"),
                    )
                ),
                self.get_connection_class().DB_KEYLAST,
            )
            cursor.put(
                key.encode(),
                b"".join(
                    (
                        b"\x00\x00\x00\x01",
                        int(3).to_bytes(2, byteorder="big"),
                        int(1 + 1).to_bytes(4, byteorder="big"),
                    )
                ),
                self.get_connection_class().DB_KEYLAST,
            )
            cursor.put(
                key.encode(),
                b"".join(
                    (
                        b"\x00\x00\x00\x02",
                        int(24).to_bytes(2, byteorder="big"),
                        int(2 + 1).to_bytes(4, byteorder="big"),
                    )
                ),
                self.get_connection_class().DB_KEYLAST,
            )
            cursor.put(
                key.encode(),
                b"".join(
                    (
                        b"\x00\x00\x00\x03",
                        int(50).to_bytes(2, byteorder="big"),
                    )
                ),
                self.get_connection_class().DB_KEYLAST,
            )
        finally:
            cursor.close()
        self.cursor = _db.CursorSecondary(
            self.database.table["file1_field1"],
            segment=self.database.segment_table["file1"],
            transaction=self.database.dbtxn,
        )

    def t20_get_record_at_position_06(self):
        ae = self.assertEqual
        grat = self.cursor.get_record_at_position
        for i in range(31):
            ae(grat(i), ("a_o", i + 1))
        for i in range(31, 34):
            ae(grat(i), ("a_o", i + 163))
        for i in range(34, 58):
            ae(grat(i), ("a_o", i + 246))
        ae(grat(58), ("a_o", 434))
        ae(grat(59), None)
        ae(grat(-1), ("a_o", 434))
        for i in range(-2, -26, -1):
            ae(grat(i), ("a_o", i + 305))
        for i in range(-26, -29, -1):
            ae(grat(i), ("a_o", i + 222))
        for i in range(-29, -60, -1):
            ae(grat(i), ("a_o", i + 60))
        ae(grat(-60), None)


if berkeleydb:

    class _DBBerkeleydb(_DB):
        def setUp(self):
            super().setUp()
            self.database.open_database(self.get_connection_class())

        def get_connection_class(self):
            return berkeleydb.db

    class Cursor_dbBerkeleydb(_DBBerkeleydb):
        test_01 = Cursor_db.t01
        test_02 = Cursor_db.t02___init__
        test_03 = Cursor_db.t03_close
        test_04 = Cursor_db.t04_get_converted_partial
        test_05 = Cursor_db.t05_get_partial_with_wildcard
        test_06 = Cursor_db.t06_get_converted_partial_with_wildcard
        test_07 = Cursor_db.t07_refresh_recordset

    class Cursor_primaryBerkeleydb(_DBBerkeleydb):
        def setUp(self):
            super().setUp()
            Cursor_primary.setup_detail(self)

        def tearDown(self):
            self.cursor.close()
            super().tearDown()

        test_01 = Cursor_primary.t01
        test_02 = Cursor_primary.t02___init__
        test_04 = Cursor_primary.t04_count_records
        test_05 = Cursor_primary.t05_first
        test_06_01 = Cursor_primary.t06_get_position_of_record_01
        test_06_02 = Cursor_primary.t06_get_position_of_record_02
        test_06_03 = Cursor_primary.t06_get_position_of_record_03
        test_08_01 = Cursor_primary.t08_get_record_at_position_01
        test_08_02 = Cursor_primary.t08_get_record_at_position_02
        test_08_03 = Cursor_primary.t08_get_record_at_position_03
        test_08_04 = Cursor_primary.t08_get_record_at_position_04
        test_08_05 = Cursor_primary.t08_get_record_at_position_05
        test_11 = Cursor_primary.t11_last
        test_12 = Cursor_primary.t12_nearest
        test_13 = Cursor_primary.t13_next
        test_14 = Cursor_primary.t14_prev
        test_15 = Cursor_primary.t15_setat
        test_16 = Cursor_primary.t16_refresh_recordset
        create_ebm = Cursor_primary.create_ebm
        create_ebm_extra = Cursor_primary.create_ebm_extra
        create_record = Cursor_primary.create_record

    class Cursor_secondaryBerkeleydb(_DBBerkeleydb):
        def setUp(self):
            super().setUp()
            Cursor_secondary.setup_detail(self)

        def tearDown(self):
            self.cursor.close()
            self.database.commit()
            super().tearDown()

        test_01 = Cursor_secondary.t01
        test_02 = Cursor_secondary.t02___init__
        test_05 = Cursor_secondary.t05_count_records_01
        test_06 = Cursor_secondary.t06_count_records_02
        test_07 = Cursor_secondary.t07_first_01
        test_08 = Cursor_secondary.t08_first_02
        test_09 = Cursor_secondary.t09_first_03
        test_10 = Cursor_secondary.t10_first_04
        test_11 = Cursor_secondary.t11_get_position_of_record_01
        test_12 = Cursor_secondary.t12_get_position_of_record_02
        test_13 = Cursor_secondary.t13_get_position_of_record_03
        test_14 = Cursor_secondary.t14_get_position_of_record_04
        test_30 = Cursor_secondary.t30_last_01
        test_31 = Cursor_secondary.t31_last_02
        test_32 = Cursor_secondary.t32_last_03
        test_33 = Cursor_secondary.t33_last_04
        test_34 = Cursor_secondary.t34_nearest_01
        test_35 = Cursor_secondary.t35_nearest_02
        test_36 = Cursor_secondary.t36_nearest_03
        test_37 = Cursor_secondary.t37_nearest_04
        test_38 = Cursor_secondary.t38_next_01
        test_39 = Cursor_secondary.t39_next_02
        test_40 = Cursor_secondary.t40_next_03
        test_41 = Cursor_secondary.t41_next_04
        test_44 = Cursor_secondary.t44_prev_01
        test_45 = Cursor_secondary.t45_prev_02
        test_46 = Cursor_secondary.t46_prev_05
        test_47 = Cursor_secondary.t47_prev_06
        test_48 = Cursor_secondary.t48_setat_01
        test_49 = Cursor_secondary.t49_setat_02
        test_50 = Cursor_secondary.t50_setat_03
        test_51 = Cursor_secondary.t51_setat_04
        test_52 = Cursor_secondary.t52_setat_05
        test_53 = Cursor_secondary.t53_setat_06
        test_54 = Cursor_secondary.t54_set_partial_key
        test_55 = Cursor_secondary.t55__get_segment_01
        test_56 = Cursor_secondary.t56__get_segment_02
        test_57 = Cursor_secondary.t57__get_segment_03
        test_58 = Cursor_secondary.t58_set_current_segment
        test_59 = Cursor_secondary.t59_refresh_recordset

    class Cursor_secondary__get_record_at_positionBerkeleydb(_DBBerkeleydb):
        def setUp(self):
            super().setUp()
            Cursor_secondary__get_record_at_position.setup_detail(self)

        def tearDown(self):
            self.cursor.close()
            self.database.commit()
            super().tearDown()

        Csgrap = Cursor_secondary__get_record_at_position
        test_20 = Csgrap.t20_get_record_at_position_06


if bsddb3:

    class _DBBsddb3(_DB):
        def setUp(self):
            super().setUp()
            self.database.open_database(self.get_connection_class())

        def get_connection_class(self):
            return bsddb3.db

    class Cursor_dbBsddb3(_DBBsddb3):
        test_01 = Cursor_db.t01
        test_02 = Cursor_db.t02___init__
        test_03 = Cursor_db.t03_close
        test_04 = Cursor_db.t04_get_converted_partial
        test_05 = Cursor_db.t05_get_partial_with_wildcard
        test_06 = Cursor_db.t06_get_converted_partial_with_wildcard
        test_07 = Cursor_db.t07_refresh_recordset

    class Cursor_primaryBsddb3(_DBBsddb3):
        def setUp(self):
            super().setUp()
            Cursor_primary.setup_detail(self)

        def tearDown(self):
            self.cursor.close()
            super().tearDown()

        test_01 = Cursor_primary.t01
        test_02 = Cursor_primary.t02___init__
        test_04 = Cursor_primary.t04_count_records
        test_05 = Cursor_primary.t05_first
        test_06_01 = Cursor_primary.t06_get_position_of_record_01
        test_06_02 = Cursor_primary.t06_get_position_of_record_02
        test_06_03 = Cursor_primary.t06_get_position_of_record_03
        test_08_01 = Cursor_primary.t08_get_record_at_position_01
        test_08_02 = Cursor_primary.t08_get_record_at_position_02
        test_08_03 = Cursor_primary.t08_get_record_at_position_03
        test_08_04 = Cursor_primary.t08_get_record_at_position_04
        test_08_05 = Cursor_primary.t08_get_record_at_position_05
        test_11 = Cursor_primary.t11_last
        test_12 = Cursor_primary.t12_nearest
        test_13 = Cursor_primary.t13_next
        test_14 = Cursor_primary.t14_prev
        test_15 = Cursor_primary.t15_setat
        test_16 = Cursor_primary.t16_refresh_recordset
        create_ebm = Cursor_primary.create_ebm
        create_ebm_extra = Cursor_primary.create_ebm_extra
        create_record = Cursor_primary.create_record

    class Cursor_secondaryBsddb3(_DBBsddb3):
        def setUp(self):
            super().setUp()
            Cursor_secondary.setup_detail(self)

        def tearDown(self):
            self.cursor.close()
            self.database.commit()
            super().tearDown()

        test_01 = Cursor_secondary.t01
        test_02 = Cursor_secondary.t02___init__
        test_05 = Cursor_secondary.t05_count_records_01
        test_06 = Cursor_secondary.t06_count_records_02
        test_07 = Cursor_secondary.t07_first_01
        test_08 = Cursor_secondary.t08_first_02
        test_09 = Cursor_secondary.t09_first_03
        test_10 = Cursor_secondary.t10_first_04
        test_11 = Cursor_secondary.t11_get_position_of_record_01
        test_12 = Cursor_secondary.t12_get_position_of_record_02
        test_13 = Cursor_secondary.t13_get_position_of_record_03
        test_14 = Cursor_secondary.t14_get_position_of_record_04
        test_30 = Cursor_secondary.t30_last_01
        test_31 = Cursor_secondary.t31_last_02
        test_32 = Cursor_secondary.t32_last_03
        test_33 = Cursor_secondary.t33_last_04
        test_34 = Cursor_secondary.t34_nearest_01
        test_35 = Cursor_secondary.t35_nearest_02
        test_36 = Cursor_secondary.t36_nearest_03
        test_37 = Cursor_secondary.t37_nearest_04
        test_38 = Cursor_secondary.t38_next_01
        test_39 = Cursor_secondary.t39_next_02
        test_40 = Cursor_secondary.t40_next_03
        test_41 = Cursor_secondary.t41_next_04
        test_44 = Cursor_secondary.t44_prev_01
        test_45 = Cursor_secondary.t45_prev_02
        test_46 = Cursor_secondary.t46_prev_05
        test_47 = Cursor_secondary.t47_prev_06
        test_48 = Cursor_secondary.t48_setat_01
        test_49 = Cursor_secondary.t49_setat_02
        test_50 = Cursor_secondary.t50_setat_03
        test_51 = Cursor_secondary.t51_setat_04
        test_52 = Cursor_secondary.t52_setat_05
        test_53 = Cursor_secondary.t53_setat_06
        test_54 = Cursor_secondary.t54_set_partial_key
        test_55 = Cursor_secondary.t55__get_segment_01
        test_56 = Cursor_secondary.t56__get_segment_02
        test_57 = Cursor_secondary.t57__get_segment_03
        test_58 = Cursor_secondary.t58_set_current_segment
        test_59 = Cursor_secondary.t59_refresh_recordset

    class Cursor_secondary__get_record_at_positionBsddb3(_DBBsddb3):
        def setUp(self):
            super().setUp()
            Cursor_secondary__get_record_at_position.setup_detail(self)

        def tearDown(self):
            self.cursor.close()
            self.database.commit()
            super().tearDown()

        Csgrap = Cursor_secondary__get_record_at_position
        test_20 = Csgrap.t20_get_record_at_position_06


if __name__ == "__main__":
    runner = unittest.TextTestRunner
    loader = unittest.defaultTestLoader.loadTestsFromTestCase
    if berkeleydb:
        runner().run(loader(Cursor_dbBerkeleydb))
        runner().run(loader(Cursor_primaryBerkeleydb))
        runner().run(loader(Cursor_secondaryBerkeleydb))
        runner().run(
            loader(Cursor_secondary__get_record_at_positionBerkeleydb)
        )
    if bsddb3:
        runner().run(loader(Cursor_dbBsddb3))
        runner().run(loader(Cursor_primaryBsddb3))
        runner().run(loader(Cursor_secondaryBsddb3))
        runner().run(loader(Cursor_secondary__get_record_at_positionBsddb3))
