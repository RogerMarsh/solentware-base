# _dpt.py
# Copyright 2019 Roger Marsh
# Licence: See LICENCE (BSD licence)

"""Access a DPT database with the dpt_dbms module.

The database will have been created from the application's customization
of the filespec.FileSpec class.

"""

import os
from ast import literal_eval
import re

from dpt_dbms import dptapi

from . import _database
from . import filespec
from . import cursor
from .constants import (
    SECONDARY,
    TABLE_B_SIZE,
    DPT_SYS_FOLDER,
    FILEDESC,
    DEFAULT_RECORDS,
    BSIZE,
    BRECPPG,
    BTOD_FACTOR,
    BTOD_CONSTANT,
    DSIZE,
    SAFE_DPT_FIELD_LENGTH,
    FILEATTS,
    PRIMARY_FIELDATTS,
    SECONDARY_FIELDATTS,
    DPT_FIELDATTS,
    ONM,
    ORD,
    BRESERVE,
    BREUSE,
    DRESERVE,
    DPGSRES,
    FILEORG,
    FLT,
    INV,
    UAE,
    SPT,
    DPT_PATTERN_CHARS,
    PRIMARY,
    FIELDS,
    DEFAULT_INCREASE_FACTOR,
    DDNAME,
    FILE,
    RRN,
    CONTROL_FILE,
    SPECIFICATION_KEY,
    APPLICATION_CONTROL_KEY,
)

from .segmentsize import SegmentSize

FILE_PARAMETER_LIST = (
    "BHIGHPG",
    "BSIZE",
    "DPGSRES",
    "DPGSUSED",
    "DRESERVE",
    "DSIZE",
    "FIFLAGS",
)
CONTROL_FIELD_DEF = "control"
SegmentSize.db_segment_size_bytes = TABLE_B_SIZE


class DatabaseError(_database.DatabaseError):
    """Raise when an exceptional case is encountered in Database class."""


class Database(_database.Database):
    """Access a DPT database with transactions enabled by default.

    Direct use of this class is not intended: rather use the Database
    class in the dpt_database or dptdu_database modules which customize
    this class.

    Class attribute segment_size_bytes is set to the value used within
    the DPT database engine.  There is no set_segment_size() method.

    Property file_per_database returns True because each 'key:value' set,
    and the associated inverted list indicies, is held in a separate file.

    """

    MAXRECNO_STR_FOR_PARMS = "".join(("MAXRECNO=", str(2**31 - 1), " "))

    # Default value: subclasses should override if necessary.
    # See dpt-dbms docs/m204xref.html#LOADXXXX for various LOAD parameter
    # descriptions.
    LOADMMFH_STR_FOR_PARMS = "".join(("LOADMMFH=", str(256), " "))

    _file_per_database = True

    # Map control file bytestring keys to record number in APPCNTRL file.
    _app_control_key_map = {
        SPECIFICATION_KEY: 0,
        APPLICATION_CONTROL_KEY: 1,
    }

    segment_size_bytes = SegmentSize.db_segment_size_bytes

    # Not used by _dpt: segment size follows page size defined by DPT.
    # Present to be compatible with _db and _sqlite modules, where segment size
    # is independent from the page size defined by Berkeley DB or SQLite3.  For
    # these database engines a segment size is assumed when opening existing
    # databases: this exception says 'try again with the segment size extracted
    # from the relevant control record on the database'.  Mostly this will be
    # done without user intervention.
    class SegmentSizeError(Exception):
        """Raise when segment size in database is not in specification.

        Not used by _dpt because the DPT database engine defines it's own
        segment size.  SegmentSizeError is defined for compatibility with
        sibling modules for other database engines which do not use the
        idea of segment size.

        """

    def __init__(
        self,
        specification,
        folder=None,
        sysfolder=None,
        sysprint=None,
        parms=None,
        msgctl=None,
        audit=None,
        username=None,
        use_specification_items=None,
        **soak,
    ):
        """Create definition of database in folder from specification."""
        del soak
        if folder is None:
            raise DatabaseError(
                "A directory must be given: DPT does not do memory databases"
            )
        try:
            path = os.path.abspath(folder)
        except Exception as exc:
            msg = " ".join(
                ["Database folder name", str(folder), "is not valid"]
            )
            raise DatabaseError(msg) from exc
        if not isinstance(specification, filespec.FileSpec):
            specification = filespec.FileSpec(
                use_specification_items=use_specification_items,
                **specification,
            )
        self._use_specification_items = use_specification_items

        # Copy the FileSpec workaround from chesstab commit 94104994...
        # dated Fri 23 Jun 2023 to allow Fast Load (which currently
        # forces all field names to upper case).
        for file in specification.values():
            file[PRIMARY] = file[PRIMARY].upper()
            file[SECONDARY] = {
                key: key.upper() if value is None else value.upper()
                for key, value in file[SECONDARY].items()
            }
            file[FIELDS] = {
                key.upper(): value for key, value in file[FIELDS].items()
            }

        self._validate_segment_size_bytes(self.segment_size_bytes)
        self.home_directory = path
        self.database_file = None
        self.specification = specification
        self.dbenv = None
        self.table = {}
        self.dbtxn = None
        self.index = {}

        # APISequentialFileServices object
        self.sfserv = None

        # The database system parameters. DPT assumes reasonable defaults
        # for any values sought in arguments.
        if sysfolder is None:
            sysfolder = os.path.join(self.home_directory, DPT_SYS_FOLDER)
        if sysprint is None:
            sysprint = "CONSOLE"
        if parms is None:
            parms = os.path.join(sysfolder, "parms.ini")
        if msgctl is None:
            msgctl = os.path.join(sysfolder, "msgctl.ini")
        if audit is None:
            audit = os.path.join(sysfolder, "audit.txt")
        if username is None:
            username = "dptapi"
        self.sysfolder = sysfolder
        self.sysprint = sysprint
        self.parms = parms
        self.msgctl = msgctl
        self.audit = audit
        self.username = username

    def __del__(self):
        """Close files and destroy dptapi.APIDatabaseServices object."""
        if self.dbenv is None:
            return
        self.close_database()

    def _validate_segment_size_bytes(self, segment_size_bytes):
        if not isinstance(segment_size_bytes, int):
            raise DatabaseError("Database segment size must be an int")
        if not segment_size_bytes > 0:
            raise DatabaseError("Database segment size must be more than 0")

    def start_transaction(self):
        """Start a transaction.

        Do nothing, DPT transactions are started implicitly.

        """

    def backout(self):
        """Backout tranaction."""
        if self.dbenv:
            if self.dbenv.UpdateIsInProgress():
                self.dbenv.Backout()

    def commit(self):
        """Commit tranaction."""
        if self.dbenv:
            if self.dbenv.UpdateIsInProgress():
                self.dbenv.Commit()

    def open_database(self, files=None):
        """Open DPT database.  Just files named in files or all by default."""
        for specification in self.specification.values():
            filedesc = specification[FILEDESC]
            if filedesc[BSIZE] is None:
                records = specification[DEFAULT_RECORDS]
                bsize = int(round(records / filedesc[BRECPPG]))
                if bsize * filedesc[BRECPPG] < records:
                    bsize += 1
                filedesc[BSIZE] = bsize
            if filedesc[DSIZE] is None:
                dsize = int(
                    round(filedesc[BSIZE] * specification[BTOD_FACTOR])
                    + specification[BTOD_CONSTANT]
                )
                filedesc[DSIZE] = dsize
        try:
            os.mkdir(self.home_directory)
        except FileExistsError:
            if not os.path.isdir(self.home_directory):
                raise
        try:
            os.makedirs(self.sysfolder, exist_ok=True)
        except FileExistsError:
            if not os.path.isdir(self.sysfolder):
                raise
        self.create_default_parms()

        # Create #SEQTEMP and checkpoint.ckp in self.sysfolder.
        if self.dbenv is None:
            cwd = os.getcwd()
            os.chdir(self.sysfolder)
            self.dbenv = dptapi.APIDatabaseServices(
                self.sysprint,
                self.username,
                self.parms,
                self.msgctl,
                self.audit,
            )
            os.chdir(cwd)

        control_specification = filespec.FileSpec(
            **{
                "application": {
                    DDNAME: "APPCNTRL",
                    FILE: filespec.FileSpec.dpt_dsn(CONTROL_FILE),
                    FILEDESC: {
                        BRECPPG: 1,
                        FILEORG: RRN,
                    },
                    BTOD_FACTOR: 1.0,
                    BTOD_CONSTANT: 2,
                    DEFAULT_RECORDS: 10,
                    DEFAULT_INCREASE_FACTOR: 0.01,
                    PRIMARY: filespec.FileSpec.field_name(CONTROL_FIELD_DEF),
                    SECONDARY: {},
                    FIELDS: {
                        filespec.FileSpec.field_name(CONTROL_FIELD_DEF): None,
                    },
                }
            }
        )["application"]
        control = DPTFile(
            dbset=CONTROL_FILE,
            default_dataset_folder=self.home_directory,
            **control_specification,
        )
        control.open_file(self.dbenv)
        self.table[CONTROL_FILE] = control
        foundset = self.recordlist_ebm(CONTROL_FILE)
        try:
            if foundset.count_records() == 0:
                recordcopy = dptapi.APIStoreRecordTemplate()
                pyappendstdstring = dptapi.pyAppendStdString
                fieldvalue = dptapi.APIFieldValue()
                fieldname = control.dpt_field_names[control.primary]
                safe_length = control.dpt_primary_field_length
                for value in (repr(self.specification), repr({})):
                    for i in range(0, len(value), safe_length):
                        pyappendstdstring(
                            recordcopy,
                            fieldname,
                            fieldvalue,
                            value[i : i + safe_length],
                        )
                    control.table_connection.StoreRecord(recordcopy)
                    recordcopy.Clear()
                self.commit()
        finally:
            foundset.close()
        spec_from_db = literal_eval(
            self.get_primary_record(
                CONTROL_FILE, self._app_control_key_map[SPECIFICATION_KEY]
            )[1]
        )
        if self._use_specification_items is not None:
            self.specification.is_consistent_with(
                {
                    k: v
                    for k, v in spec_from_db.items()
                    if k in self._use_specification_items
                }
            )
        else:
            self.specification.is_consistent_with(spec_from_db)
        if files is None:
            files = self.specification.keys()
        for i, (file, specification) in enumerate(self.specification.items()):
            if file not in files:
                continue
            self.table[file] = self._dptfileclass(
                specification, self.home_directory
            )(
                dbset=file,
                default_dataset_folder=self.home_directory,
                sfi=i,
                **specification,
            )
        for table in self.table.values():
            if table.dbset != CONTROL_FILE:  # Opened earlier.
                table.open_file(self.dbenv)

    def open_database_contexts(self, files=None):
        """Override, open all files in normal mode.

        Intended use is to open files to examine file status, or perhaps the
        equivalent of DPT command VIEW TABLES, when the database is closed as
        far as the application subclass of dptbase.Database is concerned.

        The Database Services object, bound to self.dbenv, is assumed to exist.

        The overridden method was introduced for compatibity with DPT.

        """
        self.table[CONTROL_FILE].open_existing_file(self.dbenv)
        if files is None:
            files = self.specification.keys()
        for file in self.specification:
            if file not in files or file not in self.table:
                continue
            self.table[file].open_existing_file(self.dbenv)

    def close_database_contexts(self, files=None):
        """Close files in database.

        The Database Services object, bound to self.dbenv, is assumed to exist.

        The files, by default all those in self.specification, are closed but
        the Database Services object is left open and usable.

        """
        self.table[CONTROL_FILE].close_file(self.dbenv)
        if files is None:
            files = self.specification.keys()
        for file in self.specification:
            if file not in files or file not in self.table:
                continue
            self.table[file].close_file(self.dbenv)

    # Set default parameters for normal use.
    def create_default_parms(self):
        """Create default parms.ini file for normal mode.

        This means transactions are enabled and a large number of DPT buffers.

        """
        if not os.path.exists(self.parms):
            with open(self.parms, "w", encoding="iso-8859-1") as parms:
                parms.write("MAXBUF=10000 " + os.linesep)
                parms.write(self.MAXRECNO_STR_FOR_PARMS + os.linesep)
                parms.write(self.LOADMMFH_STR_FOR_PARMS + os.linesep)

    def close_database(self):
        """Close DPT database and destroy dptapi.APIDatabaseServices object."""
        if self.dbenv is None:
            return
        self.close_database_contexts()

        # Delete #SEQTEMP and checkpoint.ckp from self.sysfolder.
        cwd = os.getcwd()
        try:
            os.chdir(self.sysfolder)
            self.dbenv.Destroy()
            self.dbenv = None
        finally:
            os.chdir(cwd)

    def get_primary_record(self, file, key):
        """Get instance from file given record number in key.

        The return value is intended to populate an instance of a subclass
        of Record().

        """
        return self.table[file].get_primary_record(key)

    def encode_record_number(self, key):
        """Return repr(key) because this is dpt_dbms version.

        Typically used to convert primary key, a record number, to secondary
        index format.

        """
        return repr(key)

    def decode_record_number(self, skey):
        """Return literal_eval(skey) because this is dpt_dbms version.

        Typically used to convert secondary index reference to primary record,
        a str(int), to a record number.

        """
        return literal_eval(skey)

    def encode_record_selector(self, key):
        """Return key because this is dpt_dbms version.

        Typically used to convert a key being used to search a secondary index
        to the form held on the database.

        """
        return key

    def increase_database_size(self, files=None):
        """Increase file sizes if files nearly full.

        files = {'name':(table_b_count, table_d_count), ...}.

        Method increase_file_size will treat the two numbers as record counts
        and increase Table B and Table D, if necessary, to hold these numbers
        of extra records using the sizing parameters in the FileSpec instance
        for the database.  The value None for a file, "{..., 'name':None, ...}"
        means apply the default increase from the file specification.

        """
        if files is None:
            files = {}
        for k, table in self.table.items():
            if files and k not in files:
                continue
            table.increase_file_size(
                self.dbenv, sizing_record_counts=files.get(k)
            )

    def increase_database_record_capacity(self, files=None, **kwargs):
        """Override, increase file sizes.

        The overridden method was introduced for compatibity with DPT.

        """
        del kwargs
        if files is None:
            return
        for key, value in files.items():
            if value[0] == 0 and value[1] == 0:
                continue
            self.table[key].increase_file_pages(self.dbenv, value)

    def get_database_table_sizes(self, files=None, **kwargs):
        """Return Table B and D page sizes and usage for files."""
        del kwargs
        if files is None:
            files = set()
        sizes = {}
        for file, table in self.table.items():
            if files and file not in files:
                continue
            sizes[file] = table.get_file_table_sizes(self.dbenv)
        return sizes

    def get_database_pages_for_record_counts(self, files=None):
        """Return pages needed for record counts in files."""
        if files is None:
            files = {}
        counts = {}
        for key, value in files.items():
            counts[key] = self.table[key].get_pages_for_record_counts(value)
        return counts

    def delete_instance(self, dbset, instance):
        """Override, delete instance from dbset.

        Formerly 'dbset' was called 'file' to fit DPT terminology but
        'dbset' is a neutral term used in other database interfaces.

        """
        self.table[dbset].delete_instance(instance)

    def edit_instance(self, dbset, instance):
        """Override, edit an existing instance on dbset.

        Formerly 'dbset' was called 'file' to fit DPT terminology but
        'dbset' is a neutral term used in other database interfaces.

        """
        self.table[dbset].edit_instance(instance)

    def put_instance(self, dbset, instance):
        """Override, add a new instance to dbset.

        Formerly 'dbset' was called 'file' to fit DPT terminology but
        'dbset' is a neutral term used in other database interfaces.

        """
        self.table[dbset].put_instance(instance)

    def find_values_ascending(self, valuespec, file):
        """Yield values in range defined in valuespec in index named file."""
        yield from self.table[file].find_values_ascending(valuespec)

    # Defined for compatibility with _sqlite module.
    find_values = find_values_ascending

    def find_values_descending(self, valuespec, file):
        """Yield index file values in valuespec range in descending order."""
        yield from self.table[file].find_values_descending(valuespec)

    def allocate_and_open_contexts(self, files=None):
        """Override, open contexts which had been closed and possibly freed.

        This method is intended for use only when re-opening a file after
        closing it temporarily to ask another thread to increase the size
        of the file.

        The overridden method was introduced for compatibity with DPT.

        """
        # One thread may close contexts temporarily to allow another thread to
        # use the file.  For example a UI thread might delegate a long data
        # import task.  Increasing the file size is an example.
        # The DPT Increase() method can be used only if the file is open in
        # exactly one thread. meaning the file is at points like 'x' but not
        # 'y' in the sequence 'x OpenContext() y CloseContext() x' in all other
        # threads.  A typical file size increase will go 'prepare OpenContext()
        # calculate_increase Increase() work CloseContext() tidy'.  The file is
        # freed by the CloseContext() call because it is the only open context.
        # If the thread, or possibly threads, which closed contexts open them
        # again while the increaser is in it's work phase the file will not be
        # freed by the increaser's CloseContext() call.
        # Note the file will not be freed until the increaser thread finishes:
        # which is why a single thread does not have to allocate the file again
        # every time it closes it's last context on a file.
        for name in files:
            self.table[name].open_existing_file(self.dbenv)

    # Cursor instance is created here because there are no other calls to that
    # method.
    def database_cursor(self, file, field, keyrange=None, recordset=None):
        """Create and return a cursor on APIOpenContext() for (file, field).

        keyrange is an addition in DPT. It may yet be removed.

        """
        return Cursor(
            self.table[file],
            fieldname=field,
            keyrange=keyrange,
            recordset=recordset,
        )

    def repair_cursor(self, oldcursor, file, field):
        """Override, return new cursor with fresh recordset.

        The overridden method returns the oldcursor, and was introduced
        for compatibility with DPT where a new cursor has to be created.

        """
        oldcursor.close()
        return self.database_cursor(file, field)

    # Design flaw:
    # Implication of _CursorDPT definition is create_recordset_cursor and
    # create_recordsetlist_cursor can use dbname to pick recordset or direct
    # value cursor.  When called from get_cursor this fails when dbname is a
    # secondary field: self.table[dbname].primary raised KeyError exception.
    # Changed to self.table[dbset].primary because the secondary versions did
    # not work anyway.
    # Flaw exposed when merging ChessTab modules dptanalysis and analysis;
    # where dptanalysis used create_recordset_cursor and analysis used
    # get_cursor, while both modules failed using the other's method.
    # Also the create_recordset_cursor signatures differ.

    def create_recordset_cursor(self, dbset, dbname, recordset):
        """Create and return a cursor for this recordset."""
        del dbname
        return RecordsetCursorDPT(
            self.table[dbset], self.table[dbset].primary, recordset=recordset
        )

    # Only active references in appsuites are in dptdatasourceset module; the
    # version in core.database raises an exception if called.
    def create_recordsetlist_cursor(self, dbset, dbname, keyrange, recordset):
        """Create and return a cursor for this recordset."""
        del keyrange, dbname
        return RecordsetListCursorDPT(
            self.table[dbset], self.table[dbset].primary, recordset=recordset
        )

    def close_datasourcecursor_recordset(self, datasourcecursor):
        """Override, destroy the APIRecordSet which implements recordset."""
        if datasourcecursor.recordset is not None:
            datasourcecursor.recordset.close()
            datasourcecursor.recordset = None

    def set_datasourcecursor_recordset(self, datasourcecursor, recordset):
        """Override, and set recordset as datasourcecursor's recordset."""
        datasourcecursor.recordset = recordset

    def get_datasourcecursor_recordset_cursor(self, dsc):
        """Override, return cursor on this datasource's recordset.

        dsc not datasourcecursor to shorten argument name.

        """
        if dsc.recordset:
            recordset_cursor = self.create_recordset_cursor(
                dsc.dbset, dsc.dbname, dsc.recordset
            )
        else:
            recordset_cursor = self.create_recordset_cursor(
                dsc.dbset, dsc.dbname, self.recordlist_nil(dsc.dbset)
            )
        return recordset_cursor

    def do_database_task(
        self,
        taskmethod,
        logwidget=None,
        taskmethodargs=None,
        use_specification_items=None,
    ):
        """Open new connection to database, run method, then close database.

        This method is intended for use in a separate thread from the one
        dealing with the user interface.  If the normal user interface thread
        also uses a separate thread for it's normal, quick, database actions
        there is probably no need to use this method at all.

        """
        # Works only if sysprint='CONSOLE' as +SYSPRNT is already allocated
        db = self.__class__(
            self.home_directory,
            sysprint="CONSOLE",
            use_specification_items=use_specification_items,
        )
        db.open_database()
        if taskmethodargs is None:
            taskmethodargs = {}
        try:
            taskmethod(db, logwidget, **taskmethodargs)
        finally:
            # close_database() invoked by __del__ for db
            # db.close_context()
            pass

    # Comment in chess_ui for make_position_analysis_data_source method, only
    # call, suggests is_database_file_active should not be needed.
    def is_database_file_active(self, file):
        """Return True if the SQLite database connection exists.

        SQLite version of method ignores file argument.

        """
        return bool(self.table[file].opencontext)

    def get_table_connection(self, file):
        """Return OpenContext object for file."""
        return self.table[file].opencontext

    def _dptfileclass(self, specification, home_directory):
        """Return the DPTFile or DPTGroup class.

        DPTGroup is returned if more than one file exists in home_directory
        with a name starting with the file name in the specification.

        """
        file, ext = os.path.splitext(specification[FILE])
        files = [
            os.path.splitext(f)
            for f in os.listdir(home_directory)
            if f.startswith(file) and f.endswith(ext)
        ]
        if (len(files) == 1 and files[0][0] == file) or not files:
            return DPTFile
        return DPTGroup

    def recordlist_record_number(self, file, key=None, cache_size=1):
        """Return _DPTRecordList on file containing records for key.

        cache_size is not relevant to DPT.
        """
        del cache_size
        return self.table[file].recordlist_record_number(key=key)

    def recordlist_record_number_range(
        self, file, keystart=None, keyend=None, cache_size=1
    ):
        """Return _DPTRecordList on file for records which exist in key range.

        keystart and keyend define the range of record numbers to be
        searched.

        cache_size is not relevant to DPT.
        """
        del cache_size
        return self.table[file].recordlist_record_number_range(
            keystart=keystart, keyend=keyend
        )

    def recordlist_ebm(self, file, cache_size=1):
        """Return _DPTRecordList on file for records which exist.

        cache_size is not relevant to DPT.
        """
        del cache_size
        return self.table[file].recordlist_ebm()

    def recordlist_key_like(self, file, field, keylike=None, cache_size=1):
        """Return _DPTRecordList on file containing database records for field.

        The chosen keys contain keylike.

        cache_size is not relevant to DPT.
        """
        del cache_size
        return self.table[file].recordlist_key_like(field, keylike=keylike)

    def recordlist_key(self, file, field, key=None, cache_size=1):
        """Return _DPTRecordList on file containing records for field with key.

        cache_size is not relevant to DPT.
        """
        del cache_size
        return self.table[file].recordlist_key(field, key=key)

    def recordlist_key_startswith(
        self, file, field, keystart=None, cache_size=1
    ):
        """Return _DPTRecordList on file containing records for field.

        The selected records have keys starting keystart.

        cache_size is not relevant to DPT.
        """
        del cache_size
        return self.table[file].recordlist_key_startswith(
            field, keystart=keystart
        )

    def recordlist_key_range(
        self, file, field, ge=None, gt=None, le=None, lt=None, cache_size=1
    ):
        """Return _DPTRecordList on file containing records for field.

        The keys in range are set by combinations of ge, gt, le, and lt.

        cache_size is not relevant to DPT.
        """
        del cache_size
        return self.table[file].recordlist_key_range(
            field, ge=ge, gt=gt, le=le, lt=lt
        )

    def recordlist_all(self, file, field, cache_size=1):
        """Return _DPTRecordList on file containing records for field.

        cache_size is not relevant to DPT.
        """
        del cache_size
        return self.table[file].recordlist_all(field)

    def recordlist_nil(self, file, cache_size=1):
        """Return empty _DPTRecordList on file.

        cache_size is not relevant to DPT.
        """
        del cache_size
        return self.table[file].recordlist_nil()

    def unfile_records_under(self, file, field, key):
        """Delete the reference to records for index field[key].

        The existing reference by key, usually created by file_records_under,
        is deleted.

        """
        dptfile = self.table[file]
        value = dptapi.APIFieldValue(self.encode_record_selector(key))
        sfield = dptfile.secondary[field]
        foundset = dptfile.table_connection.FindRecords(
            dptapi.APIFindSpecification(sfield, dptapi.FD_EQ, value),
            dptapi.FD_LOCK_EXCL,
        )
        rscursor = foundset.OpenCursor()
        rscursor.GotoFirst()
        while rscursor.Accessible():
            rscursor.AccessCurrentRecordForReadWrite().DeleteFieldByValue(
                sfield, value
            )
            rscursor.Advance(1)
        foundset.CloseCursor(rscursor)
        dptfile.table_connection.DestroyRecordSet(foundset)

    def file_records_under(self, file, field, recordset, key):
        """Replace records for index field[key] with recordset records.

        recordset must be a _DPTRecordSet, or subclass, instance.

        """
        dptfile = self.table[file]
        dptfile.table_connection.FileRecordsUnder(
            recordset.recordset,
            dptfile.secondary[field],
            dptapi.APIFieldValue(self.encode_record_selector(key)),
        )

    def make_segment(self, key, segment_number, record_count, records):
        """Override, raise DatabaseError as operation is internal to DPT."""
        del key, segment_number, record_count, records
        raise DatabaseError("Segment operations are internal for DPT")

    def set_segment_size(self):
        """Override, raise DatabaseError as segment size is a DPT constant.

        The setting is useful, as SegmentSize.db_segment_size_bytes, and is
        set to the appropriate value during module initialisation.

        """
        raise DatabaseError("Segment size is a constant set internally by DPT")

    def generate_database_file_name(self, name):
        """Override, return path to DPT file for name."""
        return self.table[name].file

    def get_application_control(self):
        """Return dict of application control items."""
        return literal_eval(
            self.get_primary_record(
                CONTROL_FILE,
                self._app_control_key_map[APPLICATION_CONTROL_KEY],
            )[1]
        )

    def set_application_control(self, appcontrol):
        """Set dict of application control items."""
        value = repr(appcontrol)
        key = self._app_control_key_map[APPLICATION_CONTROL_KEY]
        table = self.table[CONTROL_FILE]
        fieldvalue = dptapi.APIFieldValue()
        assign = fieldvalue.Assign
        safe_length = table.dpt_primary_field_length
        fieldname = table.dpt_field_names[table.primary]
        foundset = table.foundset_record_number(key)
        try:
            rscursor = foundset.recordset.OpenCursor()
            try:
                while rscursor.Accessible():
                    current = rscursor.AccessCurrentRecordForReadWrite()
                    current.DeleteEachOccurrence(fieldname)
                    for i in range(0, len(value), safe_length):
                        assign(value[i : i + safe_length])
                        current.AddField(fieldname, fieldvalue)
                    rscursor.Advance(1)
            finally:
                foundset.recordset.CloseCursor(rscursor)
        finally:
            foundset.close()


class _DPTFile:
    """This class is used to access files and groups in a DPT database.

    Instances are created as necessary by a Database.open_database() call.

    There is too much 'per file' state to conveniently manage DPT files in the
    Database class.

    The sibling modules for Berkeley DB and SQLite3 do not have classes like
    _DPTFile.  (They used to have such but it seems simpler there without.)
    """

    def __init__(
        self,
        primary=None,
        secondary=None,
        fields=None,
        default_records=None,
        filedesc=None,
        btod_factor=None,
        btod_constant=None,
        dpt_primary_field_length=None,
        default_increase_factor=None,
        dbset=None,
        sfi=None,
    ):
        """Create description of a DPT file or group."""
        self._dbe = None
        self.opencontext = None
        self.primary = primary
        self.default_records = default_records
        self.btod_factor = btod_factor
        self.btod_constant = btod_constant
        if dpt_primary_field_length is None:
            self.dpt_primary_field_length = SAFE_DPT_FIELD_LENGTH
        else:
            self.dpt_primary_field_length = dpt_primary_field_length
        self.default_increase_factor = default_increase_factor
        self.dbset = dbset
        self.sfi = sfi
        self.secondary = {}
        if secondary is not None:
            for k, dptname in secondary.items():
                self.secondary[k] = dptname if dptname is not None else k
        if filedesc is not None:
            self.filedesc = FILEATTS.copy()
            for attr in filedesc:
                self.filedesc[attr] = filedesc[attr]
        else:
            self.filedesc = None
        self.fields = {}
        self.dpt_field_names = {}
        self.pyappend = {}
        if fields is not None:
            for fieldname in fields:
                if primary == fieldname:
                    fieldatts = PRIMARY_FIELDATTS
                else:
                    fieldatts = SECONDARY_FIELDATTS
                self.fields[fieldname] = {}
                for attr in DPT_FIELDATTS:
                    self.fields[fieldname][attr] = fieldatts[attr]
                description = fields[fieldname]
                if description is None:
                    description = {}
                for attr in description:
                    if attr in DPT_FIELDATTS:
                        self.fields[fieldname][attr] = description[attr]

        # Conversion of specification fieldname to DPT field name is
        # not consistent throughout these modules when calling
        # foundset_field_equals_value() or foundset_all_records().
        # Patch problem by including identity map for DPT field name.
        if secondary is not None:
            for k, dptname in secondary.items():
                if dptname is None:
                    self.dpt_field_names[k] = k[:1].upper() + k[1:]
                else:
                    self.dpt_field_names[k] = dptname
        if fields is not None:
            for fieldname in fields:
                if fieldname not in self.dpt_field_names:
                    self.dpt_field_names[fieldname] = fieldname

    @property
    def table_connection(self):
        """Return OpenContext object for table."""
        return self.opencontext

    def get_pages_for_record_counts(self, counts=(0, 0)):
        """Return Table B and Table D pages needed for record counts."""
        brecppg = self.filedesc[BRECPPG]
        return (
            counts[0] // brecppg,
            (counts[1] * self.btod_factor) // brecppg,
        )

    def _open_context(self, dbenv, context_specification):
        return dbenv.OpenContext(context_specification)

    def join_primary_field_occurrences(self, record):
        """Return concatenated occurrences of field holding record value."""
        advance = record.AdvanceToNextFVPair
        fieldocc = record.LastAdvancedFieldName
        valueocc = record.LastAdvancedFieldValue
        primary = self.dpt_field_names[self.primary]
        value = []
        while advance():
            if fieldocc() == primary:
                value.append(valueocc().ExtractString())
        return "".join(value) or repr("")

    def delete_instance(self, instance):
        """Delete an existing instance from database."""
        # Copy ._dpt.Database.encode_record_number() implementation to mimic
        # ._database.Database.delete_instance() method.
        instance.srkey = repr(instance.key.pack())

        instance.set_packed_value_and_indexes()
        sri = instance.srindex
        sec = self.secondary
        dcb = instance.deletecallbacks
        fieldvalue = dptapi.APIFieldValue()
        assign = fieldvalue.Assign
        foundset = self.foundset_record_number(instance.key.pack())
        rscursor = foundset.recordset.OpenCursor()
        while rscursor.Accessible():
            current = rscursor.AccessCurrentRecordForReadWrite()
            for indexname in sri:
                if indexname in dcb:
                    dcb[indexname](instance, sri[indexname])
                else:
                    fieldname = self.dpt_field_names[sec[indexname]]
                    for value in sri[indexname]:
                        assign(value)
                        current.DeleteFieldByValue(fieldname, fieldvalue)
            current.Delete()
            rscursor.Advance(1)
        foundset.recordset.CloseCursor(rscursor)
        foundset.close()

    def edit_instance(self, instance):
        """Edit an existing instance on database."""
        if instance.key != instance.newrecord.key:
            self.delete_instance(instance)
            self.put_instance(instance.newrecord)
            return

        # Copy ._dpt.Database.encode_record_number() implementation to mimic
        # ._database.Database.edit_instance() method.
        instance.srkey = repr(instance.key.pack())
        instance.newrecord.srkey = repr(instance.newrecord.key.pack())

        instance.set_packed_value_and_indexes()
        instance.newrecord.set_packed_value_and_indexes()
        nsrv = instance.newrecord.srvalue
        sri = instance.srindex
        nsri = instance.newrecord.srindex
        dcb = instance.deletecallbacks
        # ndcb = instance.newrecord.deletecallbacks
        # pcb = instance.putcallbacks
        npcb = instance.newrecord.putcallbacks
        ionly = []
        nionly = []
        iandni = []
        for indexname in sri:
            if indexname in nsri:
                iandni.append(indexname)
            else:
                ionly.append(indexname)
        for indexname in nsri:
            if indexname not in sri:
                nionly.append(indexname)
        sec = self.secondary
        fieldvalue = dptapi.APIFieldValue()
        assign = fieldvalue.Assign
        foundset = self.foundset_record_number(instance.key.pack())
        rscursor = foundset.recordset.OpenCursor()
        safe_length = self.dpt_primary_field_length
        while rscursor.Accessible():
            current = rscursor.AccessCurrentRecordForReadWrite()
            fieldname = self.dpt_field_names[self.primary]
            current.DeleteEachOccurrence(fieldname)
            for i in range(0, len(nsrv), safe_length):
                assign(nsrv[i : i + safe_length])
                current.AddField(fieldname, fieldvalue)
            for indexname in ionly:
                if indexname in dcb:
                    dcb[indexname](instance, sri[indexname])
                else:
                    fieldname = self.dpt_field_names[sec[indexname]]
                    for value in sri[indexname]:
                        assign(value)
                        current.DeleteFieldByValue(fieldname, fieldvalue)
            for indexname in nionly:
                if indexname in npcb:
                    npcb[indexname](instance, sri[indexname])
                else:
                    fieldname = self.dpt_field_names[sec[indexname]]
                    for value in nsri[indexname]:
                        assign(value)
                        current.AddField(fieldname, fieldvalue)
            for indexname in iandni:
                if indexname in dcb:
                    dcb[indexname](instance, sri[indexname])
                    npcb[indexname](instance.newrecord, nsri[indexname])
                else:
                    fieldname = self.dpt_field_names[sec[indexname]]
                    for value in sri[indexname]:
                        assign(value)
                        current.DeleteFieldByValue(fieldname, fieldvalue)
                    for value in nsri[indexname]:
                        assign(value)
                        current.AddField(fieldname, fieldvalue)
            rscursor.Advance(1)
        foundset.recordset.CloseCursor(rscursor)
        foundset.close()

    def put_instance(self, instance):
        """Put new instance on database."""
        instance.set_packed_value_and_indexes()
        recordcopy = dptapi.APIStoreRecordTemplate()
        pyappendstdstring = self._dbe.pyAppendStdString
        fieldvalue = dptapi.APIFieldValue()
        srv = instance.srvalue
        fieldname = self.dpt_field_names[self.primary]
        safe_length = self.dpt_primary_field_length
        for i in range(0, len(srv), safe_length):
            pyappendstdstring(
                recordcopy, fieldname, fieldvalue, srv[i : i + safe_length]
            )
        sri = instance.srindex
        sec = self.secondary
        pcb = instance.putcallbacks
        for indexname in sri:
            if indexname not in pcb:
                fieldname = self.dpt_field_names[sec[indexname]]
                pyappend = self.pyappend[fieldname]
                for value in sri[indexname]:
                    pyappend(recordcopy, fieldname, fieldvalue, value)
        recnum = self.opencontext.StoreRecord(recordcopy)
        recordcopy.Clear()
        instance.key.load(recnum)

        # Copy ._dpt.Database.encode_record_number() implementation to mimic
        # ._database.Database.delete_instance() method.
        instance.srkey = repr(recnum)

        if len(pcb):
            for indexname in sri:
                if indexname in pcb:
                    pcb[indexname](instance, sri[indexname])

    def index_instance(self, instance):
        """Apply instance index values on database."""
        putkey = instance.key.pack()
        if putkey is None:
            # Apply index values without record number is not allowed.
            raise DatabaseError(
                "Cannot apply index values without a record number"
            )
        instance.set_packed_value_and_indexes()
        recordset = self.opencontext.FindRecords(
            self._dbe.APIFindSpecification(self._dbe.FD_SINGLEREC, putkey)
        )
        recordsetcursor = recordset.OpenCursor()
        try:
            recordsetcursor.GotoFirst()
            if not recordsetcursor.Accessible():
                return
            record = recordsetcursor.AccessCurrentRecordForReadWrite()
            instance.set_packed_value_and_indexes()
            sri = instance.srindex
            sec = self.secondary
            pcb = instance.putcallbacks
            fieldvalue = self._dbe.APIFieldValue
            for indexname in sri:
                if indexname not in pcb:
                    fieldname = self.dpt_field_names[sec[indexname]]
                    for value in sri[indexname]:
                        record.AddField(fieldname, fieldvalue(value))
            instance.key.load(putkey)
            instance.srkey = repr(putkey)
            if len(pcb):
                for indexname in sri:
                    if indexname in pcb:
                        pcb[indexname](instance, sri[indexname])
        finally:
            recordset.CloseCursor(recordsetcursor)
            self.opencontext.DestroyRecordSet(recordset)

    def foundset_all_records(self, fieldname):
        """Return _DPTFoundSet containing all records on DPT file."""
        return new_dptfoundset(
            self,
            self._dbe.APIFindSpecification(
                self.dpt_field_names.get(fieldname, self.primary),
                self._dbe.FD_ALLRECS,
                self._dbe.APIFieldValue(""),
            ),
        )

    def foundset_field_equals_value(self, fieldname, value):
        """Return _DPTFoundSet with records where fieldname contains value."""
        if isinstance(value, self._dbe.APIFieldValue):
            return new_dptfoundset(
                self,
                self._dbe.APIFindSpecification(
                    self.dpt_field_names[fieldname], self._dbe.FD_EQ, value
                ),
            )
        return new_dptfoundset(
            self,
            self._dbe.APIFindSpecification(
                self.dpt_field_names[fieldname],
                self._dbe.FD_EQ,
                self._dbe.APIFieldValue(value),
            ),
        )

    def foundset_record_number(self, recnum):
        """Return _DPTFoundSet of record whose record number is recnum."""
        return new_dptfoundset(
            self,
            self._dbe.APIFindSpecification(self._dbe.FD_SINGLEREC, recnum),
        )

    def foundset_records_before_record_number(self, recnum):
        """Return _DPTFoundSet of records before recnum in file."""
        return new_dptfoundset(
            self,
            self._dbe.APIFindSpecification(self._dbe.FD_NOT_POINT, recnum),
        )

    def foundset_records_not_before_record_number(self, recnum):
        """Return _DPTFoundSet of records at and after recnum in file."""
        return new_dptfoundset(
            self,
            self._dbe.APIFindSpecification(self._dbe.FD_POINT, recnum),
        )

    def foundset_recordset_before_record_number(self, recnum, recordset):
        """Return _DPTFoundSet of records before recnum in recordset."""
        return new_dptfoundset(
            self,
            self._dbe.APIFindSpecification(self._dbe.FD_NOT_POINT, recnum),
            recordset,
        )

    def recordlist_record_number(self, key=None):
        """Return _DPTRecordList on file containing records for key."""
        recordlist = new_dptrecordlist(self)
        if key is None:
            return recordlist
        foundset = new_dptfoundset(
            self,
            dptapi.APIFindSpecification(dptapi.FD_SINGLEREC, key),
        )
        recordlist |= foundset
        foundset.close()
        return recordlist

    def recordlist_record_number_range(self, keystart=None, keyend=None):
        """Return _DPTRecordList on file for records which exist in key range.

        keystart and keyend define the range of record numbers to be
        searched.
        """
        if keystart is None and keyend is None:
            return self.recordlist_ebm()
        recordlist = new_dptrecordlist(self)
        if keystart is None:
            keystart = 0
        spec = dptapi.APIFindSpecification(dptapi.FD_POINT, keystart)
        if keyend is not None:
            spec &= dptapi.APIFindSpecification(
                dptapi.FD_NOT_POINT, keyend + 1
            )
        foundset = new_dptfoundset(self, spec)
        recordlist |= foundset
        foundset.close()
        return recordlist

    def recordlist_ebm(self):
        """Return _DPTRecordList on file for records which exist."""
        recordlist = new_dptrecordlist(self)
        foundset = new_dptfoundset(
            self,
            dptapi.APIFindSpecification(
                self.dpt_field_names[self.primary],
                dptapi.FD_ALLRECS,
                dptapi.APIFieldValue(""),
            ),
        )
        recordlist |= foundset
        foundset.close()
        return recordlist

    def recordlist_key_like(self, field, keylike=None):
        """Return _DPTRecordList on file containing database records for field.

        The chosen keys contain keylike.
        """
        recordlist = new_dptrecordlist(self)
        if keylike is None:
            return recordlist
        foundset = self.table_connection.FindRecords(
            dptapi.APIFindSpecification(
                self.dpt_field_names[self.primary],
                dptapi.FD_ALLRECS,
                dptapi.APIFieldValue(""),
            )
        )
        matcher = re.compile(keylike)
        dvcursor = self.table_connection.OpenDirectValueCursor(
            dptapi.APIFindValuesSpecification(self.secondary[field])
        )
        dvcursor.GotoFirst()
        while dvcursor.Accessible():
            value = dvcursor.GetCurrentValue()
            if matcher.search(value.ExtractString()):
                vfs = new_dptfoundset(
                    self,
                    dptapi.APIFindSpecification(
                        self.secondary[field],
                        dptapi.FD_EQ,
                        dptapi.APIFieldValue(value),
                    ),
                    foundset,
                )
                recordlist |= vfs
                vfs.close()
            dvcursor.Advance(1)
        self.table_connection.CloseDirectValueCursor(dvcursor)
        self.table_connection.DestroyRecordSet(foundset)
        return recordlist

    def recordlist_key(self, field, key=None):
        """Return _DPTRecordList on file containing records for field key."""
        recordlist = new_dptrecordlist(self)
        if key is None:
            return recordlist
        foundset = new_dptfoundset(
            self,
            dptapi.APIFindSpecification(
                self.secondary[field],
                dptapi.FD_EQ,
                dptapi.APIFieldValue(key),
            ),
            dptapi.FD_LOCK_SHR,
        )
        recordlist |= foundset
        foundset.close()
        return recordlist

    def recordlist_key_startswith(self, field, keystart=None):
        """Return _DPTRecordList on file containing records for field.

        The selected records have keys starting keystart.
        """
        recordlist = new_dptrecordlist(self)
        if keystart is None:
            return recordlist
        foundset = self.table_connection.FindRecords(
            dptapi.APIFindSpecification(
                self.dpt_field_names[self.primary],
                dptapi.FD_ALLRECS,
                dptapi.APIFieldValue(""),
            )
        )
        dvcursor = self.table_connection.OpenDirectValueCursor(
            dptapi.APIFindValuesSpecification(self.secondary[field])
        )
        dvcursor.SetDirection(dptapi.CURSOR_ASCENDING)
        dvcursor.SetRestriction_LoLimit(dptapi.APIFieldValue(keystart), True)
        dvcursor.GotoFirst()
        while dvcursor.Accessible():
            value = dvcursor.GetCurrentValue()
            if not value.ExtractString().startswith(keystart):
                break
            vfs = new_dptfoundset(
                self,
                dptapi.APIFindSpecification(
                    self.secondary[field],
                    dptapi.FD_EQ,
                    dptapi.APIFieldValue(value),
                ),
                foundset,
            )
            recordlist |= vfs
            vfs.close()
            dvcursor.Advance(1)
        self.table_connection.CloseDirectValueCursor(dvcursor)
        self.table_connection.DestroyRecordSet(foundset)
        return recordlist

    def recordlist_key_range(self, field, ge=None, gt=None, le=None, lt=None):
        """Return _DPTRecordList on file containing records for field.

        The keys in range are set by combinations of ge, gt, le, and lt.
        """
        if isinstance(ge, str) and isinstance(gt, str):
            raise DatabaseError("Both 'ge' and 'gt' given in key range")
        if isinstance(le, str) and isinstance(lt, str):
            raise DatabaseError("Both 'le' and 'lt' given in key range")
        if ge is None and gt is None and le is None and lt is None:
            return self.recordlist_all(field)
        recordlist = new_dptrecordlist(self)
        if le is None and lt is None:
            foundset = new_dptfoundset(
                self,
                dptapi.APIFindSpecification(
                    self.secondary[field],
                    dptapi.FD_GE if ge is not None else dptapi.FD_GT,
                    dptapi.APIFieldValue(ge or gt or ""),
                ),
            )
        elif ge is None and gt is None:
            foundset = new_dptfoundset(
                self,
                dptapi.APIFindSpecification(
                    self.secondary[field],
                    dptapi.FD_LE if le is not None else dptapi.FD_LT,
                    dptapi.APIFieldValue(le or lt or ""),
                ),
            )
        else:
            if ge:
                range_ = (
                    dptapi.FD_RANGE_GE_LE
                    if le is not None
                    else dptapi.FD_RANGE_GE_LT
                )
            else:
                range_ = (
                    dptapi.FD_RANGE_GT_LE
                    if le is not None
                    else dptapi.FD_RANGE_GT_LT
                )
            foundset = new_dptfoundset(
                self,
                dptapi.APIFindSpecification(
                    self.secondary[field],
                    range_,
                    dptapi.APIFieldValue(ge or gt or ""),
                    dptapi.APIFieldValue(le or lt or ""),
                ),
            )
        recordlist |= foundset
        foundset.close()
        return recordlist

    def recordlist_all(self, field):
        """Return _DPTRecordList on file containing records for field."""
        recordlist = new_dptrecordlist(self)
        foundset = new_dptfoundset(
            self,
            dptapi.APIFindSpecification(
                self.secondary[field],
                dptapi.FD_GE,
                dptapi.APIFieldValue(""),
            ),
            dptapi.FD_LOCK_SHR,
        )
        recordlist |= foundset
        foundset.close()
        return recordlist

    def recordlist_nil(self):
        """Return empty _DPTRecordList on file."""
        return new_dptrecordlist(self)


class DPTFile(_DPTFile):
    """This class is used to access single files in a DPT database."""

    def __init__(
        self,
        ddname=None,
        file=None,
        folder=None,
        default_dataset_folder=None,
        **kwargs,
    ):
        """Create description of a DPT file."""
        self.ddname = ddname
        if folder is None:
            folder = default_dataset_folder
        self.file = os.path.join(folder, file)
        self.default_dataset_folder = default_dataset_folder
        super().__init__(**kwargs)

    def close_file(self, dbenv):
        """Close file if open.

        Any recordsets on the file are destroyed, the context is closed,
        and the file's dataset is 'free'd.
        """
        if self.opencontext is None:
            return
        self.opencontext.DestroyAllRecordSets()
        allocation = self.opencontext.GetShortName()
        dbenv.CloseContext(self.opencontext)
        self.opencontext = None
        dbenv.Free(allocation)
        self._dbe = None

    def open_file(self, dbenv):
        """Open file, after creation if file's dataset does not exist.

        os.path.exists() determines if file's dataset exists.

        If the dataset does not exist, the file is allocated in a mode
        which allows it to be created and then freed and allocated
        again in a mode for normal use.
        """
        # Create the file if it does not exist.
        foldername, filename = os.path.split(self.file)
        del filename
        if os.path.exists(foldername):
            if not os.path.isdir(foldername):
                msg = " ".join([foldername, "exists but is not a folder"])
                raise DatabaseError(msg)
        else:
            os.makedirs(foldername)
        if not os.path.exists(self.file):
            dbenv.Allocate(self.ddname, self.file, dptapi.FILEDISP_COND)
            dbenv.Create(
                self.ddname,
                self.filedesc[BSIZE],
                self.filedesc[BRECPPG],
                self.filedesc[BRESERVE],
                self.filedesc[BREUSE],
                self.filedesc[DSIZE],
                self.filedesc[DRESERVE],
                self.filedesc[DPGSRES],
                self.filedesc[FILEORG],
            )
            context_specification = dptapi.APIContextSpecification(self.ddname)
            open_context = dbenv.OpenContext(context_specification)
            open_context.Initialize()
            for field, fld in self.fields.items():
                attributes = dptapi.APIFieldAttributes()
                if fld[FLT]:
                    attributes.SetFloatFlag()
                if fld[INV]:
                    attributes.SetInvisibleFlag()
                if fld[UAE]:
                    attributes.SetUpdateAtEndFlag()
                if fld[ORD]:
                    attributes.SetOrderedFlag()
                if fld[ONM]:
                    attributes.SetOrdNumFlag()
                attributes.SetSplitPct(fld[SPT])
                open_context.DefineField(
                    self.dpt_field_names[field], attributes
                )
            dbenv.CloseContext(open_context)
            dbenv.Free(self.ddname)
        if not os.path.isfile(self.file):
            msg = " ".join([self.file, "exists but is not a file"])
            raise DatabaseError(msg)

        for field, fld in self.fields.items():
            if fld[ONM]:
                self.pyappend[field] = dptapi.pyAppendDouble
            elif fld[ORD]:
                self.pyappend[field] = dptapi.pyAppendStdString

        # For compatibility with other database engines.
        # There are still several 'self._dbe' references within this module
        # which could be 'dptapi' instead without causing problems.
        self._dbe = dptapi

        # Open the file for normal use.
        self.open_existing_file(dbenv)

        # Check requested fields exist.
        # A RuntimeError is raised by GetFieldAtts() if field does not exist.
        for field in self.fields:
            self.opencontext.GetFieldAtts(field)

    def open_existing_file(self, dbenv):
        """Allocate file and open a context if the file exists."""
        dbenv.Allocate(self.ddname, self.file, self._dbe.FILEDISP_OLD)
        context_specification = self._dbe.APIContextSpecification(self.ddname)
        self.opencontext = self._open_context(dbenv, context_specification)

    def get_file_parameters(self, dbserv):
        """Get current values of selected file parameters."""
        filename = os.path.basename(self.opencontext.GetFullFilePath())
        return {
            (filename, key): value
            for key, value in _get_file_parameters(
                dbserv, self.opencontext
            ).items()
        }

    def increase_file_size(self, dbserv, sizing_record_counts=None):
        """Increase file size using sizing_record_counts.

        sizing_record_counts gives two numbers, record counts for
        table B and table D respectively, which determine the size of
        the two tables after the increase in size.
        """
        if self.opencontext is not None:
            _increase_file_size(
                self,
                dbserv,
                sizing_record_counts=sizing_record_counts,
                context=self.opencontext,
            )

    def increase_file_pages(self, dbserv, page_counts):
        """Increase file size using page_counts.

        page_counts gives two numbers, page counts for table B and table D
        respectively, which are the extra pages of the two tables to do
        the increase in size.
        """
        del dbserv
        if self.opencontext is not None:
            _increase_file_pages(self.opencontext, *page_counts)

    def get_file_table_sizes(self, dbserv):
        """Get current values of Table B and D sizes and usage.

        FILE_PARAMETER_LIST has the required parameters, plus a few.

        """
        return _get_file_table_sizes(dbserv, self.opencontext)

    def get_extents(self, dbserv):
        """Return current extents for file."""
        del dbserv
        return _get_extents(self.opencontext)

    def find_values_ascending(self, valuespec):
        """Yield index file values in valuespec range in ascending order."""
        # DPT provides two ways of doing this.  The FindValues construct which
        # returns the selected values accessed by a Value Set Cursor, and the
        # direct b-tree cursor construct which walks the database b-tree.
        # This method uses the direct b-tree cursor approach.
        dvcursor = self.opencontext.OpenDirectValueCursor(
            dptapi.APIFindValuesSpecification(self.secondary[valuespec.field])
        )
        try:
            dvcursor.SetOptions(dptapi.CURSOR_POSFAIL_NEXT)
            if valuespec.above_value and valuespec.below_value:
                dvcursor.SetPosition(
                    dptapi.APIFieldValue(valuespec.above_value)
                )
                if dvcursor.Accessible():
                    if (
                        dvcursor.GetCurrentValue().ExtractString()
                        == valuespec.above_value
                    ):
                        dvcursor.Advance()
                while dvcursor.Accessible():
                    value = dvcursor.GetCurrentValue().ExtractString()
                    if value >= valuespec.below_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.Advance()
            elif valuespec.above_value and valuespec.to_value:
                dvcursor.SetPosition(
                    dptapi.APIFieldValue(valuespec.above_value)
                )
                if dvcursor.Accessible():
                    if (
                        dvcursor.GetCurrentValue().ExtractString()
                        == valuespec.above_value
                    ):
                        dvcursor.Advance()
                while dvcursor.Accessible():
                    value = dvcursor.GetCurrentValue().ExtractString()
                    if value > valuespec.to_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.Advance()
            elif valuespec.from_value and valuespec.to_value:
                dvcursor.SetPosition(
                    dptapi.APIFieldValue(valuespec.from_value)
                )
                while dvcursor.Accessible():
                    value = dvcursor.GetCurrentValue().ExtractString()
                    if value > valuespec.to_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.Advance()
            elif valuespec.from_value and valuespec.below_value:
                dvcursor.SetPosition(
                    dptapi.APIFieldValue(valuespec.from_value)
                )
                while dvcursor.Accessible():
                    value = dvcursor.GetCurrentValue().ExtractString()
                    if value >= valuespec.below_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.Advance()
            elif valuespec.above_value:
                dvcursor.SetPosition(
                    dptapi.APIFieldValue(valuespec.above_value)
                )
                if dvcursor.Accessible():
                    if (
                        dvcursor.GetCurrentValue().ExtractString()
                        == valuespec.above_value
                    ):
                        dvcursor.Advance()
                while dvcursor.Accessible():
                    value = dvcursor.GetCurrentValue().ExtractString()
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.Advance()
            elif valuespec.from_value:
                dvcursor.SetPosition(
                    dptapi.APIFieldValue(valuespec.from_value)
                )
                while dvcursor.Accessible():
                    value = dvcursor.GetCurrentValue().ExtractString()
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.Advance()
            elif valuespec.to_value:
                dvcursor.GotoFirst()
                while dvcursor.Accessible():
                    value = dvcursor.GetCurrentValue().ExtractString()
                    if value > valuespec.to_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.Advance()
            elif valuespec.below_value:
                dvcursor.GotoFirst()
                while dvcursor.Accessible():
                    value = dvcursor.GetCurrentValue().ExtractString()
                    if value >= valuespec.below_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.Advance()
            else:
                dvcursor.GotoFirst()
                while dvcursor.Accessible():
                    value = dvcursor.GetCurrentValue().ExtractString()
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.Advance()
        finally:
            self.opencontext.CloseDirectValueCursor(dvcursor)

    # find_values_descending will use dptapi.CURSOR_DESCENDING as second
    # argument to OpenDirectValueCursor and GotoLast() method in loops.
    # Advance(1), the default, is correct because cursor is CURSOR_DESCENDING.
    # The value tests will change too.
    # DPTGroup.find_values_descending has to use a CURSOR_ASCENDING cursor
    # so this method, DPTFile.find_values_descending, should be changed too
    # for consistency.
    def find_values_descending(self, valuespec):
        """Yield index file values in valuespec range in descending order."""
        # DPT provides two ways of doing this.  The FindValues construct which
        # returns the selected values accessed by a Value Set Cursor, and the
        # direct b-tree cursor construct which walks the database b-tree.
        # This method uses the direct b-tree cursor approach.
        dvcursor = self.opencontext.OpenDirectValueCursor(
            dptapi.APIFindValuesSpecification(self.secondary[valuespec.field]),
            dptapi.CURSOR_DESCENDING,
        )
        try:
            dvcursor.SetOptions(dptapi.CURSOR_POSFAIL_NEXT)
            if valuespec.above_value and valuespec.below_value:
                dvcursor.SetPosition(
                    dptapi.APIFieldValue(valuespec.below_value)
                )
                if dvcursor.Accessible():
                    if (
                        dvcursor.GetCurrentValue().ExtractString()
                        >= valuespec.below_value
                    ):
                        dvcursor.Advance()
                while dvcursor.Accessible():
                    value = dvcursor.GetCurrentValue().ExtractString()
                    if value <= valuespec.above_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.Advance()
            elif valuespec.above_value and valuespec.to_value:
                dvcursor.SetPosition(dptapi.APIFieldValue(valuespec.to_value))
                if dvcursor.Accessible():
                    if (
                        dvcursor.GetCurrentValue().ExtractString()
                        > valuespec.to_value
                    ):
                        dvcursor.Advance()
                while dvcursor.Accessible():
                    value = dvcursor.GetCurrentValue().ExtractString()
                    if value <= valuespec.above_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.Advance()
            elif valuespec.from_value and valuespec.to_value:
                dvcursor.SetPosition(dptapi.APIFieldValue(valuespec.to_value))
                if dvcursor.Accessible():
                    if (
                        dvcursor.GetCurrentValue().ExtractString()
                        > valuespec.to_value
                    ):
                        dvcursor.Advance()
                while dvcursor.Accessible():
                    value = dvcursor.GetCurrentValue().ExtractString()
                    if value < valuespec.from_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.Advance()
            elif valuespec.from_value and valuespec.below_value:
                dvcursor.SetPosition(
                    dptapi.APIFieldValue(valuespec.below_value)
                )
                if dvcursor.Accessible():
                    if (
                        dvcursor.GetCurrentValue().ExtractString()
                        >= valuespec.below_value
                    ):
                        dvcursor.Advance()
                while dvcursor.Accessible():
                    value = dvcursor.GetCurrentValue().ExtractString()
                    if value < valuespec.from_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.Advance()
            elif valuespec.above_value:
                dvcursor.GotoFirst()
                while dvcursor.Accessible():
                    value = dvcursor.GetCurrentValue().ExtractString()
                    if value <= valuespec.above_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.Advance()
            elif valuespec.from_value:
                dvcursor.GotoFirst()
                while dvcursor.Accessible():
                    value = dvcursor.GetCurrentValue().ExtractString()
                    if value < valuespec.from_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.Advance()
            elif valuespec.to_value:
                dvcursor.SetPosition(dptapi.APIFieldValue(valuespec.to_value))
                if dvcursor.Accessible():
                    if (
                        dvcursor.GetCurrentValue().ExtractString()
                        > valuespec.to_value
                    ):
                        dvcursor.Advance()
                while dvcursor.Accessible():
                    value = dvcursor.GetCurrentValue().ExtractString()
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.Advance()
            elif valuespec.below_value:
                dvcursor.SetPosition(
                    dptapi.APIFieldValue(valuespec.below_value)
                )
                if dvcursor.Accessible():
                    if (
                        dvcursor.GetCurrentValue().ExtractString()
                        >= valuespec.below_value
                    ):
                        dvcursor.Advance()
                while dvcursor.Accessible():
                    value = dvcursor.GetCurrentValue().ExtractString()
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.Advance()
            else:
                dvcursor.GotoFirst()
                while dvcursor.Accessible():
                    value = dvcursor.GetCurrentValue().ExtractString()
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.Advance()
        finally:
            self.opencontext.CloseDirectValueCursor(dvcursor)

    def get_primary_record(self, key):
        """Return (key, value) or None given the record number in key."""
        if key is None:
            return None
        foundset = self.foundset_record_number(key)
        try:
            rscursor = foundset.recordset.OpenCursor()
            try:
                if rscursor.Accessible():
                    return (
                        key,
                        self.join_primary_field_occurrences(
                            rscursor.AccessCurrentRecordForRead()
                        ),
                    )
                return None
            finally:
                foundset.recordset.CloseCursor(rscursor)
        finally:
            foundset.close()


class DPTGroup(_DPTFile):
    """This class is used to access file groups in a DPT database."""

    def __init__(
        self,
        ddname=None,
        file=None,
        folder=None,
        default_dataset_folder=None,
        **kwargs,
    ):
        """Create description of a DPT group."""
        self.ddname = ddname
        if folder is None:
            folder = default_dataset_folder
        self.file = os.path.join(folder, file)
        self.default_dataset_folder = default_dataset_folder
        super().__init__(**kwargs)

        # Class APIGroupServices has methods DisplayType, DisplayUpdtfile,
        # DisplayMembers, and List, but these require a GroupType instance
        # as an argument.  GroupType is not in the API.
        # So keep track of allocated files in group.  Set to a tuple of
        # FILE allocation names in open_existing_file().
        self.file_in_group_opencontext = None

    def close_file(self, dbenv):
        """Close group of files if open.

        Any recordsets on the file are destroyed, the context is closed,
        and the file's dataset is 'free'd.
        """
        if self.opencontext is None:
            return
        self.opencontext.DestroyAllRecordSets()
        allocation = self.opencontext.GetShortName()
        dbenv.CloseContext(self.opencontext)
        self.opencontext = None
        group_api = dbenv.GrpServs()
        group_api.Delete(allocation, dptapi.PERM_GROUP)
        for context in self.file_in_group_opencontext.values():
            context.DestroyAllRecordSets()
            allocation = context.GetShortName()
            dbenv.CloseContext(context)
            dbenv.Free(allocation)
        self.file_in_group_opencontext = None
        self._dbe = None

    def open_file(self, dbenv):
        """Open file group on existing files."""
        # Create the file if it does not exist.
        foldername, filename = os.path.split(self.file)
        del filename
        if os.path.exists(foldername):
            if not os.path.isdir(foldername):
                msg = " ".join([foldername, "exists but is not a folder"])
                raise DatabaseError(msg)
        # Find existing files.

        for field, fld in self.fields.items():
            if fld[ONM]:
                self.pyappend[field] = dptapi.pyAppendDouble
            elif fld[ORD]:
                self.pyappend[field] = dptapi.pyAppendStdString

        # For compatibility with other database engines.
        # There are still several 'self._dbe' references within this module
        # which could be 'dptapi' instead without causing problems.
        self._dbe = dptapi

        # Open the file for normal use.
        self.open_existing_file(dbenv)

        # Check requested fields exist.
        # A RuntimeError is raised by GetFieldAtts() if field does not exist.
        for field in self.fields:
            self.opencontext.GetFieldAtts(field)

    def open_existing_file(self, dbenv):
        """Allocate file and open a context if the file exists."""
        max_ddname_len = 8
        number_length = max_ddname_len - len(self.ddname)
        file, ext = os.path.splitext(os.path.basename(self.file))
        file_contexts = {}
        allocations = []
        for number, name in enumerate(
            sorted(
                os.path.splitext(f)
                for f in os.listdir(os.path.dirname(self.file))
                if f.startswith(file) and f.endswith(ext)
            )
        ):
            if number:
                fn = "{:0>8}".format(str(number))[-number_length:]
                ddname = "".join((self.ddname, fn))[:max_ddname_len]
            else:
                ddname = self.ddname
            dbenv.Allocate(
                ddname,
                os.path.join(
                    os.path.dirname(self.file),
                    "".join(name),
                ),
                self._dbe.FILEDISP_OLD,
            )
            context_specification = self._dbe.APIContextSpecification(ddname)
            file_contexts[ddname] = self._open_context(
                dbenv, context_specification
            )
            allocations.append(file_contexts[ddname].GetShortName())
        dbenv.GrpServs().Create(
            self.ddname, allocations, self._dbe.PERM_GROUP, allocations[0]
        )
        context_specification = self._dbe.APIContextSpecification(self.ddname)
        self.opencontext = self._open_context(dbenv, context_specification)
        self.file_in_group_opencontext = file_contexts

    def get_file_parameters(self, dbserv):
        """Get values of selected file parameters for files in group."""
        parameter = {}
        for context in self.file_in_group_opencontext.values():
            filename = os.path.basename(context.GetFullFilePath())
            parameter.update(
                {
                    (filename, key): value
                    for key, value in _get_file_parameters(
                        dbserv, context
                    ).items()
                }
            )
        return parameter

    def increase_file_size(self, dbserv, sizing_record_counts=None):
        """Increase group update file size using sizing_record_counts.

        sizing_record_counts gives two numbers, record counts for
        table B and table D respectively, which determine the size of
        the two tables after the increase in size.
        """
        if self.opencontext is not None:
            _increase_file_size(
                self,
                dbserv,
                sizing_record_counts=sizing_record_counts,
                context=self.file_in_group_opencontext[self.ddname],
            )

    def increase_file_pages(self, dbserv, page_counts):
        """Increase group update file size using page_counts.

        page_counts gives two numbers, page counts for table B and table D
        respectively, which are the extra pages of the two tables to do
        the increase in size.
        """
        del dbserv
        if self.opencontext is not None:
            _increase_file_pages(
                self.file_in_group_opencontext[self.ddname], *page_counts
            )

    def get_file_table_sizes(self, dbserv):
        """Get group update file values of Table B and D sizes and usage.

        FILE_PARAMETER_LIST has the required parameters, plus a few.

        """
        return _get_file_table_sizes(
            dbserv, self.file_in_group_opencontext[self.ddname]
        )

    def get_extents(self, dbserv):
        """Return current extents for group update file."""
        del dbserv
        return _get_extents(self.file_in_group_opencontext[self.ddname])

    def find_values_ascending(self, valuespec):
        """Yield index file group values for valuespec in ascending order."""
        dvcursor = self.create_group_direct_value_cursor(valuespec)
        try:
            dvcursor.set_option_cursor_posfail_next()
            if valuespec.above_value and valuespec.below_value:
                dvcursor.position_at_above_value(valuespec.above_value)
                while dvcursor.accessible():
                    value = dvcursor.get_current_value_extract_string()
                    if value >= valuespec.below_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.advance_no_dup()
            elif valuespec.above_value and valuespec.to_value:
                dvcursor.position_at_above_value(valuespec.above_value)
                while dvcursor.accessible():
                    value = dvcursor.get_current_value_extract_string()
                    if value > valuespec.to_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.advance_no_dup()
            elif valuespec.from_value and valuespec.to_value:
                dvcursor.position_at_from_value(valuespec.from_value)
                while dvcursor.accessible():
                    value = dvcursor.get_current_value_extract_string()
                    if value > valuespec.to_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.advance_no_dup()
            elif valuespec.from_value and valuespec.below_value:
                dvcursor.position_at_from_value(valuespec.from_value)
                while dvcursor.accessible():
                    value = dvcursor.get_current_value_extract_string()
                    if value >= valuespec.below_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.advance_no_dup()
            elif valuespec.above_value:
                dvcursor.position_at_above_value(valuespec.above_value)
                while dvcursor.accessible():
                    value = dvcursor.get_current_value_extract_string()
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.advance_no_dup()
            elif valuespec.from_value:
                dvcursor.position_at_from_value(valuespec.from_value)
                while dvcursor.accessible():
                    value = dvcursor.get_current_value_extract_string()
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.advance_no_dup()
            elif valuespec.to_value:
                dvcursor.position_at_first()
                while dvcursor.accessible():
                    value = dvcursor.get_current_value_extract_string()
                    if value > valuespec.to_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.advance_no_dup()
            elif valuespec.below_value:
                dvcursor.position_at_first()
                while dvcursor.accessible():
                    value = dvcursor.get_current_value_extract_string()
                    if value >= valuespec.below_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.advance_no_dup()
            else:
                dvcursor.position_at_first()
                while dvcursor.accessible():
                    value = dvcursor.get_current_value_extract_string()
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.advance_no_dup()
        finally:
            dvcursor.close_direct_value_cursor(self.file_in_group_opencontext)

    def find_values_descending(self, valuespec):
        """Yield index file group values for valuespec in descending order."""
        dvcursor = self.create_group_direct_value_cursor(
            valuespec, direction=dptapi.CURSOR_ASCENDING
        )
        try:
            dvcursor.set_option_cursor_posfail_next()
            if valuespec.above_value and valuespec.below_value:
                dvcursor.position_at_below_value(valuespec.below_value)
                while dvcursor.accessible(reverse=True):
                    value = dvcursor.get_current_value_extract_string()
                    if value <= valuespec.above_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.advance_no_dup(step=-1)
            elif valuespec.above_value and valuespec.to_value:
                dvcursor.position_at_to_value(valuespec.to_value)
                while dvcursor.accessible(reverse=True):
                    value = dvcursor.get_current_value_extract_string()
                    if value <= valuespec.above_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.advance_no_dup(step=-1)
            elif valuespec.from_value and valuespec.to_value:
                dvcursor.position_at_to_value(valuespec.to_value)
                while dvcursor.accessible(reverse=True):
                    value = dvcursor.get_current_value_extract_string()
                    if value < valuespec.from_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.advance_no_dup(step=-1)
            elif valuespec.from_value and valuespec.below_value:
                dvcursor.position_at_below_value(valuespec.below_value)
                while dvcursor.accessible(reverse=True):
                    value = dvcursor.get_current_value_extract_string()
                    if value < valuespec.from_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.advance_no_dup(step=-1)
            elif valuespec.above_value:
                dvcursor.position_at_last()
                while dvcursor.accessible(reverse=True):
                    value = dvcursor.get_current_value_extract_string()
                    if value <= valuespec.above_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.advance_no_dup(step=-1)
            elif valuespec.from_value:
                dvcursor.position_at_last()
                while dvcursor.accessible(reverse=True):
                    value = dvcursor.get_current_value_extract_string()
                    if value < valuespec.from_value:
                        break
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.advance_no_dup(step=-1)
            elif valuespec.to_value:
                dvcursor.position_at_to_value(valuespec.to_value)
                while dvcursor.accessible(reverse=True):
                    value = dvcursor.get_current_value_extract_string()
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.advance_no_dup(step=-1)
            elif valuespec.below_value:
                dvcursor.position_at_below_value(valuespec.below_value)
                while dvcursor.accessible(reverse=True):
                    value = dvcursor.get_current_value_extract_string()
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.advance_no_dup(step=-1)
            else:
                dvcursor.position_at_last()
                while dvcursor.accessible(reverse=True):
                    value = dvcursor.get_current_value_extract_string()
                    if valuespec.apply_pattern_and_set_filters_to_value(value):
                        yield value
                    dvcursor.advance_no_dup(step=-1)
        finally:
            dvcursor.close_direct_value_cursor(self.file_in_group_opencontext)

    def create_group_direct_value_cursor(
        self, valuespec, direction=dptapi.CURSOR_ASCENDING
    ):
        """Return set of direct value cursors for each file in group."""
        return GroupDVCursor(
            self.file_in_group_opencontext,
            dptapi.APIFindValuesSpecification(self.secondary[valuespec.field]),
            direction,
        )

    def get_primary_record(self, key):
        """Return (key[0], value) or None given the record number in key.

        key is tuple(<record number>, <opencontext in file group>).
        """
        if key is None:
            return None
        index, key = key
        foundset = self.file_in_group_opencontext[index].FindRecords(
            self._dbe.APIFindSpecification(self._dbe.FD_SINGLEREC, key)
        )
        try:
            rscursor = foundset.OpenCursor()
            try:
                if rscursor.Accessible():
                    return (
                        key,
                        self.join_primary_field_occurrences(
                            rscursor.AccessCurrentRecordForRead()
                        ),
                    )
                return None
            finally:
                foundset.CloseCursor(rscursor)
        finally:
            self.file_in_group_opencontext[index].DestroyRecordSet(foundset)


class GroupDVCursor:
    """Set of direct value cursors on each file in a file group."""

    def __init__(self, opencontexts, findvaluespec, direction):
        """Create dvcursor on each context in opencontexts."""
        self._dvcursors = {}
        for item, context in opencontexts.items():
            self._dvcursors[item] = context.OpenDirectValueCursor(
                findvaluespec, direction
            )
        self.__files_at_index_value = {}
        self._selected_cursor_index = None
        self._current_value = None

    @property
    def selected_cursor(self):
        """Return the selected direct value cursor for the file group."""
        return self._dvcursors[self._selected_cursor_index]

    @property
    def selected_cursor_index(self):
        """Return index of selected direct value cursor in group."""
        return self._selected_cursor_index

    def get_current_value_extract_string(self):
        """Return current value string of selected direct value cursor."""
        self._current_value = (
            self.selected_cursor.GetCurrentValue().ExtractString()
        )
        return self._current_value

    def set_option_cursor_posfail_next(self):
        """Set CURSOR_POSFAIL_NEXT for file group direct value cursors."""
        for dvcursor in self._dvcursors.values():
            dvcursor.SetOptions(dptapi.CURSOR_POSFAIL_NEXT)

    def close_direct_value_cursor(self, opencontexts):
        """Close direct value cursors on opencontexts for file group."""
        for item, context in opencontexts.items():
            context.CloseDirectValueCursor(self._dvcursors[item])

    def __get_dvcursor_initial_values(self):
        """Set initial values of file group direct value cursors."""
        files_at_index_value = self.__files_at_index_value
        files_at_index_value.clear()
        for item, dvcursor in self._dvcursors.items():
            if dvcursor.Accessible():
                value = dvcursor.GetCurrentValue().ExtractString()
                files_at_index_value.setdefault(value, set()).add(item)

    def position_at_above_value(self, above_value):
        """Position all direct value cursors above above_value."""
        api_field_value = dptapi.APIFieldValue(above_value)
        for dvcursor in self._dvcursors.values():
            dvcursor.SetOptions(dptapi.CURSOR_POSFAIL_NEXT)
            dvcursor.SetPosition(api_field_value)
            dvcursor.SetOptions(dptapi.CURSOR_DEFOPTS)
            if dvcursor.Accessible():
                if dvcursor.GetCurrentValue().ExtractString() == above_value:
                    dvcursor.Advance()
        self.__get_dvcursor_initial_values()

    def position_at_from_value(self, from_value):
        """Position all direct value cursors at from_value."""
        api_field_value = dptapi.APIFieldValue(from_value)
        for dvcursor in self._dvcursors.values():
            dvcursor.SetPosition(api_field_value)
        self.__get_dvcursor_initial_values()

    def position_at_first(self):
        """Position all direct value cursors at first value."""
        for dvcursor in self._dvcursors.values():
            dvcursor.GotoFirst()
        self.__get_dvcursor_initial_values()

    def position_at_below_value(self, below_value):
        """Position all direct value cursors below below_value."""
        api_field_value = dptapi.APIFieldValue(below_value)
        for dvcursor in self._dvcursors.values():
            dvcursor.SetOptions(dptapi.CURSOR_POSFAIL_PREV)
            dvcursor.SetPosition(api_field_value)
            dvcursor.SetOptions(dptapi.CURSOR_DEFOPTS)
            if dvcursor.Accessible():
                if dvcursor.GetCurrentValue().ExtractString() >= below_value:
                    dvcursor.Advance(-1)
        self.__get_dvcursor_initial_values()

    def position_at_to_value(self, to_value):
        """Position all direct value cursors at to_value."""
        api_field_value = dptapi.APIFieldValue(to_value)
        for dvcursor in self._dvcursors.values():
            dvcursor.SetPosition(api_field_value)
            if dvcursor.Accessible():
                if dvcursor.GetCurrentValue().ExtractString() > to_value:
                    dvcursor.Advance(-1)
        self.__get_dvcursor_initial_values()

    def position_at_last(self):
        """Position all direct value cursors at last value."""
        for dvcursor in self._dvcursors.values():
            dvcursor.GotoLast()
        self.__get_dvcursor_initial_values()

    def set_restriction_lo_limit(self, fieldvalue, include):
        """Set low limit for file group direct value cursors."""
        for dvcursor in self._dvcursors.values():
            dvcursor.SetRestriction_LoLimit(fieldvalue, include)

    def set_position(self, fieldvalue):
        """Position all direct value cursors at fieldvalue.

        fieldvlue must be a dptapi.APIFieldValue instance.

        """
        for dvcursor in self._dvcursors.values():
            dvcursor.SetOptions(dptapi.CURSOR_POSFAIL_REMAIN)
            dvcursor.SetPosition(fieldvalue)
            dvcursor.SetOptions(dptapi.CURSOR_DEFOPTS)
        self.__get_dvcursor_initial_values()

    def set_restriction_pattern(self, pattern):
        """Set pattern for file group direct value cursors."""
        for dvcursor in self._dvcursors.values():
            dvcursor.SetRestriction_Pattern(pattern)

    def accessible(self, reverse=False):
        """Select first accessible cursor in order and return status.

        status is True if a cursor is found or False if not.

        reverse is passed as reverse argument to sorted().

        """
        dvcursors = self._dvcursors
        files_at_index_value = self.__files_at_index_value
        values = sorted(files_at_index_value, reverse=reverse)
        for value in values:
            for item in sorted(files_at_index_value[value], reverse=reverse):
                if dvcursors[item].Accessible():
                    self._selected_cursor_index = item
                    return True
        self._selected_cursor_index = None
        return False

    def advance(self, step=1):
        """Advance the direct value cursors at the current value by step.

        Each value is selected for each of the files which have references
        by the value.  See advance_no_dup() for alternative.

        Any direct value cursors which become inaccessible while advancing
        are dropped from the dict of cursors by value.  These remain in
        the full dict for eventual closure.

        """
        if step > 0:
            self.position_at_above_value(self._current_value)
        elif step < 0:
            self.position_at_below_value(self._current_value)
        else:
            self.set_position(self._current_value)

    def advance_no_dup(self, step=1):
        """Advance the direct value cursors at the current value by step.

        Each value is selected once ignoring the number of files which
        have references by the value.  See advance() for alternative.

        Any direct value cursors which become inaccessible while advancing
        are dropped from the dict of cursors by value.  These remain in
        the full dict for eventual closure.

        """
        dvcursors = self._dvcursors
        files_at_index_value = self.__files_at_index_value
        current_value_dvcursors = files_at_index_value.pop(self._current_value)
        for item in current_value_dvcursors:
            dvcursor = dvcursors[item]
            if dvcursor.Accessible():
                dvcursor.Advance(step)
                if dvcursor.Accessible():
                    value = dvcursor.GetCurrentValue().ExtractString()
                    files_at_index_value.setdefault(value, set()).add(item)

    def get_filenames_at_index_value(self, value):
        """Return short names of group files currently at index value."""
        return self.__files_at_index_value[value]


class Cursor(cursor.Cursor):
    """Define bsddb3 style cursor methods on a DPT file.

    Primary and secondary database, and others, should be read as the Berkeley
    DB usage.  This class emulates interaction with a Berkeley DB database via
    the Python bsddb3 module.

    APIRecordSetCursor is used to emulate Berkeley DB primary database access.

    APIDirectValueCursor is used to emulate Berkeley DB secondary database
    access, with the help of sn APIRecordSetCursor created for each key of the
    secondary database as required.

    The _CursorDPT class handles the details.

    """

    def __init__(self, dptdb, fieldname=None, keyrange=None, recordset=None):
        """Create an APIRecordSetCursor or an APIDirectValueCursor.

        An APIRecordSetCursor is created if fieldname is an unordered field.
        An APIDirectValueCursor is created if fieldname is an ordered field.
        keyrange is ignored at present
        recordset is a found set or list used as a starting point instead of
        the default all records on file.

        """
        super().__init__(dptdb)

        # Delay cursor creation till first use so next() and prev() can default
        # to first() and last() if cursor not initialized.
        # The c++ code supporting dptdb.dptapi OpenCursor() calls assumes the
        # new cursor should be positioned at the first record.
        # self._cursor == False means not yet created.
        # self._cursor == None means closed and not usable.
        self._fieldname = fieldname
        self._keyrange = keyrange
        self.recordset = recordset
        self._cursor = False

    def close(self):
        """Close the cursors implementing ordered access to records."""
        # Allow for False meaning not yet used.
        if self._cursor is False:
            self._cursor = None
            self.set_partial_key(None)
        elif self._cursor is not None:
            super().close()
        self._fieldname = None
        self._keyrange = None
        self.recordset = None

    # Allow for False meaning not yet used.
    def _create_cursor(self):
        """Create cursor if not yet created."""
        if self._cursor is False:
            fieldname = self._dbset.dpt_field_names.get(
                self._fieldname, self._dbset.primary
            )
            if fieldname == self._dbset.primary:
                if self._dbset.opencontext.IsGroupContext():
                    self._cursor = _CursorGroupRecordSet(
                        self._dbset.file_in_group_opencontext,
                        self._dbset.opencontext,
                        fieldname,
                        self._dbset.primary,
                        keyrange=self._keyrange,
                        recordset=self.recordset,
                    )
                else:
                    self._cursor = _CursorRecordSet(
                        self._dbset.opencontext,
                        fieldname,
                        self._dbset.primary,
                        keyrange=self._keyrange,
                        recordset=self.recordset,
                    )
            elif not self._dbset.opencontext.IsGroupContext():
                self._cursor = _CursorDirectValueRecordSet(
                    self._dbset.opencontext,
                    fieldname,
                    self._dbset.primary,
                    keyrange=self._keyrange,
                    recordset=self.recordset,
                )
            else:
                self._cursor = _CursorGroupDirectValueRecordSet(
                    self._dbset.file_in_group_opencontext,
                    self._dbset.opencontext,
                    fieldname,
                    self._dbset.primary,
                    keyrange=self._keyrange,
                    recordset=self.recordset,
                )

    def count_records(self):
        """Return record count."""
        if self.get_partial() is False:
            return 0

        # Allow for False meaning not yet used.
        self._create_cursor()

        if self.get_partial() is not None:
            return self._cursor.count_records(
                partial=self.get_converted_partial_with_wildcard()
            )
        return self._cursor.count_records()

    def first(self):
        """Return first record taking partial key into account."""
        if self.get_partial() is False:
            return None

        # Allow for False meaning not yet used.
        self._create_cursor()

        if self.get_partial() is None:
            return self._get_record(self._cursor.first())
        return self.nearest(self.get_partial())

    def get_position_of_record(self, record=None):
        """Return position of record in file or 0 (zero)."""
        if record is None:
            return 0

        # Allow for False meaning not yet used.
        self._create_cursor()

        if self.get_partial() is not None:
            return self._cursor.get_position_of_record(
                record, partial=self.get_converted_partial_with_wildcard()
            )
        return self._cursor.get_position_of_record(record)

    def get_record_at_position(self, position=None):
        """Return record for positionth record in file or None."""
        if position is None:
            return None

        # Allow for False meaning not yet used.
        self._create_cursor()

        if self.get_partial() is not None:
            return self._cursor.get_record_at_position(
                position=position,
                partial=self.get_converted_partial_with_wildcard(),
            )
        return self._cursor.get_record_at_position(position=position)

    def last(self):
        """Return last record taking partial key into account."""
        if self.get_partial() is False:
            return None

        # Allow for False meaning not yet used.
        self._create_cursor()

        if self.get_partial() is None:
            return self._get_record(self._cursor.last())
        chars = list(self.get_partial())
        fieldvalue = dptapi.APIFieldValue()
        while True:
            try:
                chars[-1] = chr(ord(chars[-1]) + 1)
            except ValueError:
                chars.pop()
                if not chars:
                    return self._get_record(self._cursor.last())
                continue
            fieldvalue.Assign("".join(chars))
            self._cursor.dvcursor.SetOptions(dptapi.CURSOR_POSFAIL_NEXT)
            self._cursor.dvcursor.SetPosition(fieldvalue)
            self._cursor.dvcursor.SetOptions(dptapi.CURSOR_DEFOPTS)
            if self._cursor.dvcursor.Accessible():
                return self.prev()
            return self._get_record(self._cursor.last())

    def set_partial_key(self, partial):
        """Set partial key to constrain range of key values returned."""
        self._partial = partial

    def _get_record(self, record):
        # Return record matching key or partial key or None if no match.
        if self.get_partial() is False:
            return None
        if self.get_partial() is not None:
            try:
                # key, value = record
                if not record[0].startswith(self.get_converted_partial()):
                    return None
            except TypeError:
                if record is not None:
                    raise
                return None
        return record

    def nearest(self, key):
        """Return nearest record taking partial key into account."""
        # Allow for False meaning not yet used.
        self._create_cursor()

        return self._get_record(self._cursor.set_range(key))

    def next(self):
        """Return next record taking partial key into account."""
        # Allow for False meaning not yet used.
        if self._cursor is False:
            return self.first()

        return self._get_record(self._cursor.next())

    def prev(self):
        """Return previous record taking partial key into account."""
        # Allow for False meaning not yet used.
        if self._cursor is False:
            return self.last()

        return self._get_record(self._cursor.prev())

    def refresh_recordset(self, instance=None):
        """Refresh records for datagrid access after database update.

        Ignore instance because DPT always rebuilds the entire record set.

        It is possible to distinguish between Lists, which could be modified
        here, and Record Sets which are immutable and must be discarded and
        recalculated.

        """
        # Cannot know how to regenerate recordset argument in __init__() call.
        if self.recordset is not None:
            return
        # Allow for False meaning not yet used.
        self._create_cursor()

        if self._cursor:
            self._cursor.refresh_recordset_keep_position()

    def setat(self, record):
        """Position cursor at record. Then return current record (or None).

        Words used in bsddb3 (Python) to describe set and set_both say
        (key,value) is returned while Berkeley DB description seems to
        say that value is returned by the corresponding C functions.
        Do not know if there is a difference to go with the words but
        bsddb3 works as specified.

        """
        if self.get_partial() is False:
            return None
        key, value = record
        if self.get_partial() is not None:
            if not key.startswith(self.get_converted_partial()):
                return None

        # Allow for False meaning not yet used.
        self._create_cursor()

        if isinstance(self._cursor, _CursorRecordSet):
            return self._get_record(self._cursor.set(key))
        return self._get_record(self._cursor.set_both(key, value))

    def get_converted_partial(self):
        """Return self._partial as it would be held on database."""
        return self._partial

    def get_partial_with_wildcard(self):
        """Return self._partial with wildcard suffix appended."""
        raise DatabaseError("get_partial_with_wildcard not implemented")

    def get_converted_partial_with_wildcard(self):
        """Return converted self._partial with wildcard suffix appended."""
        return "".join(
            (
                "".join([DPT_PATTERN_CHARS.get(c, c) for c in self._partial]),
                "*",
            )
        )

    def get_unique_primary_for_index_key(self, key):
        """Return record reference on primary table given key on index."""
        # Allow for False meaning not yet used.
        self._create_cursor()

        return self._cursor.get_unique_primary_for_index_key(key)


# This is the DPT version of the cursor used in other database interfaces
# when emulating the recordset idea, not a cursor returned by the OpenCursor()
# method of a DPT recordset.
# Only reference in appsuites is in create_recordset_cursor() in dptbase, the
# source of this module.
class RecordsetCursorDPT(Cursor):
    """Provide a bsddb3 style cursor for a recordset of arbitrary records.

    The cursor does not support partial keys because the records in the
    recordset do not have an implied order (apart from the accidential order
    of existence on the database).

    """

    def set_partial_key(self, partial):
        """Set partial key to None.  Always.

        Always set to None because the record set or list should be trimmed
        to the required records before passing to the cursor.

        """
        # See comments in _CursorDPT class definition for reasons why _partial
        # is now constrained to be None always. Originally a design choice.
        super().set_partial_key(None)


# Only reference in appsuites is in create_recordsetlist_cursor() in dptbase,
# the source of this module.
class RecordsetListCursorDPT(Cursor):
    """A Cursor cursor with partial keys disabled.

    If a subset of the records on self.recordset is needed do more Finds
    to get the subset and pass this to the cursor.

    Likely to become an independent cursor since the direct value set
    option of Cursor is irrelevant.

    """

    def __init__(self, dptdb, fieldname, keyrange=None, recordset=None):
        """Create a Cursor cursor with partial keys disabled.

        Detail of managing cursors on all the record sets in recordset are
        to be determiined.

        """
        super().__init__(
            dptdb, fieldname, keyrange=keyrange, recordset=recordset[None]
        )

    def set_partial_key(self, partial):
        """Set partial key to None.  Always.

        Always set to None because the record set or list should be trimmed
        to the required records before passing to the cursor.

        """
        super().set_partial_key(None)


# Attempt to cope with dptdb being an APIRecordSet rather than a DPTRecord.
# DPT field names are not readily available from APIRecordSet, primary name in
# particular.
# Replacing _CursorDPT by _CursorRS and _CursorDV introduces problems scrolling
# at edge of record set and positing slider id scrollbars for sorted lists.
# Add filename to arguments passed to _CursorDPT
class _CursorDPT:
    """An APIRecordSetCursor or APIDirectValueCursor on a record set.

    A cursor implemented using either a DPT record set cursor for access in
    record number order or one of these managed by a DPT direct value cursor
    for access on an ordered index field.

    This class and its methods support the Cursor class in this module and may
    not be appropriate in other contexts.
    """

    def __init__(
        self,
        dptdb,
        dptfieldname,
        dptprimaryfieldname,
        keyrange=None,
    ):
        del keyrange

        # Introduction of DataClient.refresh_cursor method in solentware_grid
        # package may force _foundset to be implementaed as a list to avoid
        # time problems positioning cursor somewhere in a large foundset.
        self._rscursor = None

        # self._foundset is over-used but currently safe and resolving this
        # makes _delete_foundset_on_close_cursor redundant. Safe because
        # self._partial in RecordsetCursorDPT instances is None always.
        # self._foundset must be this instance's scratch set and a separate
        # permanent reference for recordset, if not None, kept for use by
        # foundset_all_records and similar methods.
        self._foundset = None

        self._delete_foundset_on_close_cursor = True
        if not isinstance(dptdb, dptapi.APIDatabaseFileContext):
            msg = " ".join(
                [
                    "The dptdb argument must be a",
                    dptapi.APIDatabaseFileContext.__name__,
                    "instance.",
                ]
            )
            raise DatabaseError(msg)
        self.dptdb = dptdb
        self.dptfieldname = dptfieldname
        self._dptprimaryfieldname = dptprimaryfieldname

    @property
    def table_connection(self):
        """Return OpenContext, or tuple of OpenContexts for file group."""
        return self.dptdb

    @property
    def primary(self):
        """Return primary field name.

        This field contains the record data and has to be passed to
        foundsets or lists created by this cursor.  The _DPTFoundSet
        and _DPTRecordList classes require this to be in an attribute
        named 'primary'.

        """
        return self._dptprimaryfieldname

    def __del__(self):
        self.close()

    def close(self):
        """Close the cursor."""
        if self._foundset:
            if self._foundset.recordset and self._rscursor:
                self._foundset.recordset.CloseCursor(self._rscursor)
            if self._delete_foundset_on_close_cursor:
                self._foundset.close()
        self._rscursor = None
        self._foundset = None
        self.dptdb = None

    def _get_keep_position_key(self):
        """Return foundset key at which cursor should be repositioned."""
        if self._foundset:
            key = self._get_record_key(self._rscursor)
            self._foundset.recordset.CloseCursor(self._rscursor)
            self._foundset.close()
        else:
            key = None
        return key

    def _refresh_recordset_keep_position_file(self, key):
        """Rebuild recordset and retain current cursor position."""
        self._rscursor = self._foundset.recordset.OpenCursor()
        rscursor = self._rscursor
        rscursor.GotoLast()
        if key is None:
            return
        last = rscursor.LastAdvancedRecNum()
        rscursor.GotoFirst()
        first = rscursor.LastAdvancedRecNum()
        if (first + last) < key * 2:
            rscursor.GotoLast()
            adv = -1
            while rscursor.Accessible():
                if key <= rscursor.LastAdvancedRecNum():
                    return
                rscursor.Advance(adv)
            self._foundset.recordset.CloseCursor(rscursor)
            self._rscursor = self._foundset.OpenCursor()
            self._rscursor.GotoFirst()
        else:
            adv = 1
            while rscursor.Accessible():
                if key >= rscursor.LastAdvancedRecNum():
                    return
                rscursor.Advance(adv)
            self._foundset.recordset.CloseCursor(rscursor)
            self._rscursor = self._foundset.OpenCursor()
            self._rscursor.GotoLast()

    def _refresh_recordset_keep_position_group(self, key):
        """Rebuild recordset and retain current cursor position."""
        self._rscursor = self._foundset.recordset.OpenCursor()
        rscursor = self._rscursor
        rscursor.GotoLast()
        if key is None:
            return
        target_context, target_recnum = key
        while True:
            if not rscursor.Accessible():
                self._foundset.recordset.CloseCursor(rscursor)
                self._rscursor = self._foundset.OpenCursor()
                self._rscursor.GotoFirst()
                return
            last = rscursor.LastAdvancedFileContext().GetShortName()
            if target_context == last:
                break
            if target_context < last:
                return
            # Quicker to count file records and advance by that?
            rscursor.Advance(-1)
        while True:
            if not rscursor.Accessible():
                self._foundset.recordset.CloseCursor(rscursor)
                self._rscursor = self._foundset.OpenCursor()
                self._rscursor.GotoFirst()
                return
            if target_recnum <= rscursor.LastAdvancedRecNum():
                return
            rscursor.Advance(-1)
        self._foundset.recordset.CloseCursor(rscursor)
        self._rscursor = self._foundset.OpenCursor()
        self._rscursor.GotoFirst()

    def set(self, key):
        """Set cursor position at key and return record.

        key is a record number.
        """
        rscursor = self._rscursor
        try:
            pos = self._get_record_key(rscursor)
            if pos > key:
                adv = -1
            else:  # adv will not be used if key == pos.
                adv = 1
            while rscursor.Accessible():
                if key == self._get_record_key(rscursor):
                    record = self._rscursor.AccessCurrentRecordForRead()
                    return (key, self.join_primary_field_occs(record))
                rscursor.Advance(adv)
        except AttributeError:
            if rscursor is None:
                return None
            raise

        return None

    def _foundset_all_records(self):
        return new_dptfoundset(
            self,
            dptapi.APIFindSpecification(
                self.dptfieldname,
                dptapi.FD_ALLRECS,
                dptapi.APIFieldValue(""),
            ),
        )

    def _foundset_field_equals_value(self, value):
        if isinstance(value, dptapi.APIFieldValue):
            return new_dptfoundset(
                self,
                dptapi.APIFindSpecification(
                    self.dptfieldname, dptapi.FD_EQ, value
                ),
            )
        return new_dptfoundset(
            self,
            dptapi.APIFindSpecification(
                self.dptfieldname,
                dptapi.FD_EQ,
                dptapi.APIFieldValue(value),
            ),
        )

    def _foundset_record_number(self, recnum):
        return new_dptfoundset(
            self,
            dptapi.APIFindSpecification(dptapi.FD_SINGLEREC, recnum),
        )

    def _foundset_records_before_record_number(self, recnum):
        return new_dptfoundset(
            self,
            dptapi.APIFindSpecification(dptapi.FD_NOT_POINT, recnum),
        )

    def _foundset_records_not_before_record_number(self, recnum):
        return new_dptfoundset(
            self,
            dptapi.APIFindSpecification(dptapi.FD_POINT, recnum),
        )

    def _foundset_recordset_before_record_number(self, recnum, recordset):
        return new_dptfoundset(
            self,
            dptapi.APIFindSpecification(dptapi.FD_NOT_POINT, recnum),
            recordset.recordset,
        )

    def foundset_all_records(self):
        """Return _DPTFoundSet containg all records."""
        if self._delete_foundset_on_close_cursor:
            return self._foundset_all_records()
        return new_dptfoundset(
            self,
            dptapi.APIFindSpecification(
                self.dptfieldname,
                dptapi.FD_ALLRECS,
                dptapi.APIFieldValue(""),
            ),
            self._foundset.recordset,
        )

    def foundset_field_equals_value(self, value):
        """Return _DPTFoundSet of records with field occurrence value.

        The field name is in self.dptfieldname and the field should be
        an ordered invisible field.
        """
        if self._delete_foundset_on_close_cursor:
            return self._foundset_field_equals_value(value)
        return new_dptfoundset(
            self,
            dptapi.APIFindSpecification(
                self.dptfieldname,
                dptapi.FD_EQ,
                dptapi.APIFieldValue(value),
            ),
            self._foundset.recordset,
        )

    def foundset_record_number(self, recnum):
        """Return _DPTFoundSet of record whose record number is recnum."""
        if self._delete_foundset_on_close_cursor:
            return self._foundset_record_number(recnum)
        return new_dptfoundset(
            self,
            dptapi.APIFindSpecification(dptapi.FD_SINGLEREC, recnum),
            self._foundset.recordset,
        )

    def foundset_records_before_record_number(self, recnum):
        """Return _DPTFoundSet of records before recnum."""
        if self._delete_foundset_on_close_cursor:
            return self._foundset_records_before_record_number(recnum)
        return new_dptfoundset(
            self,
            dptapi.APIFindSpecification(dptapi.FD_NOT_POINT, recnum),
            self._foundset.recordset,
        )

    def foundset_records_not_before_record_number(self, recnum):
        """Return _DPTFoundSet of records not before recnum."""
        if self._delete_foundset_on_close_cursor:
            return self._foundset_records_not_before_record_number(recnum)
        return new_dptfoundset(
            self,
            dptapi.APIFindSpecification(dptapi.FD_POINT, recnum),
            self._foundset.recordset,
        )

    def foundset_recordset_before_record_number(self, recnum, recordset):
        """Return _DPTFoundSet of records in recordset before recnum."""
        if self._delete_foundset_on_close_cursor:
            return self._foundset_recordset_before_record_number(
                recnum, recordset
            )
        return new_dptfoundset(
            self,
            dptapi.APIFindSpecification(dptapi.FD_NOT_POINT, recnum),
            recordset.recordset,
        )

    def join_primary_field_occs(self, record):
        """Return concatenated occurrences of primary field."""
        advance = record.AdvanceToNextFVPair
        fieldocc = record.LastAdvancedFieldName
        valueocc = record.LastAdvancedFieldValue
        primary = self._dptprimaryfieldname
        value = []
        while advance():
            if fieldocc() == primary:
                value.append(valueocc().ExtractString())
        return "".join(value) or repr("")

    def _get_record_key(self, rscursor):
        """Return the last advanced record identifier.

        This method is overridden in _CursorGroup*RecordSet classes.
        """
        return rscursor.LastAdvancedRecNum()


class _CursorRecordSet(_CursorDPT):
    """An APIRecordSetCursor on a record set.

    A cursor implemented as a DPT record set cursor for access in record
    number order.

    This class and its methods support the Cursor class in this module and may
    not be appropriate in other contexts.
    """

    def __init__(self, *args, recordset=None, **kwargs):
        """Delegate to superclass then do recordset cursor setup."""
        super().__init__(*args, **kwargs)
        if self._dptprimaryfieldname != self.dptfieldname:
            raise DatabaseError(
                "Cannot create RecordSet cursor for ordered field"
            )
        if recordset:
            self._foundset = recordset
            self._delete_foundset_on_close_cursor = False
        else:
            self._foundset = self.foundset_all_records()
        self._rscursor = self._foundset.recordset.OpenCursor()

    def first(self):
        """Position cursor at first record and return it."""
        rscursor = self._rscursor
        try:
            rscursor.GotoFirst()
            if not rscursor.Accessible():
                return None
            record = rscursor.AccessCurrentRecordForRead()
            return (
                self._get_record_key(rscursor),
                self.join_primary_field_occs(record),
            )
        except AttributeError:
            if rscursor is None:
                return None
            raise

    def last(self):
        """Position cursor at last record and return it."""
        rscursor = self._rscursor
        try:
            rscursor.GotoLast()
            if not rscursor.Accessible():
                return None
            record = rscursor.AccessCurrentRecordForRead()
            return (
                self._get_record_key(rscursor),
                self.join_primary_field_occs(record),
            )
        except AttributeError:
            if rscursor is None:
                return None
            raise

    def next(self):
        """Position cursor at next record and return it."""
        rscursor = self._rscursor
        try:
            rscursor.Advance(1)
            if rscursor.Accessible():
                record = rscursor.AccessCurrentRecordForRead()
                return (
                    self._get_record_key(rscursor),
                    self.join_primary_field_occs(record),
                )
        except AttributeError:
            if rscursor is None:
                return None
            raise
        # No more records on record set cursor.
        self._foundset.recordset.CloseCursor(self._rscursor)
        rscursor = self._foundset.recordset.OpenCursor()
        if rscursor.Accessible():
            rscursor.GotoLast()
            self._rscursor = rscursor
        else:
            self._foundset.recordset.CloseCursor(rscursor)
            self._rscursor = None

        return None

    def prev(self):
        """Position cursor at previous record and return it."""
        rscursor = self._rscursor
        try:
            rscursor.Advance(-1)
            if rscursor.Accessible():
                record = rscursor.AccessCurrentRecordForRead()
                return (
                    self._get_record_key(rscursor),
                    self.join_primary_field_occs(record),
                )
        except AttributeError:
            if rscursor is None:
                return None
            raise
        # No more records on record set cursor.
        self._foundset.recordset.CloseCursor(self._rscursor)
        rscursor = self._foundset.recordset.OpenCursor()
        if rscursor.Accessible():
            self._rscursor = rscursor
        else:
            self._foundset.recordset.CloseCursor(rscursor)
            self._rscursor = None

        return None

    def refresh_recordset_keep_position(self):
        """Rebuild recordset and retain current cursor position.

        Record insertion, deletion, or amendment, may have changed the
        set of records which should be on the foundset.  Reset the
        cursor as close as possible to it's current position in the
        new record population.
        """
        # Cannot know how to regenerate recordset argument in __init__() call.
        if not self._delete_foundset_on_close_cursor:
            return
        key = self._get_keep_position_key()
        self._foundset = self.foundset_all_records()
        self._refresh_recordset_keep_position_file(key)

    def set_range(self, key):
        """Restrict cursor to key range and return first matching record.

        Subsequent cursor operations are limited to field occurrences
        whose value starts with key.
        """
        return self.set(key)

    def count_records(self, partial=None):
        """Return record count."""
        del partial
        foundset = self.foundset_all_records()
        count = foundset.recordset.Count()
        foundset.close()
        return count

    def get_position_of_record(self, record, partial=None):
        """Return position of record in file or 0 (zero)."""
        del partial
        foundset = self.foundset_records_before_record_number(record[0])
        count = foundset.recordset.Count()
        foundset.close()
        return count + 1

    def get_record_at_position(self, position=None, partial=None):
        """Return record for positionth record in file or None."""
        del partial
        foundset = self.foundset_all_records()
        try:
            recordcount = foundset.recordset.Count()
            if position >= recordcount:
                return None
            if position + recordcount < 0:
                return None
            if position < 0:
                position += recordcount
                if position * 2 > recordcount:
                    direction = -1
                    position += recordcount
                else:
                    direction = 1
            else:
                direction = 1
            offset = 1
            rscursor = foundset.recordset.OpenCursor()
            try:
                if direction > 0:
                    rscursor.GotoFirst()
                else:
                    rscursor.GotoLast()
                while offset <= position:
                    if not rscursor.Accessible():
                        return None
                    offset += 1
                    rscursor.Advance(direction)
                if not rscursor.Accessible():
                    return None
                current = rscursor.AccessCurrentRecordForRead()
                return (
                    self._get_record_key(rscursor),
                    self.join_primary_field_occs(current),
                )
            finally:
                foundset.recordset.CloseCursor(rscursor)
        finally:
            foundset.close()


class _CursorGroupRecordSet(_CursorRecordSet):
    """An APIRecordSetCursor on a record set for a group.

    A cursor implemented as a DPT record set cursor for access in record
    number order.

    This class and its methods support the Cursor class in this module and may
    not be appropriate in other contexts.
    """

    def __init__(self, group_contexts, *args, **kwargs):
        """Delegate to superclass then do group recordset cursor setup."""
        super().__init__(*args, **kwargs)
        for item in group_contexts.values():
            if not isinstance(item, dptapi.APIDatabaseFileContext):
                msg = " ".join(
                    [
                        "The group_contexts argument must be an iterable of",
                        dptapi.APIDatabaseFileContext.__name__,
                        "instances.",
                    ]
                )
                raise DatabaseError(msg)
        self._group_contexts = group_contexts

    def _get_record_key(self, rscursor):
        """Override and return the last advanced record identifier."""
        return (
            rscursor.LastAdvancedFileContext().GetShortName(),
            rscursor.LastAdvancedRecNum(),
        )

    def get_position_of_record(self, record, partial=None):
        """Override and return position of record in file or 0 (zero)."""
        del partial
        recordname = record[0][0]
        count = 0
        for name, context in sorted(self._group_contexts.items()):
            if name < recordname:
                foundset = context.FindRecords(
                    dptapi.APIFindSpecification(
                        self.dptfieldname,
                        dptapi.FD_ALLRECS,
                        dptapi.APIFieldValue(""),
                    )
                )
                try:
                    count += foundset.Count()
                finally:
                    context.DestroyRecordSet(foundset)
            elif name == recordname:
                foundset = context.FindRecords(
                    dptapi.APIFindSpecification(
                        dptapi.FD_NOT_POINT, record[0][1]
                    )
                )
                try:
                    count += foundset.Count()
                finally:
                    context.DestroyRecordSet(foundset)
                return count + 1
        return 0

    def refresh_recordset_keep_position(self):
        """Rebuild recordset and retain current cursor position.

        Record insertion, deletion, or amendment, may have changed the
        set of records which should be on the foundset.  Reset the
        cursor as close as possible to it's current position in the
        new record population.
        """
        # Cannot know how to regenerate recordset argument in __init__() call.
        if not self._delete_foundset_on_close_cursor:
            return
        key = self._get_keep_position_key()
        self._foundset = self.foundset_all_records()
        self._refresh_recordset_keep_position_group(key)


class _CursorDirectValueRecordSet(_CursorDPT):
    """An APIDirectValueCursor managing a APIRecordSetCursor on a record set.

    A cursor implemented as a DPT record set cursor for access in record
    number order managed by a DPT direct value cursor for access on an
    ordered index field.

    This class and its methods support the Cursor class in this module and may
    not be appropriate in other contexts.
    """

    def __init__(self, *args, recordset=None, **kwargs):
        """Delegate to superclass then do direct value cursor setup."""
        super().__init__(*args, **kwargs)
        if self._dptprimaryfieldname == self.dptfieldname:
            raise DatabaseError(
                "Cannot create Direct Value cursor for non-ordered field"
            )
        if recordset is not None:
            raise DatabaseError(
                self.__class__.__name__
                + " does not support arbitrary recordsets"
            )

        # A record set cursor managed by a direct value cursor.
        self.dvcursor = self.dptdb.OpenDirectValueCursor(
            dptapi.APIFindValuesSpecification(self.dptfieldname)
        )
        self.dvcursor.SetDirection(dptapi.CURSOR_ASCENDING)
        self._first_by_value()

    def close(self):
        """Close the cursor."""
        if self.dvcursor:
            self.dptdb.CloseDirectValueCursor(self.dvcursor)
        self.dvcursor = None
        super().close()

    def first(self):
        """Position cursor at first record and return it."""
        if self.dvcursor is None:
            return None
        self._new_value_context()
        self._first_by_value()
        return (
            self.dvcursor.GetCurrentValue().ExtractString(),
            self._rscursor.LastAdvancedRecNum(),
        )

    def last(self):
        """Position cursor at last record and return it."""
        if self.dvcursor is None:
            return None
        self._new_value_context()
        self._last_by_value()
        return (
            self.dvcursor.GetCurrentValue().ExtractString(),
            self._rscursor.LastAdvancedRecNum(),
        )

    def next(self):
        """Position cursor at next record and return it."""
        dvcursor = self.dvcursor
        rscursor = self._rscursor
        try:
            rscursor.Advance(1)
            if rscursor.Accessible():
                return (
                    dvcursor.GetCurrentValue().ExtractString(),
                    rscursor.LastAdvancedRecNum(),
                )
        except AttributeError:
            if rscursor is None:
                return None
            raise
        while not rscursor.Accessible():
            self.dvcursor.Advance(1)
            if not self.dvcursor.Accessible():
                break
            self._foundset.recordset.CloseCursor(rscursor)
            self._foundset.close()
            self._foundset = self.foundset_field_equals_value(
                dvcursor.GetCurrentValue()
            )
            self._rscursor = self._foundset.recordset.OpenCursor()
            rscursor = self._rscursor
            if rscursor.Accessible():
                return (
                    dvcursor.GetCurrentValue().ExtractString(),
                    rscursor.LastAdvancedRecNum(),
                )
        # No more records for current position of direct value cursor
        self._new_value_context()
        self._last_by_value()

        return None

    def prev(self):
        """Position cursor at previous record and return it."""
        dvcursor = self.dvcursor
        rscursor = self._rscursor
        try:
            rscursor.Advance(-1)
            if rscursor.Accessible():
                return (
                    dvcursor.GetCurrentValue().ExtractString(),
                    rscursor.LastAdvancedRecNum(),
                )
        except AttributeError:
            if rscursor is None:
                return None
            raise
        while not rscursor.Accessible():
            self.dvcursor.Advance(-1)
            if not self.dvcursor.Accessible():
                break
            self._foundset.recordset.CloseCursor(rscursor)
            self._foundset.close()
            self._foundset = self.foundset_field_equals_value(
                dvcursor.GetCurrentValue()
            )
            self._rscursor = self._foundset.recordset.OpenCursor()
            rscursor = self._rscursor
            rscursor.GotoLast()
            if rscursor.Accessible():
                return (
                    dvcursor.GetCurrentValue().ExtractString(),
                    rscursor.LastAdvancedRecNum(),
                )
        # No more records for current position of direct value cursor
        self._new_value_context()
        self._first_by_value()

        return None

    def refresh_recordset_keep_position(self):
        """Rebuild recordset and retain current cursor position.

        Record insertion, deletion, or amendment, may have changed the
        set of records which should be on the foundset.  Reset the
        cursor as close as possible to it's current position in the
        new record population.
        """
        key = self._get_keep_position_key()
        if self.dvcursor is not None:
            self._foundset = self.foundset_field_equals_value(
                self.dvcursor.GetCurrentValue()
            )
        else:
            self.dvcursor = self.dptdb.OpenDirectValueCursor(
                dptapi.APIFindValuesSpecification(self.dptfieldname)
            )
            self.dvcursor.SetDirection(dptapi.CURSOR_ASCENDING)
            self._first_by_value()
            if self._foundset is None:
                return
        self._refresh_recordset_keep_position_file(key)

    def set_range(self, key):
        """Restrict cursor to key range and return first matching record.

        Subsequent cursor operations are limited to field occurrences
        whose value starts with key.

        """
        dvcursor = self.dvcursor
        try:
            fieldvalue = dptapi.APIFieldValue()
            fieldvalue.Assign(key)
            dvcursor.SetRestriction_LoLimit(fieldvalue, True)
            dvcursor.GotoFirst()
        except AttributeError:
            if dvcursor is None:
                return None
            raise

        while dvcursor.Accessible():
            self._foundset.recordset.CloseCursor(self._rscursor)
            self._foundset.close()
            self._foundset = self.foundset_field_equals_value(
                dvcursor.GetCurrentValue()
            )
            self._rscursor = self._foundset.recordset.OpenCursor()
            if self._rscursor.Accessible():
                return (
                    self.dvcursor.GetCurrentValue().ExtractString(),
                    self._rscursor.LastAdvancedRecNum(),
                )
            dvcursor.Advance(1)

        # Run off end available records.
        self._new_value_context()
        self._last_by_value()

        return None

    def set_both(self, key, value):
        """Position cursor at key and value and return record.

        key is the value of the field which fits the search.
        value is the record number of the record which fits the search.
        """
        fieldname = self.dptfieldname
        context = self.dptdb
        fieldvalue = dptapi.APIFieldValue(key)
        dvcursor = context.OpenDirectValueCursor(
            dptapi.APIFindValuesSpecification(fieldname),
            dptapi.CURSOR_ASCENDING,
        )
        try:
            dvcursor.AdoptPositionFrom(self.dvcursor)
            dvcursor.SetPosition(fieldvalue)
            key_exists = dvcursor.GetCurrentValue().ExtractString() == key
        finally:
            context.CloseDirectValueCursor(dvcursor)
        if not key_exists:
            return None
        foundset = self.foundset_field_equals_value(fieldvalue)
        try:
            rscursor = foundset.recordset.OpenCursor()
            try:
                while rscursor.Accessible():
                    if rscursor.LastAdvancedRecNum() < value:
                        rscursor.Advance()
                        continue
                    if rscursor.LastAdvancedRecNum() > value:
                        break
                    self.__reposition_dvcursor(fieldvalue, rscursor)
                    return (key, value)
            finally:
                foundset.recordset.CloseCursor(rscursor)
        finally:
            foundset.close()
        return None

    def count_records(self, partial=None):
        """Return count of references to records."""
        fieldname = self.dptfieldname
        context = self.dptdb
        dvcursor = context.OpenDirectValueCursor(
            dptapi.APIFindValuesSpecification(fieldname)
        )
        dvcursor.SetDirection(dptapi.CURSOR_ASCENDING)
        if partial is not None:
            dvcursor.SetRestriction_Pattern(partial)
        count = 0
        dvcursor.GotoFirst()
        while dvcursor.Accessible():
            foundset = self.foundset_field_equals_value(
                dvcursor.GetCurrentValue()
            )
            count += foundset.recordset.Count()
            foundset.close()
            dvcursor.Advance(1)
        context.CloseDirectValueCursor(dvcursor)
        return count

    def get_position_of_record(self, record, partial=None):
        """Return position of record in file or 0 (zero)."""
        fieldname = self.dptfieldname
        context = self.dptdb
        index_key, record_number = record
        dvcursor = context.OpenDirectValueCursor(
            dptapi.APIFindValuesSpecification(fieldname)
        )
        dvcursor.SetDirection(dptapi.CURSOR_ASCENDING)
        if partial is not None:
            dvcursor.SetRestriction_Pattern(partial)
        position = 0
        dvcursor.GotoFirst()
        while dvcursor.Accessible():
            value = dvcursor.GetCurrentValue()
            if value.ExtractString() >= index_key:
                if value.ExtractString() == index_key:
                    foundset = self.foundset_field_equals_value(value)
                    before = self.foundset_recordset_before_record_number(
                        record_number + 1, foundset
                    )
                    position += before.recordset.Count()
                    before.close()
                    foundset.close()
                break
            foundset = self.foundset_field_equals_value(value)
            position += foundset.recordset.Count()
            foundset.close()
            dvcursor.Advance(1)
        context.CloseDirectValueCursor(dvcursor)
        return position

    def get_record_at_position(self, position=None, partial=None):
        """Return record for positionth record in file or None."""
        backwardscan = bool(position < 0)
        fieldname = self.dptfieldname
        context = self.dptdb

        # it is more efficient to scan from the nearest edge of the file
        dvcursor = context.OpenDirectValueCursor(
            dptapi.APIFindValuesSpecification(fieldname)
        )
        if backwardscan:
            dvcursor.SetDirection(dptapi.CURSOR_DESCENDING)
            position = -1 - position
        else:
            dvcursor.SetDirection(dptapi.CURSOR_ASCENDING)
        if partial is not None:
            dvcursor.SetRestriction_Pattern(partial)
        count = 0
        record = None
        dvcursor.GotoFirst()
        while dvcursor.Accessible():
            value = dvcursor.GetCurrentValue()
            foundset = self.foundset_field_equals_value(value)
            recordcount = foundset.recordset.Count()
            count += recordcount
            if count > position:
                rscursor = foundset.recordset.OpenCursor()
                rscursor.GotoFirst()
                if not rscursor.Accessible():
                    foundset.recordset.CloseCursor(rscursor)
                    foundset.close()
                    record = None
                    break
                rscursor.Advance(position - count + recordcount)
                if not rscursor.Accessible():
                    foundset.recordset.CloseCursor(rscursor)
                    foundset.close()
                    record = None
                    break
                record = (
                    value.ExtractString(),
                    rscursor.AccessCurrentRecordForRead().RecNum(),
                )
                foundset.recordset.CloseCursor(rscursor)
                foundset.close()
                break
            foundset.close()
            dvcursor.Advance(1)
        context.CloseDirectValueCursor(dvcursor)
        return record

    def _first_by_value(self):
        context = self.dptdb
        dvcursor = self.dvcursor
        dvcursor.GotoFirst()
        while dvcursor.Accessible():
            foundset = self._foundset_field_equals_value(
                dvcursor.GetCurrentValue()
            )
            rscursor = foundset.recordset.OpenCursor()
            if rscursor.Accessible():
                self._rscursor = rscursor
                self._foundset = foundset
                return
            foundset.recordset.CloseCursor(rscursor)
            foundset.close()
            dvcursor.Advance(1)
        context.CloseDirectValueCursor(dvcursor)
        self.dvcursor = None
        self._rscursor = None
        self._foundset = None

    def _last_by_value(self):
        context = self.dptdb
        dvcursor = self.dvcursor
        dvcursor.GotoLast()
        while dvcursor.Accessible():
            foundset = self.foundset_field_equals_value(
                dvcursor.GetCurrentValue()
            )
            rscursor = foundset.recordset.OpenCursor()
            if rscursor.Accessible():
                rscursor.GotoLast()
                self._rscursor = rscursor
                self._foundset = foundset
                return
            foundset.recordset.CloseCursor(rscursor)
            foundset.close()
            dvcursor.Advance(-1)
        context.CloseDirectValueCursor(dvcursor)
        self.dvcursor = None
        self._rscursor = None
        self._foundset = None

    def _new_value_context(self):
        context = self.dptdb
        context.CloseDirectValueCursor(self.dvcursor)
        self._foundset.recordset.CloseCursor(self._rscursor)
        self._foundset.close()
        self.dvcursor = context.OpenDirectValueCursor(
            dptapi.APIFindValuesSpecification(self.dptfieldname)
        )
        self.dvcursor.SetDirection(dptapi.CURSOR_ASCENDING)

    def __reposition_dvcursor(self, fieldvalue, rscursor):
        """Set dvcursor position to fieldvalue and rscursor position."""
        self.dvcursor.SetPosition(fieldvalue)
        self._foundset.close()
        self._foundset = self._foundset_field_equals_value(
            self.dvcursor.GetCurrentValue()
        )
        self._rscursor = self._foundset.recordset.OpenCursor()
        rscursor.ExportPosition(self._rscursor)

    def get_unique_primary_for_index_key(self, key):
        """Return record reference on primary table given key on index."""
        foundset = self.dptdb.FindRecords(
            dptapi.APIFindSpecification(
                self.dptfieldname,
                dptapi.FD_EQ,
                dptapi.APIFieldValue(key),
            )
        )
        try:
            rscursor = foundset.OpenCursor()
            try:
                if not rscursor.Accessible():
                    return None
                recordkey = rscursor.LastAdvancedRecNum()
                rscursor.Advance()
                if rscursor.Accessible():
                    raise DatabaseError("Index must refer to unique record")
                return recordkey
            finally:
                foundset.CloseCursor(rscursor)
        finally:
            self.dptdb.DestroyRecordSet(foundset)


class _CursorGroupDirectValueRecordSet(_CursorDPT):
    """A GroupDVCursor managing a APIRecordSetCursor on a record set.

    A cursor implemented as a DPT record set cursor for access in record
    number order managed by a DPT direct value cursor for access on an
    ordered index field.

    This class and its methods support the Cursor class in this module and may
    not be appropriate in other contexts.
    """

    def __init__(self, group_contexts, *args, recordset=None, **kwargs):
        """Delegate to superclass then do direct value cursor setup."""
        super().__init__(*args, **kwargs)
        if self._dptprimaryfieldname == self.dptfieldname:
            raise DatabaseError(
                "Cannot create Group Direct Value cursor "
                + "for non-ordered field"
            )
        if recordset is not None:
            raise DatabaseError(
                self.__class__.__name__
                + " does not support arbitrary recordsets"
            )
        for item in group_contexts.values():
            if not isinstance(item, dptapi.APIDatabaseFileContext):
                msg = " ".join(
                    [
                        "The group_contexts argument must be an iterable of",
                        dptapi.APIDatabaseFileContext.__name__,
                        "instances.",
                    ]
                )
                raise DatabaseError(msg)
        self._group_contexts = group_contexts

        # A record set cursor managed by a group direct value cursor.
        self.dvcursor = GroupDVCursor(
            group_contexts,
            dptapi.APIFindValuesSpecification(self.dptfieldname),
            dptapi.CURSOR_ASCENDING,
        )
        self._first_by_value()

    def close(self):
        """Close the cursor."""
        if self.dvcursor:
            self.dvcursor.close_direct_value_cursor(self._group_contexts)
        self.dvcursor = None
        super().close()

    def first(self):
        """Position cursor at first record and return it."""
        if self.dvcursor is None:
            return None
        self._new_value_context()
        self._first_by_value()
        return (
            self.dvcursor.get_current_value_extract_string(),
            (
                self._rscursor.LastAdvancedFileContext().GetShortName(),
                self._rscursor.LastAdvancedRecNum(),
            ),
        )

    def last(self):
        """Position cursor at last record and return it."""
        if self.dvcursor is None:
            return None
        self._new_value_context()
        self._last_by_value()
        return (
            self.dvcursor.get_current_value_extract_string(),
            (
                self._rscursor.LastAdvancedFileContext().GetShortName(),
                self._rscursor.LastAdvancedRecNum(),
            ),
        )

    def next(self):
        """Position cursor at next record and return it."""
        dvcursor = self.dvcursor
        rscursor = self._rscursor
        try:
            rscursor.Advance(1)
            if rscursor.Accessible():
                return (
                    dvcursor.get_current_value_extract_string(),
                    (
                        rscursor.LastAdvancedFileContext().GetShortName(),
                        rscursor.LastAdvancedRecNum(),
                    ),
                )
        except AttributeError:
            if rscursor is None:
                return None
            raise
        while not rscursor.Accessible():
            dvcursor.advance()
            if not dvcursor.accessible():
                break
            self._foundset.recordset.CloseCursor(rscursor)
            self._foundset.close()
            self._foundset = self.foundset_field_equals_value_for_group(
                dvcursor.get_current_value_extract_string()
            )
            self._rscursor = self._foundset.recordset.OpenCursor()
            rscursor = self._rscursor
            if rscursor.Accessible():
                return (
                    dvcursor.get_current_value_extract_string(),
                    (
                        rscursor.LastAdvancedFileContext().GetShortName(),
                        rscursor.LastAdvancedRecNum(),
                    ),
                )
        # No more records for current position of direct value cursor
        self._new_value_context()
        self._last_by_value()

        return None

    def prev(self):
        """Position cursor at previous record and return it."""
        dvcursor = self.dvcursor
        rscursor = self._rscursor
        try:
            rscursor.Advance(-1)
            if rscursor.Accessible():
                return (
                    dvcursor.get_current_value_extract_string(),
                    (
                        rscursor.LastAdvancedFileContext().GetShortName(),
                        rscursor.LastAdvancedRecNum(),
                    ),
                )
        except AttributeError:
            if rscursor is None:
                return None
            raise
        while not rscursor.Accessible():
            dvcursor.advance(step=-1)
            if not dvcursor.accessible(reverse=True):
                break
            self._foundset.recordset.CloseCursor(rscursor)
            self._foundset.close()
            self._foundset = self.foundset_field_equals_value_for_group(
                dvcursor.get_current_value_extract_string()
            )
            self._rscursor = self._foundset.recordset.OpenCursor()
            rscursor = self._rscursor
            rscursor.GotoLast()
            if rscursor.Accessible():
                return (
                    dvcursor.get_current_value_extract_string(),
                    (
                        rscursor.LastAdvancedFileContext().GetShortName(),
                        rscursor.LastAdvancedRecNum(),
                    ),
                )
        # No more records for current position of direct value cursor
        self._new_value_context()
        self._first_by_value()

        return None

    def refresh_recordset_keep_position(self):
        """Rebuild recordset and retain current cursor position.

        Record insertion, deletion, or amendment, may have changed the
        set of records which should be on the foundset.  Reset the
        cursor as close as possible to it's current position in the
        new record population.
        """
        key = self._get_keep_position_key()
        if self.dvcursor is not None:
            self._foundset = self.foundset_field_equals_value(
                self.dvcursor.get_current_value_extract_string()
            )
        else:
            self.dvcursor = GroupDVCursor(
                self._group_contexts,
                dptapi.APIFindValuesSpecification(self.dptfieldname),
                dptapi.CURSOR_ASCENDING,
            )
            self._first_by_value()
            if self._foundset is None:
                return
        self._refresh_recordset_keep_position_group(key)

    def set_range(self, key):
        """Restrict cursor to key range and return first matching record.

        Subsequent cursor operations are limited to field occurrences
        whose value starts with key.

        """
        fieldvalue = dptapi.APIFieldValue(key)
        dvcursor = GroupDVCursor(
            self._group_contexts,
            dptapi.APIFindValuesSpecification(self.dptfieldname),
            dptapi.CURSOR_ASCENDING,
        )
        try:
            dvcursor.set_restriction_lo_limit(fieldvalue, True)
            dvcursor.position_at_first()
            while dvcursor.accessible():
                if dvcursor.get_current_value_extract_string() >= key:
                    break
                dvcursor.advance()
            else:
                return None
            target_key = dvcursor.get_current_value_extract_string()
            foundset = self.foundset_field_equals_value_for_group(target_key)
            try:
                rscursor = foundset.recordset.OpenCursor()
                try:
                    if not rscursor.Accessible():
                        return None
                    self.__reposition_dvcursor(
                        dptapi.APIFieldValue(target_key), rscursor
                    )
                    return (
                        target_key,
                        (
                            rscursor.LastAdvancedFileContext().GetShortName(),
                            rscursor.LastAdvancedRecNum(),
                        ),
                    )
                finally:
                    foundset.recordset.CloseCursor(rscursor)
            finally:
                foundset.close()
        finally:
            dvcursor.close_direct_value_cursor(self._group_contexts)
        return None

    def set_both(self, key, value):
        """Position cursor at key and value and return record.

        key is the value of the field which fits the search.
        value is (<record number in file>, <file reference>) of the record
        which is to be set.  <file reference> is currently an index into a
        list of APIFileContext objects from which the short name of the
        file can be taken.
        """
        key_exists = False
        fieldvalue = dptapi.APIFieldValue(key)
        dvcursor = GroupDVCursor(
            self._group_contexts,
            dptapi.APIFindValuesSpecification(self.dptfieldname),
            dptapi.CURSOR_ASCENDING,
        )
        try:
            for index, item in dvcursor._dvcursors.items():
                item.AdoptPositionFrom(self.dvcursor._dvcursors[index])
                item.SetPosition(fieldvalue)
                key_exists |= item.GetCurrentValue().ExtractString() == key
        finally:
            dvcursor.close_direct_value_cursor(self._group_contexts)
        if not key_exists:
            return None
        target_group_file_index, target_record_number = value
        target_group_file_name = self._group_contexts[
            target_group_file_index
        ].GetShortName()
        foundset = self.foundset_field_equals_value_for_group(key)
        try:
            rscursor = foundset.recordset.OpenCursor()
            try:
                while rscursor.Accessible():
                    short_name = (
                        rscursor.LastAdvancedFileContext().GetShortName()
                    )
                    if short_name < target_group_file_name:
                        rscursor.Advance()
                        continue
                    if short_name > target_group_file_name:
                        break
                    recnum = rscursor.LastAdvancedRecNum()
                    if recnum < target_record_number:
                        rscursor.Advance()
                        continue
                    if recnum > target_record_number:
                        break
                    self.__reposition_dvcursor(fieldvalue, rscursor)
                    return (key, value)
            finally:
                foundset.recordset.CloseCursor(rscursor)
        finally:
            foundset.close()
        return None

    def count_records(self, partial=None):
        """Return count of references to records."""
        dvcursor = GroupDVCursor(
            self._group_contexts,
            dptapi.APIFindValuesSpecification(self.dptfieldname),
            dptapi.CURSOR_ASCENDING,
        )
        if partial is not None:
            dvcursor.set_restriction_pattern(partial)
        count = 0
        dvcursor.position_at_first()
        while dvcursor.accessible():
            # Must use group context, not contexts of files in group.
            foundset = self.foundset_field_equals_value_for_group(
                dvcursor.get_current_value_extract_string()
            )
            count += foundset.recordset.Count()
            foundset.close()
            dvcursor.advance_no_dup()
        dvcursor.close_direct_value_cursor(self._group_contexts)
        return count

    def get_position_of_record(self, record, partial=None):
        """Return position of record in file or 0 (zero)."""
        index_key, (cursor_index, record_number) = record
        dvcursor = GroupDVCursor(
            self._group_contexts,
            dptapi.APIFindValuesSpecification(self.dptfieldname),
            dptapi.CURSOR_ASCENDING,
        )
        if partial is not None:
            dvcursor.set_restriction_pattern(partial)
        position = 0
        dvcursor.position_at_first()
        while dvcursor.accessible():
            value = dvcursor.get_current_value_extract_string()
            if value >= index_key:
                if value == index_key:
                    for index in sorted(
                        dvcursor.get_filenames_at_index_value(value)
                    ):
                        if index > cursor_index:
                            break
                        if index < cursor_index:
                            foundset = self.foundset_field_equals_value_index(
                                value, index
                            )
                            position += foundset.recordset.Count()
                            foundset.close()
                            continue
                        foundset = self.foundset_field_equals_value_index(
                            value, index
                        )
                        before = (
                            self.foundset_recordset_before_record_number_index(
                                record_number + 1, index, foundset
                            )
                        )
                        position += before.recordset.Count()
                        before.close()
                        foundset.close()
                break
            for index in dvcursor.get_filenames_at_index_value(value):
                foundset = self.foundset_field_equals_value_index(value, index)
                position += foundset.recordset.Count()
                foundset.close()
            dvcursor.advance_no_dup()
        dvcursor.close_direct_value_cursor(self._group_contexts)
        return position

    def get_record_at_position(self, position=None, partial=None):
        """Return record for positionth record in file or None."""
        # it is more efficient to scan from the nearest edge of the file
        if position < 0:
            direction = dptapi.CURSOR_DESCENDING
            position = -1 - position
            reverse = True
        else:
            direction = dptapi.CURSOR_ASCENDING
            reverse = False
        dvcursor = GroupDVCursor(
            self._group_contexts,
            dptapi.APIFindValuesSpecification(self.dptfieldname),
            direction,
        )
        if partial is not None:
            dvcursor.set_restriction_pattern(partial)
        count = 0
        record = None
        dvcursor.position_at_first()
        while dvcursor.accessible(reverse=reverse):
            value = dvcursor.get_current_value_extract_string()
            for cursor_index in sorted(
                dvcursor.get_filenames_at_index_value(value), reverse=reverse
            ):
                # Must process foundset for each file in group with a
                # record referenced by value.
                foundset = self.foundset_field_equals_value_index(
                    value, cursor_index
                )

                recordcount = foundset.recordset.Count()
                count += recordcount
                if count > position:
                    rscursor = foundset.recordset.OpenCursor()
                    rscursor.GotoFirst()
                    if not rscursor.Accessible():
                        foundset.recordset.CloseCursor(rscursor)
                        foundset.close()
                        record = None
                        break
                    rscursor.Advance(position - count + recordcount)
                    if not rscursor.Accessible():
                        foundset.recordset.CloseCursor(rscursor)
                        foundset.close()
                        record = None
                        break
                    record = (
                        value,
                        (
                            cursor_index,
                            rscursor.AccessCurrentRecordForRead().RecNum(),
                        ),
                    )
                    foundset.recordset.CloseCursor(rscursor)
                    foundset.close()
                    break
                foundset.close()
            dvcursor.advance_no_dup()
            if record is not None:
                break
        dvcursor.close_direct_value_cursor(self._group_contexts)
        return record

    def _first_by_value(self):
        dvcursor = self.dvcursor
        dvcursor.position_at_first()
        while dvcursor.accessible():
            foundset = self.foundset_field_equals_value_for_group(
                dvcursor.get_current_value_extract_string()
            )
            rscursor = foundset.recordset.OpenCursor()
            if rscursor.Accessible():
                self._rscursor = rscursor
                self._foundset = foundset
                return
            foundset.recordset.CloseCursor(rscursor)
            foundset.close()
            dvcursor.advance()
        dvcursor.close_direct_value_cursor(self._group_contexts)
        self.dvcursor = None
        self._rscursor = None
        self._foundset = None

    def _last_by_value(self):
        dvcursor = self.dvcursor
        dvcursor.position_at_last()
        while dvcursor.accessible(reverse=True):
            foundset = self.foundset_field_equals_value_for_group(
                dvcursor.get_current_value_extract_string()
            )
            rscursor = foundset.recordset.OpenCursor()
            if rscursor.Accessible():
                rscursor.GotoLast()
                self._rscursor = rscursor
                self._foundset = foundset
                return
            foundset.recordset.CloseCursor(rscursor)
            foundset.close()
            dvcursor.advance(step=-1)
        dvcursor.close_direct_value_cursor(self._group_contexts)
        self.dvcursor = None
        self._rscursor = None
        self._foundset = None

    def _new_value_context(self):
        self.dvcursor.close_direct_value_cursor(self._group_contexts)
        self._foundset.recordset.CloseCursor(self._rscursor)
        self._foundset.close()
        self.dvcursor = GroupDVCursor(
            self._group_contexts,
            dptapi.APIFindValuesSpecification(self.dptfieldname),
            dptapi.CURSOR_ASCENDING,
        )

    def _foundset_field_equals_value(self, value):
        if isinstance(value, dptapi.APIFieldValue):
            return new_dpt_groupfile_foundset(
                self,
                dptapi.APIFindSpecification(
                    self.dptfieldname, dptapi.FD_EQ, value
                ),
            )
        return new_dpt_groupfile_foundset(
            self,
            dptapi.APIFindSpecification(
                self.dptfieldname,
                dptapi.FD_EQ,
                dptapi.APIFieldValue(value),
            ),
        )

    def _foundset_field_equals_value_index(self, value, index):
        if isinstance(value, dptapi.APIFieldValue):
            return new_dpt_groupfile_foundset_index(
                self,
                index,
                dptapi.APIFindSpecification(
                    self.dptfieldname, dptapi.FD_EQ, value
                ),
            )
        return new_dpt_groupfile_foundset_index(
            self,
            index,
            dptapi.APIFindSpecification(
                self.dptfieldname,
                dptapi.FD_EQ,
                dptapi.APIFieldValue(value),
            ),
        )

    def _foundset_recordset_before_record_number_index(
        self, recnum, index, recordset
    ):
        return new_dpt_groupfile_foundset_index(
            self,
            index,
            dptapi.APIFindSpecification(dptapi.FD_NOT_POINT, recnum),
            recordset.recordset,
        )

    def foundset_field_equals_value(self, value):
        """Return _DPTFoundSet of records with field occurrence value.

        The field name is in self.dptfieldname and the field should be
        an ordered invisible field.
        """
        if self._delete_foundset_on_close_cursor:
            return self._foundset_field_equals_value(value)
        return new_dpt_groupfile_foundset(
            self,
            dptapi.APIFindSpecification(
                self.dptfieldname,
                dptapi.FD_EQ,
                dptapi.APIFieldValue(value),
            ),
            self._foundset.recordset,
        )

    def foundset_field_equals_value_for_group(self, value):
        """Return _DPTFoundSet of records with field occurrence value.

        The field name is in self.dptfieldname and the field should be
        an ordered invisible field.
        """
        if self._delete_foundset_on_close_cursor:
            return super()._foundset_field_equals_value(value)
        return new_dptfoundset(
            self,
            dptapi.APIFindSpecification(
                self.dptfieldname,
                dptapi.FD_EQ,
                dptapi.APIFieldValue(value),
            ),
            self._foundset.recordset,
        )

    def foundset_field_equals_value_index(self, value, index):
        """Return _DPTFoundSet of records with field occurrence value.

        The DPTFoundSet is created for the indexth file in the file group.

        The field name is in self.dptfieldname and the field should be
        an ordered invisible field.
        """
        if self._delete_foundset_on_close_cursor:
            return self._foundset_field_equals_value_index(value, index)
        return new_dpt_groupfile_foundset_index(
            self,
            index,
            dptapi.APIFindSpecification(
                self.dptfieldname,
                dptapi.FD_EQ,
                dptapi.APIFieldValue(value),
            ),
            self._foundset.recordset,
        )

    def foundset_recordset_before_record_number_index(
        self, recnum, index, recordset
    ):
        """Return _DPTFoundSet of records in recordset before recnum."""
        if self._delete_foundset_on_close_cursor:
            return self._foundset_recordset_before_record_number_index(
                recnum, index, recordset
            )
        return new_dpt_groupfile_foundset_index(
            self,
            index,
            dptapi.APIFindSpecification(dptapi.FD_NOT_POINT, recnum),
            recordset.recordset,
        )

    def __reposition_dvcursor(self, fieldvalue, rscursor):
        """Set dvcursor position to fieldvalue and rscursor position."""
        self.dvcursor.set_position(fieldvalue)
        self._foundset.close()
        self._foundset = self._foundset_field_equals_value(
            self.dvcursor.selected_cursor.GetCurrentValue()
        )
        self._rscursor = self._foundset.recordset.OpenCursor()
        rscursor.ExportPosition(self._rscursor)

    def get_unique_primary_for_index_key(self, key):
        """Return record reference on primary table given key on index."""
        foundset = self.dptdb.FindRecords(
            dptapi.APIFindSpecification(
                self.dptfieldname,
                dptapi.FD_EQ,
                dptapi.APIFieldValue(key),
            )
        )
        try:
            rscursor = foundset.OpenCursor()
            try:
                if not rscursor.Accessible():
                    return None
                recordkey = (
                    rscursor.LastAdvancedFileContext().GetShortName(),
                    rscursor.LastAdvancedRecNum(),
                )
                rscursor.Advance()
                if rscursor.Accessible():
                    raise DatabaseError("Index must refer to unique record")
                return recordkey
            finally:
                foundset.CloseCursor(rscursor)
        finally:
            self.dptdb.DestroyRecordSet(foundset)

    def _get_record_key(self, rscursor):
        """Override and return the last advanced record identifier."""
        return (
            rscursor.LastAdvancedFileContext().GetShortName(),
            rscursor.LastAdvancedRecNum(),
        )


class _DPTRecordSet:
    """Base class for _DPTRecordList and _DPTFoundSet.

    Provide & (__and__),  ^ (__xor__), and | (__or__) operators absent in
    the dptapi interface.

    _DPTRecordSet is roughly equivalent, for the DPT database engine, to
    recordset._RecordSetBase for the other database engines.
    """

    # Default bindings for attributes.
    _context = None
    _primary = None
    _recordset = None

    def __init__(self):
        """Create instance with default state.

        Create instances of subclasses _DPTRecordList and _DPTFoundSet with
        the new_dptrecordlist and new_dptfoundset functions.
        """

    @property
    def table_connection(self):
        """Return OpenContext object for table."""
        return self._context

    @property
    def primary(self):
        """Return primary field name for table."""
        return self._primary

    @property
    def recordset(self):
        """Return RecordSet on table."""
        return self._recordset

    def __del__(self):
        """Destroy APIRecordList instance if not done by explicit close()."""
        if self.recordset:
            self.close()

    def __or__(self, other):
        """Return _DPTRecordList of records in self or other."""
        recordlist = new_dptrecordlist(self)
        recordlist.recordset.Place(self.recordset)
        recordlist.recordset.Place(other.recordset)
        return recordlist

    def __and__(self, other):
        """Return _DPTRecordList of records in self and other."""
        recordlist = new_dptrecordlist(self)
        recordlist.recordset.Place(self.recordset)
        recordlist &= other
        return recordlist

    def __xor__(self, other):
        """Return _DPTRecordList of records in self or other, but not both."""
        recordlist_and = self & other
        recordlist = self | other
        recordlist.recordset.Remove(recordlist_and.recordset)
        recordlist_and.close()
        return recordlist

    def close(self):
        """Destroy the APIRecordSet instance.

        If close() is called more than once for an instance an AttributeError
        will be raised.  This follows DPT where DestroyRecordSet() calls, after
        the first, for an APIRecordSet instance raise a RuntimeError.

        """
        self._context.DestroyRecordSet(self.recordset)

        # This should cause deletion of the APIRecordSet object, but may not
        # cause deletion of this _DPTRecordSet instance.
        self._recordset = None

        # This probably does not cause deletion of the APIDatabaseContext but
        # does mean subsequent close() calls will raise an AttributeError.
        self._context = None

    def count_records(self):
        """Return count of records in the record set."""
        return self.recordset.Count()

    def create_recordsetbase_cursor(self, internalcursor=False):
        """Create a recordset cursor and return it.

        internalcursor ignored and is present for compatibility with
        version of method in recordset.__Recordset class.

        """
        del internalcursor
        if self._context.opencontext.IsGroupContext():
            return _CursorGroupRecordSet(
                self._context, self._primary, self._primary, recordset=self
            )
        return _CursorRecordSet(
            self._context, self._primary, self._primary, recordset=self
        )


class _DPTRecordList(_DPTRecordSet):
    """Extend _DPTRecordSet to implement in-place amendment actions.

    database: a _dpt.DPTFile or _dpt._CursorDPT instance which gives
            access to the dptapi.APIDatabaseFileContext instance for
            the foundset.

    _DPTRecordList should be instantiated only in the Database class
    defined in this module.

    Provide &= (__iand__), ^= (__ixor__), and |= (__ior__) operators absent
    in the dptapi interface.

    Provide methods roughly equivalent to dptapi's Place, Remove, and Clear
    methods (which are used to implement __iand__, __ixor__, and __ior__).

    _DPTRecordList wraps an empty dptapi.APIRecordList belonging
    to a dptapi.APIDatabaseFileContext.

    dptapi.APIRecordList instances are created by a context's CreateRecordList
    method, and must be destroyed explicitly by the context's DestroyRecordSet
    method.  The context is a dptapi.APIDatabaseFileContext instance.

    _DPTRecordList is roughly equivalent to recordset.RecordList.
    """

    def __ior__(self, other):
        """Return self with records in self or other."""
        self.recordset.Place(other.recordset)
        return self

    def __iand__(self, other):
        """Return self with records in self and other."""
        recordlist = new_dptrecordlist(self)
        recordlist.recordset.Place(self.recordset)
        recordlist.recordset.Remove(other.recordset)
        self.recordset.Remove(recordlist.recordset)
        return self

    def __ixor__(self, other):
        """Return self with records in self or other but not both."""
        recordlist = new_dptrecordlist(self)
        recordlist.recordset.Place(other.recordset)
        recordlist.recordset.Remove(self.recordset)
        self.recordset.Remove(recordlist.recordset)
        return self

    def clear_recordset(self):
        """Remove all records from self.recordset."""
        self.recordset.Clear()

    # DPT User Language constructs suggest an exception may be appropriate
    # if the found set is empty.
    def place_record_number(self, record_number):
        """Place record record_number on self, a _DPTRecordList."""
        foundset = new_dptfoundset(
            self,
            dptapi.APIFindSpecification(dptapi.FD_SINGLEREC, record_number),
        )
        self.recordset.Place(foundset.recordset)

    # DPT User Language constructs suggest an exception may be appropriate
    # if the found set is empty.
    def remove_record_number(self, record_number):
        """Remove record record_number on self, a _DPTRecordList."""
        foundset = new_dptfoundset(
            self,
            dptapi.APIFindSpecification(dptapi.FD_SINGLEREC, record_number),
        )
        self.recordset.Remove(foundset.recordset)

    def remove_recordset(self, recordset):
        """Remove other's records from recordset using Remove method.

        Equivalent to '|=' and '^=' sequence in _database version of method.
        """
        self.recordset.Remove(recordset.recordset)

    def replace_records(self, newrecords):
        """Replace records in recordset with newrecords."""
        self.recordset.Clear()
        self.recordset.Place(newrecords.recordset)


class _DPTFoundSet(_DPTRecordSet):
    """Extend to initialize _DPTRecordSet without in-place amendment.

    database: a _dpt.DPTFile or _dpt._CursorDPT instance which gives
            access to the dptapi.APIDatabaseFileContext instance for
            the foundset.
    foundset: a dptapi.APIFoundSet belonging to context

    _DPTFoundSet should be instantiated only in the Database class
    defined in this module.

    _DPTFoundSet wraps a dptapi.APIFoundSet instance.

    recordset.FoundSet provides similar for non-dpt database engines.
    """


def new_dptrecordlist(obj):
    """Return a _DPTRecordList for foundset with same file context as obj."""

    class _EmptyDPTRecordList(_DPTRecordSet):
        """Subclass which does not invoke superclass __init__()."""

        def __init__(self):
            """Initialize the attributes which do not need a deep copy."""
            self._context = obj.table_connection
            self._primary = obj.primary
            self._recordset = obj.table_connection.CreateRecordList()

    new_recordlist = _EmptyDPTRecordList()
    new_recordlist.__class__ = _DPTRecordList
    return new_recordlist


def new_dptfoundset(obj, *finder_args):
    """Return a _DPTFoundSet, with same file context as obj, for finder_args.

    obj.table_connection is an open context.
    obj.primary is primary field name for obj.table_connection.
    finder_args are passed to obj.table_connection.FindRecords() call.

    """

    class _EmptyDPTFoundSet(_DPTRecordSet):
        """Subclass which does not invoke superclass __init__()."""

        def __init__(self):
            """Initialize the attributes which do not need a deep copy."""
            self._context = obj.table_connection
            self._primary = obj.primary
            self._recordset = obj.table_connection.FindRecords(*finder_args)

    new_foundset = _EmptyDPTFoundSet()
    new_foundset.__class__ = _DPTFoundSet
    return new_foundset


def new_dpt_groupfile_foundset(obj, *finder_args):
    """Return a _DPTFoundSet, with same file context as obj, for finder_args.

    obj._group_contexts is a list of open contexts for files in file group.
    obj.primary is primary field name for obj._group_contexts[<index>].
    finder_args are passed to obj.table_connection.FindRecords() call.

    """

    class _EmptyDPTFoundSet(_DPTRecordSet):
        """Subclass which does not invoke superclass __init__()."""

        def __init__(self):
            """Initialize the attributes which do not need a deep copy."""
            self._context = obj._group_contexts[
                obj.dvcursor.selected_cursor_index
            ]
            self._primary = obj.primary
            self._recordset = self._context.FindRecords(*finder_args)

    new_foundset = _EmptyDPTFoundSet()
    new_foundset.__class__ = _DPTFoundSet
    return new_foundset


def new_dpt_groupfile_foundset_index(obj, index, *finder_args):
    """Return a _DPTFoundSet, with same file context as obj, for finder_args.

    obj._group_contexts is a list of open contexts for files in file group.
    obj.primary is primary field name for obj._group_contexts[<index>].
    finder_args are passed to obj.table_connection.FindRecords() call.

    """

    class _EmptyDPTFoundSet(_DPTRecordSet):
        """Subclass which does not invoke superclass __init__()."""

        def __init__(self):
            """Initialize the attributes which do not need a deep copy."""
            self._context = obj._group_contexts[index]
            self._primary = obj.primary
            self._recordset = self._context.FindRecords(*finder_args)

    new_foundset = _EmptyDPTFoundSet()
    new_foundset.__class__ = _DPTFoundSet
    return new_foundset


def _increase_file_size(table, dbserv, context, sizing_record_counts=None):
    """Increase file size using sizing_record_counts.

    table is the _DPTFile instance containing the file definition.
    dbserv is the APIDatabaseServices instance controlling the database.
    context is an APIDatabaseFileContext instance.
    sizing_record_counts is passed to _get_tables_increase.

    """
    table_b_needed, table_d_needed = _get_tables_increase(
        table,
        dbserv,
        context,
        sizing_record_counts=sizing_record_counts,
    )
    _increase_file_pages(context, table_b_needed, table_d_needed)


def _increase_file_pages(context, table_b_needed, table_d_needed):
    """Increase context size by table_b_needed and table_d_needed pages.

    context is APIDatabaseFileContext instance for a file.
    table_b_needed is the increase in size of table B.
    table_d_needed is the increase in size of table D.
    """
    extents = _get_extents(context)
    if len(extents) % 2:
        if table_b_needed:
            context.Increase(table_b_needed, False)
        if table_d_needed:
            context.Increase(table_d_needed, True)
    elif table_d_needed:
        context.Increase(table_d_needed, True)
        if table_b_needed:
            context.Increase(table_b_needed, False)
    elif table_b_needed:
        context.Increase(table_b_needed, False)


def _get_tables_increase(table, dbserv, context, sizing_record_counts=None):
    """Return tuple (Table B, Table D) increase needed or None.

    table is the _DPTFile instance containing the file definition.
    dbserv is the APIDatabaseServices instance controlling the database.
    context is the file to be increased in size.
    sizing_record_counts gives two numbers, record counts for
    table B and table D respectively, which determine the size of
    the two tables after the increase in size.

    """
    parameter = _get_file_parameters(dbserv, context)
    b_size, b_used, d_size, d_used = (
        parameter["BSIZE"],
        max(0, parameter["BHIGHPG"]),
        parameter["DSIZE"],
        parameter["DPGSUSED"],
    )
    if sizing_record_counts is None:
        increase_record_counts = (
            _calculate_table_b_increase(table, unused=b_size - b_used),
            _calculate_table_d_increase(table, unused=d_size - d_used),
        )
    else:
        increase_record_counts = (
            _calculate_table_b_increase(
                table,
                unused=(b_size - b_used),
                increase=sizing_record_counts[0],
            ),
            _calculate_table_d_increase(
                table,
                unused=(d_size - d_used),
                increase=sizing_record_counts[1],
            ),
        )
    return (
        increase_record_counts[0] // table.filedesc[BRECPPG],
        int(
            (increase_record_counts[1] * table.btod_factor)
            // table.filedesc[BRECPPG]
        ),
    )


def _get_file_parameters(dbserv, context):
    """Get current values of selected file parameters in context."""
    viewer_resetter = dbserv.Core().GetViewerResetter()
    parameter = {}
    parameter["FISTAT"] = (
        viewer_resetter.ViewAsInt("FISTAT", context),
        viewer_resetter.View("FISTAT", context),
    )
    for name in FILE_PARAMETER_LIST:
        parameter[name] = viewer_resetter.ViewAsInt(name, context)
    for name in (dptapi.FIFLAGS_FULL_TABLEB, dptapi.FIFLAGS_FULL_TABLED):
        parameter[name] = bool(parameter["FIFLAGS"] & name)
    return parameter


def _calculate_table_b_increase(table, unused=None, increase=None):
    """Return the number of pages to add to DPT file data area.

    table - _DPTFile instance containing the file definition.
    unused - current spare pages in Table B or None
    increase - number of extra records or None
    """
    if unused is not None:
        unused = unused * table.filedesc[BRECPPG]
    if unused is None:
        if increase is not None:
            return increase
    elif increase is not None:
        if increase > unused:
            return increase
    increase = int((1 + table.default_records) * table.default_increase_factor)
    if unused is None:
        return increase
    if increase > unused:
        return increase - unused
    return 0


def _calculate_table_d_increase(
    table,
    unused=None,
    increase=None,
    table_b_increase=None,
):
    """Return the number of pages to add to DPT file index area.

    table - _DPTFile instance containing the file definition.
    unused - current spare pages in Table D or None
    increase - number of extra records or None
    table_b_increase - increase index to match extra data pages if not
                       None.
    """
    if unused is not None:
        unused = (unused * table.filedesc[BRECPPG]) // table.btod_factor
    if table_b_increase is None:
        if unused is None:
            if increase is not None:
                return increase
        elif increase is not None:
            if increase > unused:
                return increase
        increase = int(
            (1 + table.default_records) * table.default_increase_factor
        )
        if unused is not None:
            if increase > unused:
                return increase - unused
    else:
        increase = int(table_b_increase * table.filedesc[BRECPPG])
        if unused is not None:
            if increase > unused:
                return increase
    if unused is None:
        return increase
    return 0


def _get_file_table_sizes(dbserv, context):
    """Get current values of Table B and D sizes and usage.

    FILE_PARAMETER_LIST has the required parameters, plus a few.

    """
    view_as_int = dbserv.Core().GetViewerResetter().ViewAsInt
    parameter = {}
    for name in FILE_PARAMETER_LIST:
        parameter[name] = view_as_int(name, context)
    return parameter


def _get_extents(context):
    """Return current extents for file context."""
    extents = dptapi.IntVector()
    context.ShowTableExtents(extents)
    return extents
