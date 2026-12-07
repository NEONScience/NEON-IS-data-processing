#!/usr/bin/env python3
from contextlib import closing
from pathlib import Path
import environs
import xml.etree.ElementTree as ET
import sys
from calval_loader.get_avro_schema_name import get_avro_schema_names, normalize_avro_schema_name
from calval_loader.get_calibration_stream_name import get_calibration_stream_name
from google.cloud import storage
from data_access.db_config_reader import read_from_mount
from data_access.db_connector import DbConnector
import datetime


def load() -> None:
    """Load calibration XML files using the following environment inputs:

    CVAL_INGEST_BUCKET: Cloud Storage bucket containing the XML files. Each
        input file's stem is used as the object name with an .xml extension.
    IN_PATH: Input path from which the traversal root is derived. Files under
        that root are discovered recursively.
    STARTING_PATH_INDEX: Zero-based index of the last IN_PATH component
        included in the traversal root. For an absolute path, the leading
        slash is component 0; for example, index 2 of /pfs/input/a is /pfs/input.
    OUT_PATH: Output root. Files are written to
        OUT_PATH/<source_type>/<asset_id>/<stream_name>/<filename>.
    SOURCE_TYPE: Comma-separated, non-empty source types. Each is used as an
        output directory and paired by position with a SCHEMA_NAME.
    SCHEMA_NAME: Optional comma-separated schema names, one per SOURCE_TYPE.
        Defaults to SOURCE_TYPE when omitted. Whitespace around list entries is
        stripped; empty entries and unequal list lengths are rejected.

    For each file loaded, if any of the schema names found in the database for the 
    asset associated with that file match a value in SCHEMA_NAME, the file will be
    routed to OUT_PATH/SOURCE_TYPE/<asset_uid>/<stream_name>/, where SOURCE_TYPE is 
    the paired positional input for SCHEMA_NAME. Some schemas have aliases: 
    If the database returns e.g. exoconductivity as the schema name for a particular asset, 
    it will match with SCHEMA_NAME of exo2conductivity. Aliases are hard-coded in 
    get_avro_schema_name.py. Note that stream lookup uses the original schema name returned 
    from the database. Database connection settings are read from /var/db_secret.
    """
    env = environs.Env()
    ingest_bucket_name = env.str('CVAL_INGEST_BUCKET')
    in_path: Path = env.path('IN_PATH')
    # print("IN_PATH value is:", in_path)
    output_directory: Path = env.path('OUT_PATH')
    source_types = [name.strip() for name in env.list('SOURCE_TYPE')]
    schema_names = [name.strip() for name in env.list('SCHEMA_NAME', default=source_types)]
    if not source_types or any(not name for name in source_types + schema_names):
        raise ValueError('SOURCE_TYPE and SCHEMA_NAME must contain non-empty values')
    if len(source_types) != len(schema_names):
        raise ValueError('SOURCE_TYPE and SCHEMA_NAME must have the same number of values')
    sensor_schemas = list(zip(source_types, schema_names))
    db_config = read_from_mount(Path('/var/db_secret'))
    storage_client = storage.Client()
    ingest_bucket = storage_client.bucket(ingest_bucket_name)
    starting_path_index: int = env.int('STARTING_PATH_INDEX')
    with closing(DbConnector(db_config)) as connector:
        now = datetime.datetime.now()
        try:
            data_path_start = Path(*in_path.parts[0:starting_path_index + 1])  # starting index
            print("Starting New Datum in the load_al_calval_files pipeline ")
            for path in data_path_start.rglob('*'):
                if path.is_file():
                    print("Path value is: ", path)
                    filename = path.stem + ".xml"
                    print("FileName is: ", filename)
                    blob = ingest_bucket.get_blob(filename)
                    xml_content = blob.download_as_bytes()
                    root = ET.fromstring(xml_content)
                    asset_id = root.find('SensorID').find('MxAssetID').text
                    avro_schema_names = get_avro_schema_names(connector.get_connection(), asset_id)
                    if not avro_schema_names:
                        continue

                    matching_schemas = [
                        (sensor_type, schema_name, avro_schema_name)
                        for sensor_type, schema_name in sensor_schemas
                        for avro_schema_name in avro_schema_names
                        if normalize_avro_schema_name(schema_name) == normalize_avro_schema_name(avro_schema_name)
                    ]
                    if matching_schemas:
                        stream_id = root.find('StreamCalVal').find('StreamID').text
                        for sensor_type, schema_name, avro_schema_name in matching_schemas:
                            stream_name = get_calibration_stream_name(connector.get_connection(), avro_schema_name,
                                                                      stream_id)
                            print('schema name , asset_id, stream_id, stream_name, filename are :', schema_name, "  ", asset_id,
                                  "  ", stream_id, " ", stream_name, " ", filename)
                            try:
                                output_path = Path(output_directory, sensor_type, asset_id, stream_name, filename)
                                output_path.parent.mkdir(parents=True, exist_ok=True)
                                with open(output_path, "wb") as output_file:
                                    output_file.write(xml_content)
                            except Exception:
                                exc_type, exc_obj, exc_tb = sys.exc_info()
                                print("Exception at line " + str(exc_tb.tb_lineno) + ": " + str(sys.exc_info()))
        except Exception:
            exception_type, exception_obj, exception_tb = sys.exc_info()
            print("Exception at line " + str(exception_tb.tb_lineno) + ": " + str(sys.exc_info()))


if __name__ == '__main__':
    load()