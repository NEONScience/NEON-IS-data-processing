#!/usr/bin/env python3
import os
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import MagicMock, patch
# import xml.etree.ElementTree as ElementTree

from calval_loader import load_all_calval_files
from calval_loader.get_avro_schema_name import get_avro_schema_names
from calval_loader.get_calibration_stream_name import get_calibration_stream_name


# from certificate_file_parser import CertificateFileParser
# from get_calibration_stream_name import get_calibration_stream_name
# import s3_client

@unittest.skip('Is this module used?')
class AppTest(unittest.TestCase):

    # def test_s3_download(self):
    #     out_path = Path('/out')
    #     self.fs.create_dir(out_path)
    #     bucket = s3_client.get_bucket()
    #     file_name = '10000000005118_WO29435_164027.xml'
    #     expected_path = Path(out_path, file_name)
    #     bucket.download_file(file_name, str(expected_path))
    #     assert expected_path.exists()

    # def test_certificate_parser(self):
    #     test_file_path = Path(os.path.dirname(__file__), '10000000000084_WO21814_120104.xml')
    #     calibration_path = '/calibrations.xml'
    #     self.fs.add_real_file(test_file_path, target_path=calibration_path)
    #     xml_root = ElementTree.parse(calibration_path).getroot()
    #     parser = CertificateFileParser()
    #     certificate = parser.parse(xml_root)
    #     certificate.show()
    #     assert certificate is not None

    @staticmethod
    def test_calibration_stream_name():
        import psycopg2
        from contextlib import closing

        # database URL in the form: [user]/[pass]@[url]:[port]/[sid]
        db_url = os.getenv('DATABASE_URL')
        with closing(psycopg2.connect(db_url)) as connection:
            stream_name = get_calibration_stream_name(connection, 'exo2', 0)
            assert stream_name == 'conductance'


class LoadAllCalvalFilesTests(unittest.TestCase):
    source_types = [
        'exo2',
        'exo2conductivity',
        'exo2turbidity',
        'exo2fdom',
        'exo2phorp',
        'exo2dissolvedoxygen',
        'exo2algae',
    ]

    def _run_loader_for_assets(self, assets, source_types, schema_names=None):
        temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(temporary_directory.cleanup)
        output_directory = Path(temporary_directory.name)
        input_paths = [Path(f'/fake/input/cal-{asset_id}.dat') for asset_id, _ in assets]
        blobs = {}
        for asset_id, _ in assets:
            filename = f'cal-{asset_id}.xml'
            blob = MagicMock()
            blob.download_as_bytes.return_value = (
                f'<Root><SensorID><MxAssetID>{asset_id}</MxAssetID></SensorID>'
                '<StreamCalVal><StreamID>3</StreamID></StreamCalVal></Root>'
            ).encode()
            blobs[filename] = blob

        environment = {
            'CVAL_INGEST_BUCKET': 'bucket',
            'IN_PATH': '/fake/input',
            'OUT_PATH': str(output_directory),
            'SOURCE_TYPE': ','.join(source_types),
            'STARTING_PATH_INDEX': '2',
        }
        if schema_names is not None:
            environment['SCHEMA_NAME'] = ','.join(schema_names)

        connector = MagicMock()
        with ExitStack() as stack:
            stack.enter_context(patch.dict(os.environ, environment, clear=True))
            storage_client = stack.enter_context(patch.object(load_all_calval_files.storage, 'Client'))
            stack.enter_context(patch.object(load_all_calval_files, 'read_from_mount'))
            stack.enter_context(patch.object(load_all_calval_files, 'DbConnector', return_value=connector))
            get_schema = stack.enter_context(patch.object(
                load_all_calval_files,
                'get_avro_schema_names',
                side_effect=lambda connection, asset_id: next(
                    schema_names for current_id, schema_names in assets if current_id == asset_id
                ),
            ))
            get_stream = stack.enter_context(patch.object(
                load_all_calval_files,
                'get_calibration_stream_name',
                side_effect=lambda connection, schema_name, stream_id: f'stream-{schema_name}',
            ))
            rglob = stack.enter_context(patch.object(Path, 'rglob', return_value=input_paths))
            stack.enter_context(patch.object(Path, 'is_file', return_value=True))
            storage_client.return_value.bucket.return_value.get_blob.side_effect = blobs.__getitem__
            load_all_calval_files.load()

        return output_directory, blobs, rglob, get_schema, get_stream

    def test_routes_seven_source_types_in_one_input_traversal(self):
        assets = [(str(index), [source_type]) for index, source_type in enumerate(self.source_types, start=100)]

        output_directory, blobs, rglob, get_schema, get_stream = self._run_loader_for_assets(assets, self.source_types)

        rglob.assert_called_once_with('*')
        self.assertEqual(get_schema.call_count, len(self.source_types))
        self.assertEqual(get_stream.call_count, len(self.source_types))
        for (asset_id, (source_type,)), blob in zip(assets, blobs.values()):
            self.assertEqual(blob.download_as_bytes.call_count, 1)
            output_path = output_directory / source_type / asset_id / f'stream-{source_type}' / f'cal-{asset_id}.xml'
            self.assertTrue(output_path.is_file())

    def test_probe_schema_does_not_match_sonde_body_schema(self):
        assets = [('201', ['exo2fdom'])]

        output_directory, _, _, _, get_stream = self._run_loader_for_assets(assets, ['exo2', 'exo2fdom'])

        get_stream.assert_called_once()
        self.assertTrue((output_directory / 'exo2fdom' / '201' / 'stream-exo2fdom' / 'cal-201.xml').is_file())
        self.assertFalse((output_directory / 'exo2').exists())

    def test_legacy_schema_routes_by_normalized_name_and_looks_up_raw_name(self):
        assets = [('301', ['exoconductivity'])]

        output_directory, _, _, _, get_stream = self._run_loader_for_assets(assets, ['exo2conductivity'])

        self.assertEqual(get_stream.call_args.args[1], 'exoconductivity')
        output_path = output_directory / 'exo2conductivity' / '301' / 'stream-exoconductivity' / 'cal-301.xml'
        self.assertTrue(output_path.is_file())

    def test_preserves_single_source_type_and_schema_override(self):
        assets = [('101', ['custom-exo2-schema'])]

        output_directory, _, _, _, _ = self._run_loader_for_assets(
            assets,
            ['exo2'],
            schema_names=['custom-exo2-schema'],
        )

        output_path = output_directory / 'exo2' / '101' / 'stream-custom-exo2-schema' / 'cal-101.xml'
        self.assertTrue(output_path.is_file())

    def test_pairs_multiple_source_types_with_schema_names_by_position(self):
        assets = [('101', ['first_raw']), ('102', ['second_raw'])]

        output_directory, _, _, _, get_stream = self._run_loader_for_assets(
            assets, ['first', 'second'], ['first_raw', 'second_raw']
        )

        self.assertEqual(get_stream.call_count, 2)
        self.assertTrue((output_directory / 'first' / '101' / 'stream-first_raw' / 'cal-101.xml').is_file())
        self.assertTrue((output_directory / 'second' / '102' / 'stream-second_raw' / 'cal-102.xml').is_file())

    def test_rejects_mismatched_list_lengths(self):
        with self.assertRaisesRegex(ValueError, 'same number of values'):
            self._run_loader_for_assets([], ['first', 'second'], ['first_raw'])

    def test_strips_list_whitespace_and_rejects_empty_entries(self):
        output_directory, _, _, _, _ = self._run_loader_for_assets(
            [('101', ['first_raw'])], [' first '], [' first_raw ']
        )
        self.assertTrue((output_directory / 'first' / '101' / 'stream-first_raw' / 'cal-101.xml').is_file())
        with self.assertRaisesRegex(ValueError, 'non-empty values'):
            self._run_loader_for_assets([], ['first', '  '])

    def test_processes_all_matching_database_schema_names(self):
        assets = [('401', ['unrelated', 'exo', 'exo2'])]

        output_directory, _, _, _, get_stream = self._run_loader_for_assets(assets, ['exo2'])

        self.assertEqual([call.args[1] for call in get_stream.call_args_list], ['exo', 'exo2'])
        self.assertTrue((output_directory / 'exo2' / '401' / 'stream-exo' / 'cal-401.xml').is_file())
        self.assertTrue((output_directory / 'exo2' / '401' / 'stream-exo2' / 'cal-401.xml').is_file())


class GetAvroSchemaNamesTests(unittest.TestCase):
    def test_returns_all_raw_schema_names_from_database(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value
        cursor.fetchall.return_value = [('pluvio_raw',), ('pluvio_raw_v2',)]

        self.assertEqual(get_avro_schema_names(connection, 123), ['pluvio_raw', 'pluvio_raw_v2'])
        cursor.execute.assert_called_once()
        cursor.fetchall.assert_called_once_with()
        cursor.close.assert_called_once_with()

    def test_logs_when_no_schema_names_exist(self):
        connection = MagicMock()
        connection.cursor.return_value.fetchall.return_value = []

        with self.assertLogs(level='ERROR'):
            self.assertEqual(get_avro_schema_names(connection, 123), [])