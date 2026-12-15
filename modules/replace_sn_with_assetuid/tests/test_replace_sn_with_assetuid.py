#!usr/bin/env python3
import tempfile
from pathlib import Path
from unittest import TestCase

from replace_sn_with_assetuid.replace_sn_with_assetuid import load_assetuid


class LoadAssetuidTest(TestCase):

    def setUp(self):
        fixture_root = Path(__file__).resolve().parent / 'pfs'
        self.data_path = fixture_root / 'DATA_PATH'
        self.map_path = fixture_root / 'MAP_PATH'
        temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(temp_dir.cleanup)
        self.out_path = Path(temp_dir.name) / 'out'
        # Mirrors RELATIVE_PATH_INDEX=3 for /pfs/DATA_PATH in the pipeline: keep sensor/year/month/day/...
        self.relative_path_index = len(self.data_path.parts)

    def test_load_assetuid(self):
        load_assetuid(data_path=self.data_path, map_path=self.map_path, out_path=self.out_path,
                      relative_path_index=self.relative_path_index)
        source = (self.data_path / 'exo2fdom/2025/09/10/13J101421/data'
                  / 'exo2fdom_13J101421_2025-09-10_log_logjam_prod_exo2_16231_ea81649129f10e41ae4f6b29fc0032d4.csv.parquet')
        expected = (self.out_path / 'exo2fdom/2025/09/10/16231/data'
                    / 'exo2fdom_16231_2025-09-10_log_logjam_prod_exo2_16231_ea81649129f10e41ae4f6b29fc0032d4.csv.parquet')
        self.assertEqual([p for p in self.out_path.rglob('*') if p.is_file()], [expected])
        self.assertTrue(expected.is_symlink())
        self.assertEqual(expected.resolve(), source.resolve())

    def test_unmapped_serial_number_is_skipped(self):
        empty_map = self.out_path.parent / 'empty_map'
        empty_map.mkdir()
        load_assetuid(data_path=self.data_path, map_path=empty_map, out_path=self.out_path,
                      relative_path_index=self.relative_path_index)
        self.assertFalse(self.out_path.exists())


if __name__ == '__main__':
    import unittest
    unittest.main()
