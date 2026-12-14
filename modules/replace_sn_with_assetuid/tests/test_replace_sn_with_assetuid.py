#!usr/bin/env python3
import os
import shutil
import glob
from structlog import get_logger
from pathlib import Path
from unittest import TestCase
from replace_sn_with_assetuid.replace_sn_with_assetuid import load_assetuid

log = get_logger()


class LoadAssetuidTest(TestCase):

    def setUp(self):
        fixture_root = Path(__file__).parent / 'pfs'
        self.data_path = fixture_root / 'DATA_PATH'
        self.map_path = fixture_root / 'MAP_PATH'
        self.relative_path_index: int = int('3')
        print(f'final oself.source_typeutput path is: {Path(self.out_path)}')
    #
    def test_load_assetuid(self):
        # clean up the output directory left from previous testing
        if os.path.exists(self.out_path):
            shutil.rmtree(self.out_path)
        load_assetuid(data_path = self.data_path, map_path = self.map_path, out_path = self.out_path, relative_path_index = self.relative_path_index)
        for path in glob.glob(f'{self.out_path}/*/**/', recursive=True):
            print('path : ', path)
            self.assertTrue(Path(path).exists())


if __name__ == '__main__':
    import unittest
    unittest.main()
