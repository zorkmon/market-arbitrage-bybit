import sys

import tempfile

import unittest

from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src/arbitrage_dashboard_v0_1'))

from dashboard_data import command_in_project



class ProcessScopeTests(unittest.TestCase):

    def test_script_path_belongs_only_to_its_project(self):

        with tempfile.TemporaryDirectory() as tmp:

            root=Path(tmp)/'release';root.mkdir()

            self.assertTrue(command_in_project(f'python "{root / "scanner.py"}"',root))

            self.assertFalse(command_in_project(f'python "{Path(tmp) / "other/scanner.py"}"',root))

            self.assertFalse(command_in_project(f'python -c "print({root})"',root))



    def test_current_symlink_is_same_project(self):

        with tempfile.TemporaryDirectory() as tmp:

            root=Path(tmp)/'release';root.mkdir()

            link=Path(tmp)/'current'

            try:

                link.symlink_to(root,target_is_directory=True)

            except OSError:

                self.skipTest('Host does not permit creating directory symlinks')

            self.assertTrue(command_in_project(f'python "{link / "scanner.py"}"',root))

