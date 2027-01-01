import importlib.util,tempfile,unittest

from pathlib import Path

module=Path(__file__).resolve().parents[1]/'deploy/example_deployment/archive_runtime.py'

spec=importlib.util.spec_from_file_location('archive_runtime',module)

archive_module=importlib.util.module_from_spec(spec);spec.loader.exec_module(archive_module)



class ArchiveTests(unittest.TestCase):

    def test_history_archived_and_configuration_and_rules_retained(self):

        with tempfile.TemporaryDirectory() as tmp:

            root=Path(tmp);runtime=root/'runtime';ws=runtime/'bybit_public/bybit_ws_sanity_v0_2'

            (ws/'logs').mkdir(parents=True);(ws/'logs/opportunity_transaction_audit.jsonl').write_text('old evidence')

            (ws/'state').mkdir();(ws/'state/instrument_rules.json').write_text('rules')

            (ws/'state/scanner_state.json').write_text('old state')

            (ws/'config.json').write_text('unchanged config')

            archive_module.archive(runtime,root/'archive')

            self.assertEqual((ws/'config.json').read_text(),'unchanged config')

            self.assertEqual((ws/'state/instrument_rules.json').read_text(),'rules')

            self.assertEqual(list((ws/'logs').iterdir()),[])

            self.assertFalse((ws/'state/scanner_state.json').exists())

            self.assertEqual((root/'archive/bybit_public/bybit_ws_sanity_v0_2/logs/opportunity_transaction_audit.jsonl').read_text(),'old evidence')



    def test_rejects_archive_inside_runtime(self):

        with tempfile.TemporaryDirectory() as tmp:

            with self.assertRaises(ValueError):archive_module.archive(tmp,Path(tmp)/'archive')

