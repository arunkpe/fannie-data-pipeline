"""Offline regression tests using synthetic panel rows and mocked HTTP responses."""
import contextlib
import importlib
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
import fannie_download as download
import fannie_sequences as sequences


def row(loan, period, status='0', fields=114):
    values = [''] * fields
    if fields == 114:
        values[1], values[2], values[15], values[39] = loan, period, '30', status
    return '|'.join(values)


def archive(path, rows):
    with zipfile.ZipFile(path, 'w', zipfile.ZIP_DEFLATED) as z:
        z.writestr('synthetic.csv', '\n'.join(rows) + '\n')


class DownloadTests(unittest.TestCase):
    def setUp(self):
        download._token_cache = {'token': None, 'expires_at': 0}

    def test_import_has_no_credentials_or_filesystem_requirement(self):
        with patch.dict(os.environ, {}, clear=True), patch.object(Path, 'mkdir') as mkdir, patch.object(download.requests, 'post') as post:
            importlib.reload(download)
            mkdir.assert_not_called(); post.assert_not_called()

    def test_missing_credentials_fail_before_request(self):
        with patch.dict(os.environ, {}, clear=True), patch.object(download.requests, 'post') as post:
            with self.assertRaisesRegex(RuntimeError, 'FANNIE_CLIENT_ID'):
                download.get_auth_headers()
            post.assert_not_called()

    def test_existing_valid_archive_skips_download(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / '2017Q1.zip'
            archive(path, [row('A', '012017')])
            with patch.object(download, 'RAW_DIR', Path(temp)), patch.object(download, 'get_signed_urls', return_value=['https://example.invalid/file']), patch.object(download.requests, 'get') as get:
                self.assertEqual(download.download_quarter(2017, 'Q1'), [path])
                get.assert_not_called()

    def test_error_does_not_print_signed_url(self):
        secret_url = 'https://example.invalid/file?signature=synthetic-private-value'
        output = io.StringIO()
        with tempfile.TemporaryDirectory() as temp, patch.object(download, 'RAW_DIR', Path(temp)), patch.object(download, 'get_signed_urls', return_value=[secret_url]), patch.object(download.requests, 'get', side_effect=RuntimeError(secret_url)), contextlib.redirect_stdout(output):
            with self.assertRaises(RuntimeError) as error:
                download.download_quarter(2017, 'Q1', max_retries=1)
        self.assertNotIn('synthetic-private-value', str(error.exception))
        self.assertNotIn('synthetic-private-value', output.getvalue())

    def test_corrupt_archive_not_accepted(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'bad.zip'; path.write_bytes(b'not-a-zip')
            self.assertFalse(download._zip_ok(path))


class PanelTests(unittest.TestCase):
    def run_rows(self, root, rows):
        raw, out = root / 'raw', root / 'sequences'; raw.mkdir()
        archive(raw / '2017Q1.zip', rows)
        with patch.object(sequences, 'RAW', raw), patch.object(sequences, 'OUT', out), contextlib.redirect_stdout(io.StringIO()):
            sequences.process_quarter('2017Q1')
        return out

    def test_grouping_sorting_gaps_and_unknown_preserved(self):
        with tempfile.TemporaryDirectory() as temp:
            out = self.run_rows(Path(temp), [row('A', '032017', 'XX'), row('A', '012017', '0'), row('B', '022017', '1')])
            loans = pq.read_table(out / '2017Q1.parquet').to_pylist()
            self.assertEqual(len(loans), 2)
            self.assertEqual(loans[0]['months'], ['012017', '032017'])
            self.assertEqual(loans[0]['states'], ['0', 'XX'])
            self.assertEqual(loans[0]['n_missing_months'], 1)
            qa = json.loads((out / '2017Q1.qa.json').read_text())
            self.assertEqual(qa['input_rows'], 3)

    def test_duplicate_month_rejected_without_published_file(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            with self.assertRaisesRegex(ValueError, 'Duplicate loan-month'):
                self.run_rows(root, [row('A', '012017'), row('A', '012017')])
            self.assertFalse((root / 'sequences/2017Q1.parquet').exists())
            self.assertFalse((root / 'sequences/2017Q1.parquet.part').exists())

    def test_reappearing_loan_group_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            with self.assertRaisesRegex(ValueError, 'strictly grouped'):
                self.run_rows(Path(temp), [row('A', '012017'), row('B', '012017'), row('A', '022017')])

    def test_wrong_schema_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            with self.assertRaisesRegex(ValueError, 'expected 114 fields'):
                self.run_rows(Path(temp), [row('A', '012017', fields=108)])


if __name__ == '__main__':
    unittest.main()
