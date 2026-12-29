"""A finished span goes into the buffer as a whole or not at all."""
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import full_cmorization as f
import publish_span as ps

MEMBER = 'CMIP/AWI/MODEL/1pctCO2/r1i1p1f1/glb'
TAS = f'{MEMBER}/mon/tas/tavg/g271/v20261201/tas_185001-185012.nc'
FX = f'{MEMBER}/fx/rootd/ti/g235/v20261201/rootd.nc'


class Tests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name)
        self.root = self.base / 'buffer'
        self.root.mkdir()

    def span(self, name='18500101-18591231', files=(TAS, FX), text='new'):
        campaign = self.base / 'results' / name
        staging = self.base / 'staging' / name / 'MIP-DRS7'
        campaign.mkdir(parents=True)
        staging.mkdir(parents=True)
        (campaign / 'MIP-DRS7').symlink_to(staging)
        out = []
        for relative in files:
            path = campaign / 'MIP-DRS7/CMIP7' / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
            out.append(str(path))
        return campaign, out

    def settings(self, **change):
        return ps.check_config(dict(root=str(self.root), fx_year=1850, **change))

    def old(self, relative=TAS):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('old')
        return path

    def test_new_span_is_moved_readable(self):
        campaign, files = self.span()
        self.assertEqual(ps.publish(campaign, self.settings(), files), 2)
        self.assertEqual((self.root / TAS).read_text(), 'new')
        self.assertEqual((self.root / TAS).stat().st_mode & 0o777, 0o644)
        self.assertFalse(Path(files[0]).exists())
        self.assertTrue(ps.is_published(campaign))
        self.assertEqual(ps.publish(campaign, self.settings(), files), 0)

    def test_only_the_first_span_delivers_fixed_files_in_any_order(self):
        later, later_files = self.span('18600101-18691231', (TAS.replace('1850', '1860'), FX), 'later')
        self.assertEqual(ps.publish(later, self.settings(), later_files), 1)
        self.assertFalse((self.root / FX).exists())
        self.assertTrue(Path(later_files[1]).exists())
        first, files = self.span()
        ps.publish(first, self.settings(), files)
        self.assertEqual((self.root / FX).read_text(), 'new')

    def refused(self, campaign, settings, files, text):
        with self.assertRaisesRegex(ValueError, text):
            ps.publish(campaign, settings, files)
        self.assertTrue(all(Path(p).exists() for p in files))
        self.assertFalse((campaign / ps.PLAN).exists())

    def test_problems_stop_before_anything_moves(self):
        campaign, files = self.span()
        self.refused(campaign, self.settings(), files[:1], 'without a passed product')
        self.old()
        self.refused(campaign, self.settings(), files, 'exists already')
        self.assertEqual((self.root / TAS).read_text(), 'old')
        self.assertFalse((self.root / FX).exists())

    def test_missing_validated_file_stops(self):
        campaign, files = self.span()
        with self.assertRaisesRegex(ValueError, 'validated file is missing'):
            ps.publish(campaign, self.settings(), [*files, files[0] + 'x'])
        self.assertFalse((self.root / TAS).exists())

    def test_replace_withdraws_the_old_file(self):
        self.old()
        campaign, files = self.span(files=(TAS,))
        settings = self.settings(replace=True, withdrawn=str(self.base / 'withdrawn'))
        ps.publish(campaign, settings, files)
        self.assertEqual((self.root / TAS).read_text(), 'new')
        self.assertEqual((self.base / 'withdrawn' / TAS).read_text(), 'old')

    def test_replace_needs_a_file_to_replace(self):
        self.old()
        campaign, files = self.span()
        self.refused(campaign, self.settings(replace=True, withdrawn=str(self.base / 'withdrawn')), files,
                     'nothing to replace')
        self.assertEqual((self.root / TAS).read_text(), 'old')

    def test_interrupted_at_every_rename_is_resumed(self):
        for stop in range(4):
            with self.subTest(stop=stop):
                self.setUp()
                self.old()
                self.old(FX)
                campaign, files = self.span()
                settings = self.settings(replace=True, withdrawn=str(self.base / 'withdrawn'))
                calls, rename = [], os.rename

                def broken(a, b):
                    if len(calls) == stop:
                        raise OSError('killed')
                    calls.append(a)
                    rename(a, b)
                with patch.object(ps.os, 'rename', broken), self.assertRaises(OSError):
                    ps.publish(campaign, settings, files)
                self.assertFalse(ps.is_published(campaign))
                ps.publish(campaign, settings, files)
                for relative in (TAS, FX):
                    self.assertEqual((self.root / relative).read_text(), 'new')
                    self.assertEqual((self.base / 'withdrawn' / relative).read_text(), 'old')

    def test_config_is_checked(self):
        for bad in (dict(replace=True), dict(withdrawn='/x'), dict(fx_year='1850'), dict(other=1),
                    dict(root='/no/such')):
            with self.subTest(bad), self.assertRaises(ValueError):
                ps.check_config({**dict(root=str(self.root), fx_year=1850), **bad})
        self.assertIsNone(ps.check_config(None))

    def campaign(self, state='PASS', publish=True):
        campaign, files = self.span()
        states = {p: [os.stat(p).st_size, os.stat(p).st_mtime_ns] for p in files}
        config = dict(publish=self.settings() if publish else None)
        f.write(campaign / 'plan.json', dict(signature=dict(config=config)))
        rows = [dict(compound=c, year=1850, key=k, status='READY')
                for c, k in (('atmos.tas', 'a'), ('land.rootd', 'b'))]
        f.write(campaign / 'coverage.json', rows)
        for key, path in zip('ab', files):
            f.write(campaign / 'status' / f'{key}.json', dict(key=key, status='PASS', validation=dict(
                files=[path], output_state={path: states[path]})))
        if state != 'PASS':
            f.write(campaign / 'status/b.json', dict(key='b', status=state, error='x'))
        return campaign, files

    def run_report(self, campaign):
        real = f.support_module
        quiet = type('Quiet', (), dict(write_report=staticmethod(lambda *a, **k: None)))
        with patch.object(f, 'support_module', lambda n: real(n) if n == 'publish_span' else quiet):
            return f.report_and_publish(campaign)

    def test_report_job_publishes_a_complete_span_once(self):
        campaign, files = self.campaign()
        self.assertEqual(self.run_report(campaign), 0)
        self.assertEqual((self.root / TAS).read_text(), 'new')
        self.assertEqual(self.run_report(campaign), 0)
        self.assertEqual(json.loads((campaign / 'report/summary.json').read_text())['conversion_status'], 'COMPLETE')

    def test_report_job_does_not_publish_with_a_failure(self):
        campaign, files = self.campaign('FAILED')
        self.assertEqual(self.run_report(campaign), 1)
        self.assertFalse((self.root / TAS).exists())

    def test_report_job_resumes_an_interrupted_publication(self):
        campaign, files = self.campaign()
        with patch.object(os, 'rename', side_effect=OSError('killed')), self.assertRaises(OSError):
            self.run_report(campaign)
        self.assertEqual(self.run_report(campaign), 0)
        self.assertTrue((self.root / FX).exists())

    def test_without_the_setting_nothing_is_published(self):
        campaign, files = self.campaign(publish=False)
        self.assertEqual(self.run_report(campaign), 0)
        self.assertTrue(Path(files[0]).exists())
        self.assertFalse((self.root / TAS).exists())


if __name__ == '__main__':
    unittest.main()
