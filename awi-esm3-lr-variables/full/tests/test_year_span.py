"""A conversion covers any span of whole years, independent of the model's leg length."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

import full_cmorization as f
import start_verified_leg as s


def legs_on_disk(root, *legs):
    for leg in legs:
        (root/'outdata/lpj_guess'/leg).mkdir(parents=True)
    return root


class SpanTests(TestCase):
    def test_span_period_takes_years_or_dates(self):
        self.assertEqual(f.span_period('1850-1859'), '18500101-18591231')
        self.assertEqual(f.span_period('18500101-18591231'), '18500101-18591231')
        for bad in ('18500201-18591231', '1859-1850', '1850', 'latest'):
            with self.assertRaises(ValueError):
                f.span_period(bad)

    def test_span_takes_every_leg_holding_its_years(self):
        with TemporaryDirectory() as tmp:
            root = legs_on_disk(Path(tmp), '18500101-18541231', '18550101-18591231', '18600101-18641231')
            self.assertEqual(f.span_legs(root, '18500101-18591231'), ['18500101-18541231', '18550101-18591231'])
            # A span need not start or end with a leg.
            self.assertEqual(f.span_legs(root, '18520101-18571231'), ['18500101-18541231', '18550101-18591231'])
            self.assertEqual(f.span_legs(root, '18500101-18541231'), ['18500101-18541231'])
            self.assertEqual(f.leg_of(f.span_legs(root, '18500101-18641231'), 1857), '18550101-18591231')

    def test_span_with_a_missing_or_overlapping_leg_is_refused(self):
        with TemporaryDirectory() as tmp:
            root = legs_on_disk(Path(tmp), '18500101-18541231', '18600101-18641231')
            with self.assertRaisesRegex(ValueError, 'No leg holds years 1855-1859'):
                f.span_legs(root, '18500101-18641231')
            # The header prefetch takes whatever legs exist.
            self.assertEqual(f.span_legs(root, '18500101-18641231', complete=False),
                             ['18500101-18541231', '18600101-18641231'])
        with TemporaryDirectory() as tmp:
            root = legs_on_disk(Path(tmp), '18500101-18591231', '18550101-18591231')
            with self.assertRaisesRegex(ValueError, 'Overlapping'):
                f.span_legs(root, '18500101-18591231')

    def test_select_checks_every_leg_of_the_span(self):
        with TemporaryDirectory() as tmp:
            root = legs_on_disk(Path(tmp), '18500101-18541231', '18550101-18591231')
            checked = []
            def verify(selector, experiment, leg):
                checked.append(leg)
                if leg == '18550101-18591231':
                    raise ValueError(f'{leg}: LPJG merge has not completed')
                return 'compute', 'merge'
            with patch.object(f, 'verify_leg', side_effect=verify):
                with self.assertRaisesRegex(ValueError, '18550101-18591231: LPJG merge'):
                    f.select_leg(root, '1850-1859')
            self.assertEqual(checked, ['18500101-18541231', '18550101-18591231'])
            with patch.object(f, 'verify_leg', return_value=('compute', 'merge')):
                selected = f.select_leg(root, '1850-1859')
            self.assertEqual(selected['period'], '18500101-18591231')
            self.assertEqual(selected['legs'], ['18500101-18541231', '18550101-18591231'])
            self.assertEqual(set(selected['merge']), set(selected['legs']))

    def test_decades_do_not_depend_on_the_legs(self):
        def windows(period, configured='aligned'):
            years = range(int(period[:4]), int(period[9:13]) + 1)
            return f.decadal_windows(period, years, configured)
        self.assertEqual(windows('18500101-18591231'), {1859: (1850, 1859)})
        self.assertEqual(windows('18500101-18691231'), {1859: (1850, 1859), 1869: (1860, 1869)})
        # An unaligned span plans the decade whose last year it holds, reading back before it.
        self.assertEqual(windows('18550101-18641231'), {1859: (1850, 1859)})
        self.assertEqual(windows('20200101-20211231'), {})
        self.assertEqual(windows('18500101-18541231'), {})
        # Without a configured window: the ten years ending with the span, as before.
        self.assertEqual(windows('31900101-31991231', None), {3199: (3190, 3199)})
        # amip publishes from 1979 after spin-up: no decade may read the spin-up years.
        self.assertEqual(f.decadal_windows('19790101-19811231', range(1979, 1982), 'aligned', 1979), {})
        self.assertEqual(f.decadal_windows('19820101-19911231', range(1982, 1992), 'aligned', 1979),
                         {1989: (1980, 1989)})
        years = range(1850, 1860)
        self.assertEqual(f.climatology_window({1859: (1850, 1859)}, 1859, years, 'aligned'), (1850, 1859))
        self.assertEqual(f.climatology_window({1859: (1850, 1859)}, 1859, years, None), (1850, 1859))

    def test_legs_that_ran_differently_are_not_one_span(self):
        legs = ['18500101-18541231', '18550101-18591231']
        identity = dict(grid='TCO95-land / CORE3', ghg_forcing='time_varying', ozone='prognostic')
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            with patch.object(f, 'identify', return_value=identity):
                self.assertEqual(f.identify_span(root, legs, {}), identity)
            other = {legs[0]: identity, legs[1]: dict(identity, ghg_forcing='fixed')}
            with patch.object(f, 'identify', side_effect=lambda e, leg, c: other[leg]), \
                    self.assertRaisesRegex(ValueError, r"SPAN_IDENTITY: 18550101-18591231 .*\['ghg_forcing'\]"):
                f.identify_span(root, legs, {})

    def test_legs_with_different_staged_grids_are_not_one_span(self):
        legs = ['18500101-18541231', '18550101-18591231']
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for leg, cells in zip(legs, ('1 2\n', '1 3\n')):
                work = root/f'run_{leg}'/'work'
                work.mkdir(parents=True)
                (work/'ece_gridlist_TCO95.txt').write_text(cells)
            f.support_module('leg_files').configure(root/'digests.json')
            with patch.object(f, 'identify', return_value=dict(grid='TCO95-land / CORE3')), \
                    self.assertRaisesRegex(ValueError, 'SPAN_IDENTITY: the legs staged different ece_gridlist'):
                f.identify_span(root, legs, {})
            (root/f'run_{legs[1]}'/'work/ece_gridlist_TCO95.txt').write_text('1 2\n')
            with patch.object(f, 'identify', return_value=dict(grid='TCO95-land / CORE3')):
                f.identify_span(root, legs, {})

    def test_lpj_tables_come_from_the_leg_of_the_year(self):
        raw = f.module(f.RULES/'raw_adapter.py', 'test_span_raw_adapter')
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for leg in ('18500101-18541231', '18550101-18591231'):
                (root/'outdata/lpj_guess'/leg).mkdir(parents=True)
                (root/'outdata/lpj_guess'/leg/'agpp.out').write_text('Lon Lat Year\n')
            raw.EXP, raw.LEGS, raw.PERIOD = root, ['18500101-18541231', '18550101-18591231'], '18500101-18541231'
            raw.YEARS = [1856]
            self.assertEqual(raw.inputs('lpj_guess', r'agpp\.out'),
                             [root/'outdata/lpj_guess/18550101-18591231/agpp.out'])
            raw.YEARS = [1854, 1855]
            self.assertEqual(len(raw.inputs('lpj_guess', r'agpp\.out')), 2)
            self.assertEqual(raw.leg_for(1854), '18500101-18541231')

    def test_planner_indexes_the_lpj_tables_of_every_leg(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for leg in ('18500101-18541231', '18550101-18591231', '18600101-18641231'):
                (root/'outdata/lpj_guess'/leg).mkdir(parents=True)
                (root/'outdata/lpj_guess'/leg/'agpp.out').write_text('')
            index = f.input_source_index(root, ['18500101-18541231', '18550101-18591231'])
            self.assertEqual([p.parent.name for p in index['lpj_guess']], ['18500101-18541231', '18550101-18591231'])


class SpanStartTests(TestCase):
    def test_every_leg_is_audited_and_the_audits_combined(self):
        legs = ['18500101-18541231', '18550101-18591231']
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            campaign = root/'campaign'
            s.f.write(campaign/'representative_test/submission.json', dict(workers='test', gate='gate'))
            config = dict(results=str(root/'results'), python='python')
            def audit(argv, **kwargs):
                leg = argv[argv.index('--leg') + 1]
                status = 'REVIEW_REQUIRED' if leg == legs[1] else 'PASS'
                s.f.write(argv[argv.index('--output') + 1],
                          dict(environment={}, checks=[dict(id='cadence', status=status)], leg=leg))
            with patch.dict(os.environ, {'SLURM_JOB_ID': 'fixture'}), \
                    patch.object(s.f, 'load_config', return_value=config), \
                    patch.object(s.f, 'select_leg', return_value=dict(legs=legs)) as select, \
                    patch.object(s.subprocess, 'run', side_effect=audit) as run, \
                    patch.object(s.f, 'plan', return_value=campaign) as plan, \
                    patch.object(s.r, 'prepare'), patch.object(s.r, 'submit'):
                s.start(root, '1850-1859', root/'config.json')
            select.assert_called_once_with(root.resolve(), '18500101-18591231')
            self.assertEqual([c.args[0][c.args[0].index('--leg') + 1] for c in run.call_args_list], legs)
            args, used = plan.call_args.args
            self.assertEqual(args.leg, '18500101-18591231')
            combined = json.loads(Path(used['source_audit_report']).read_text())
            self.assertEqual(combined['leg'], '18500101-18591231')
            self.assertEqual(combined['legs'], legs)
            self.assertEqual([(c['leg'], c['status']) for c in combined['checks']],
                             [(legs[0], 'PASS'), (legs[1], 'REVIEW_REQUIRED')])
            self.assertEqual(combined['counts'], {'PASS': 1, 'REVIEW_REQUIRED': 1})
