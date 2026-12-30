"""The conversion is submitted only when every array fits an account's submit limit."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
import time
from unittest import TestCase
from unittest.mock import patch

import full_cmorization as f

CONFIG = dict(memory='8G', concurrency=24, shards=24, batch_products=64, batch_target_seconds=7200,
              python='python', repo='/repo', planner_memory='12G', planner_cpus=4, account='a1',
              accounts=['a2', 'a3'], submit_limit=100, product_memory={'*.day.glb': '24G'})
# Seven 24G products and five 8G ones, one array element each.
TASKS = ([dict(compound=f'ocean.v{i}.tavg-u-hxy-sea.day.glb', key=f'1850__d{i}') for i in range(7)]
         + [dict(compound=f'atmos.v{i}.tavg-u-hxy-u.mon.glb', key=f'1850__m{i}') for i in range(5)])


class SubmitRoomTests(TestCase):
    def submit(self, queued, retry=False, marker=False):
        """Run submit_workers with ``queued`` jobs per account; return the sbatch calls and the campaign."""
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        campaign = Path(self.tmp.name)
        (campaign / 'tasks.json').write_text(json.dumps(TASKS))
        if marker:
            (campaign / 'submission.json').write_text('{}')
        calls = []

        def batch(config, command, logfile, name, extra=(), memory=None, cpus=1, account=None):
            calls.append(dict(name=name, memory=memory, extra=list(extra), account=account, command=command))
            return str(100 + len(calls))
        with patch.object(f, 'batch', side_effect=batch), \
                patch.object(f, 'queued_elements', side_effect=lambda account: queued[account]), \
                patch.object(f, 'plan_task_batches',
                             side_effect=lambda tasks, *a, **k: [([i], 1.0) for i in range(len(tasks))]), \
                patch.dict('os.environ', {}, clear=False) as env:
            env.pop('ESM_ACCOUNT', None)
            result = f.submit_workers(campaign, dict(CONFIG, submit_lock=str(campaign / 'submit.lock')), retry=retry)
        return calls, campaign, result

    def test_all_jobs_go_to_the_launch_account_while_it_has_room(self):
        calls, campaign, _ = self.submit(dict(a1=0, a2=0, a3=0))
        self.assertEqual([(c['name'], c['account']) for c in calls],
                         [('cmor-full', 'a1'), ('cmor-full', 'a1'), ('cmor-report', 'a1')])
        marker = json.loads((campaign / 'submission.json').read_text())
        self.assertEqual([a['account'] for a in marker['worker_arrays']], ['a1', 'a1'])
        self.assertEqual(marker['report'], '103')

    def test_each_job_goes_to_the_first_account_with_room_for_it(self):
        # Limit 100 less margin 10 leaves a1 2, a2 9 and a3 90: the 24G array
        # (7 elements) fits a2, the 8G array (5) then only a3, the report a1.
        calls, _, _ = self.submit(dict(a1=88, a2=81, a3=0))
        self.assertEqual([(c['name'], c['memory'], c['account']) for c in calls],
                         [('cmor-full', '24G', 'a2'), ('cmor-full', '8G', 'a3'), ('cmor-report', '12G', 'a1')])

    def test_without_room_only_a_retry_job_is_submitted(self):
        calls, campaign, result = self.submit(dict(a1=86, a2=90, a3=85))
        self.assertEqual(result, 0)
        self.assertEqual(len(calls), 1)
        retry = calls[0]
        self.assertEqual((retry['name'], retry['account']), ('cmor-submit', 'a1'))
        self.assertEqual(retry['extra'], ['--begin=now+30minutes'])
        self.assertIn(f'--submit-workers {campaign}', retry['command'])
        self.assertFalse((campaign / 'submission.json').exists())
        wait = json.loads((campaign / 'submission_wait.json').read_text())
        self.assertEqual(wait['arrays'], [7, 5])
        self.assertEqual(wait['room'], dict(a1=4, a2=0, a3=5))

    def test_retry_after_submission_does_nothing(self):
        calls, _, result = self.submit(dict(a1=0, a2=0, a3=0), retry=True, marker=True)
        self.assertEqual((calls, result), ([], 0))
        with self.assertRaisesRegex(ValueError, 'Already submitted'):
            self.submit(dict(a1=0, a2=0, a3=0), marker=True)

    def test_an_array_above_the_limit_is_an_error(self):
        with patch.dict(CONFIG, submit_limit=15), self.assertRaisesRegex(ValueError, 'batch_products'):
            self.submit(dict(a1=0, a2=0, a3=0))

    def test_spans_that_submit_together_do_not_count_the_same_room(self):
        """Five 1pctCO2 decades passed their gates in one second (2026-12-30) and all exceeded the limit."""
        with TemporaryDirectory() as tmp:
            config = dict(CONFIG, accounts=[], submit_limit=30, submit_lock=str(Path(tmp) / 'submit.lock'))
            queued, results = [], []

            def count(account):
                room = len(queued)
                time.sleep(0.2)  # the other span would count the same room here
                return room

            def batch(config, command, logfile, name, extra=(), memory=None, cpus=1, account=None):
                first, last = next((e[8:].split('%')[0].split('-') for e in extra if e.startswith('--array=')), (0, 0))
                queued.extend([name] * (int(last) - int(first) + 1))
                return str(100 + len(queued))
            spans = [Path(tmp) / str(i) for i in range(2)]
            for span in spans:
                span.mkdir()
                (span / 'tasks.json').write_text(json.dumps(TASKS))
            with patch.object(f, 'batch', side_effect=batch), patch.object(f, 'queued_elements', side_effect=count), \
                    patch.object(f, 'plan_task_batches',
                                 side_effect=lambda tasks, *a, **k: [([i], 1.0) for i in range(len(tasks))]), \
                    patch.dict('os.environ', {}, clear=False) as env:
                env.pop('ESM_ACCOUNT', None)
                threads = [Thread(target=lambda s=s: results.append(f.submit_workers(s, config))) for s in spans]
                for thread in threads:
                    thread.start()
                for thread in threads:
                    thread.join()
            # Room for 20: one span takes 13, the other waits instead of adding its own 13.
            self.assertEqual(results, [0, 0])
            self.assertEqual(sorted((s / 'submission.json').exists() for s in spans), [False, True])
            self.assertEqual(sorted((s / 'submission_wait.json').exists() for s in spans), [False, True])
            self.assertEqual(len(queued), 14)

    def test_the_lock_is_shared_by_all_campaigns_of_the_user(self):
        with TemporaryDirectory() as home, patch.dict('os.environ', HOME=home):
            with f.submission_lock({}):
                self.assertTrue((Path(home) / '.cache/pycmor-submit.lock').exists())

    def test_no_room_even_for_a_retry_is_an_error(self):
        with self.assertRaisesRegex(ValueError, 'No account has room'):
            self.submit(dict(a1=90, a2=95, a3=100))
