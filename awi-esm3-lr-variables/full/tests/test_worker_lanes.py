"""Array tasks of the default memory size convert several products at once."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

import full_cmorization as f

CONFIG = dict(memory='16G', concurrency=24, shards=24, batch_products=4, batch_target_seconds=600,
              python='python', repo='/repo', planner_memory='12G', planner_cpus=4, account='a1',
              worker_lanes=3, product_memory={'*.day.glb': '24G'})
# Twelve products of the default size and two daily ones.
TASKS = ([dict(compound=f'atmos.v{i}.tavg-u-hxy-u.mon.glb', key=f'1850__m{i}', year=1850) for i in range(12)]
         + [dict(compound=f'ocean.v{i}.tavg-u-hxy-sea.day.glb', key=f'1850__d{i}', year=1850) for i in range(2)])


class Child:
    """subprocess.Popen stand-in that runs the lane in this process."""
    calls = []

    def __init__(self, argv):
        Child.calls.append(argv)
        lane = int(argv[argv.index('--lane') + 1])
        self.code = f.work(Path(argv[argv.index('--worker') + 1]), 0, int(argv[argv.index('--shards') + 1]),
                           batched=True, lane=lane)

    def wait(self):
        return self.code


class LaneTests(TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.campaign = Path(self.tmp.name)
        Child.calls = []

    def test_default_size_groups_hold_lanes_times_the_work(self):
        cost = patch.object(f.support_module('task_batches'), 'cost', return_value=100.0)
        with cost:
            single, _ = f.packed_arrays(TASKS, dict(CONFIG, worker_lanes=1))
            groups, arrays = f.packed_arrays(TASKS, CONFIG, lanes=3)
        self.assertEqual([m for m, _, _ in arrays], ['24G', '16G'])
        sizes = lambda gs, first, last: [len(gs[i][0]) for i in range(first, last + 1)]
        self.assertEqual(sizes(single, 1, len(single) - 1), [4, 4, 4])
        self.assertEqual(sizes(groups, 1, len(groups) - 1), [12])
        # the daily products keep the plain packing
        self.assertEqual(sizes(groups, 0, 0), sizes(single, 0, 0))

    def test_submission_records_lanes_for_the_default_size_only(self):
        (self.campaign / 'tasks.json').write_text(json.dumps(TASKS))
        with patch.object(f, 'batch', side_effect=lambda *a, **k: '100'), \
                patch.object(f, 'queued_elements', return_value=0):
            f.submit_workers(self.campaign, dict(CONFIG, submit_lock=str(self.campaign / 'submit.lock')))
        layout = f.read(self.campaign / 'worker_batches.json')
        self.assertEqual([(a['memory'], a['lanes']) for a in layout['arrays']], [('24G', 1), ('16G', 3)])

    def run_work(self, listed, lanes, fail=()):
        f.write(self.campaign / 'tasks.json', listed)
        f.write(self.campaign / 'worker_batches.json',
                dict(groups=[list(range(len(listed)))], arrays=[dict(memory='16G', first=0, last=0, lanes=lanes)]))
        seen = []

        def run_one(campaign, task, config, runner, qc=None):
            seen.append(task['key'])
            if task['key'] in fail:
                raise ValueError('fixture failure')
            f.write(campaign / 'status' / f"{task['key']}.json", dict(status='PASS'))

        with patch.object(f, 'verify_campaign', return_value=dict(batch_products=10, qc_batch=False)), \
                patch.object(f, 'run_one', side_effect=run_one), \
                patch.object(f, 'native_runner', return_value=f.contextlib.nullcontext('runner')), \
                patch.object(f.subprocess, 'Popen', side_effect=Child):
            code = f.work(self.campaign, 0, 1, batched=True)
        return code, seen

    def test_each_product_runs_in_exactly_one_lane(self):
        listed = TASKS[:7]
        code, seen = self.run_work(listed, 3)
        self.assertEqual(code, 0)
        self.assertEqual(len(Child.calls), 3)
        self.assertEqual(sorted(seen), sorted(t['key'] for t in listed))
        lanes = [[t['key'] for t in listed[k::3]] for k in range(3)]
        self.assertEqual(seen, [key for lane in lanes for key in lane])
        self.assertTrue(all((self.campaign / f'.worker_0.{k}.lock').exists() for k in range(3)))

    def test_a_failure_in_one_lane_fails_the_array_task_only_for_its_product(self):
        listed = TASKS[:6]
        code, _ = self.run_work(listed, 2, fail={listed[1]['key']})
        self.assertEqual(code, 1)
        states = [f.task_status(self.campaign, t) for t in listed]
        self.assertEqual(states, ['PASS', 'FAILED', 'PASS', 'PASS', 'PASS', 'PASS'])

    def test_no_more_lanes_than_products_and_subsets_stay_in_one_lane(self):
        code, _ = self.run_work(TASKS[:2], 5)
        self.assertEqual((code, len(Child.calls)), (0, 2))
        Child.calls = []
        listed = [dict(TASKS[0]), dict(TASKS[1], route='southern_subset', regional_source_key=TASKS[0]['key'])]
        code, seen = self.run_work(listed, 4)
        self.assertEqual((code, Child.calls, seen), (0, [], [t['key'] for t in listed]))

    def test_config_rejects_unusable_lanes(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'config.json'
            base = dict(metadata='m', cv_dir='c', mesh_dir='x', ghg_dir='g', results=str(Path(tmp) / 'results'),
                        esgvoc_home='e', drs_version='v20261214', grib_get_data='/bin/true', repo=str(f.REPO))
            for bad in (0, 1.5, '4', True):
                path.write_text(json.dumps(dict(base, worker_lanes=bad)))
                with self.assertRaisesRegex(ValueError, 'worker_lanes'):
                    f.load_config(path)
            path.write_text(json.dumps(base))
            self.assertEqual(f.load_config(path)['worker_lanes'], 1)
