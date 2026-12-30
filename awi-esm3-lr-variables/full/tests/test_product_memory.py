"""Workers get the memory their products need, one Slurm array per size."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

import full_cmorization as f

CONFIG = dict(memory='8G', concurrency=24, shards=24, batch_products=64, batch_target_seconds=7200,
              python='python', repo='/repo', planner_memory='12G', planner_cpus=4,
              product_memory={'ocnBgchem.zooc.tavg-ol-hxy-sea.day.glb': '48G',
                              '*.tavg-ol-hxy-sea.day.glb': '24G',
                              'seaIce.*.tavg-u-hxy-si.*': '16G'})


def task(compound, **extra):
    return dict(compound=compound, key=f'1850__{compound}', **extra)


TASKS = [task('atmos.tas.tavg-h2m-hxy-u.mon.glb'),
         task('ocnBgchem.zooc.tavg-ol-hxy-sea.day.glb'),
         task('ocean.wo.tavg-ol-hxy-sea.day.glb'),
         task('seaIce.rsds.tavg-u-hxy-si.day.glb'),
         task('ocean.sos.tavg-u-hxy-sea.day.glb'),
         task('ocean.sos.tavg-u-hm-sea.mon.30S-90S', regional_source_key='1850__ocean.sos.tavg-u-hxy-sea.day.glb'),
         task('land.tsl.tavg-sl-hxy-lnd.day.glb')]


class ProductMemoryTests(TestCase):
    def test_first_matching_pattern_wins(self):
        self.assertEqual(f.product_memory('ocnBgchem.zooc.tavg-ol-hxy-sea.day.glb', CONFIG), '48G')
        self.assertEqual(f.product_memory('ocean.wo.tavg-ol-hxy-sea.day.glb', CONFIG), '24G')
        self.assertEqual(f.product_memory('seaIce.rsus.tavg-u-hxy-si.mon.glb', CONFIG), '16G')
        self.assertEqual(f.product_memory('ocean.wo.tavg-ol-hxy-sea.mon.glb', CONFIG), '8G')
        self.assertEqual(f.product_memory('ocean.wo.tavg-ol-hxy-sea.day.glb', dict(CONFIG, product_memory={})), '8G')

    def test_one_array_per_size_largest_first(self):
        groups, arrays = f.packed_arrays(TASKS, CONFIG)
        self.assertEqual([m for m, _, _ in arrays], ['48G', '24G', '16G', '8G'])
        seen = []
        for memory, first, last in arrays:
            members = {TASKS[i]['compound'] for items, _ in groups[first:last + 1] for i in items}
            self.assertTrue(all(f.product_memory(c, CONFIG) == memory or 'sos' in c for c in members), members)
            seen += [i for items, _ in groups[first:last + 1] for i in items]
        self.assertEqual(sorted(seen), list(range(len(TASKS))))
        self.assertEqual(arrays[-1][2], len(groups) - 1)

    def test_regional_subset_stays_with_its_global_product(self):
        config = dict(CONFIG, product_memory={'*.30S-90S': '16G'})
        groups, arrays = f.packed_arrays(TASKS, config)
        together = [items for items, _ in groups if 4 in items]
        self.assertEqual(len(together), 1)
        self.assertIn(5, together[0])
        sixteen = next((a, b) for m, a, b in arrays if m == '16G')
        self.assertIn(together[0], [items for items, _ in groups[sixteen[0]:sixteen[1] + 1]])

    def test_without_product_memory_one_array_as_before(self):
        groups, arrays = f.packed_arrays(TASKS, dict(CONFIG, product_memory={}))
        self.assertEqual(arrays, [('8G', 0, len(groups) - 1)])
        self.assertFalse(f.batched_submission([task('a.b.c.mon.glb')], dict(CONFIG, product_memory={}, batch_products=1)))
        self.assertTrue(f.batched_submission([task('a.b.c.mon.glb')], dict(CONFIG, batch_products=1)))

    def test_workers_are_submitted_per_size(self):
        with TemporaryDirectory() as tmp:
            campaign = Path(tmp)
            (campaign / 'tasks.json').write_text(json.dumps(TASKS))
            calls = []
            def batch(config, command, logfile, name, extra=(), memory=None, cpus=1, account=None):
                calls.append((name, memory, list(extra)))
                return str(100 + len(calls))
            with patch.object(f, 'batch', side_effect=batch), patch.object(f, 'plan_task_batches',
                    side_effect=lambda tasks, *a, **k: [([i], 1.0) for i in range(len(tasks))]), \
                    patch.object(f, 'queued_elements', return_value=0), patch.dict('os.environ', ESM_ACCOUNT='a1'):
                f.submit_workers(campaign, dict(CONFIG, submit_lock=str(campaign / 'submit.lock')))
            workers = [c for c in calls if c[0] == 'cmor-full']
            self.assertEqual([m for _, m, _ in workers], ['48G', '24G', '16G', '8G'])
            self.assertEqual(workers[0][2], ['--array=0-0%24'])
            report = next(c for c in calls if c[0] == 'cmor-report')
            self.assertEqual(report[1], '12G')
            self.assertEqual(report[2], ['--dependency=afterany:101:102:103:104'])
            marker = json.loads((campaign / 'submission.json').read_text())
            self.assertEqual(marker['workers'], '101:102:103:104')
            self.assertEqual(marker['report'], '105')
            layout = json.loads((campaign / 'worker_batches.json').read_text())
            self.assertEqual([a['memory'] for a in layout['arrays']], ['48G', '24G', '16G', '8G'])

    def test_config_rejects_unusable_sizes(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'config.json'
            base = dict(metadata='m', cv_dir='c', mesh_dir='x', ghg_dir='g', results=str(Path(tmp) / 'results'),
                        esgvoc_home='e', drs_version='v20261214', grib_get_data='/bin/true', repo=str(f.REPO))
            for bad in ({'*.day.glb': 'lots'}, ['32G'], {'': '32G'}):
                path.write_text(json.dumps(dict(base, product_memory=bad)))
                with self.assertRaisesRegex(ValueError, 'product_memory'):
                    f.load_config(path)
            path.write_text(json.dumps(dict(base, memory='lots')))
            with self.assertRaisesRegex(ValueError, 'memory must be'):
                f.load_config(path)
            path.write_text(json.dumps(dict(base, memory='8G', product_memory={'*.day.glb': '32G'})))
            self.assertEqual(f.load_config(path)['product_memory'], {'*.day.glb': '32G'})
            path.write_text(json.dumps(base))
            self.assertEqual(f.load_config(path)['product_memory'], {})
