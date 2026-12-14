#!/usr/bin/env python3
"""Audit and freeze an exact span of completed years, then gate its full conversion.

The span is any run of whole calendar years (``--years 1850-1859``); it may
cover one model leg or several, and need not start or end with a leg. Run in
Slurm, after the LPJ-GUESS merge of every leg the span touches. Every READY
product is converted for one representative year before remaining
product-years are released. A source-audit failure in any leg or a failed
representative blocks submission.
"""
import argparse
from collections import Counter
import fcntl
import os
from pathlib import Path
import subprocess

import full_cmorization as f
import retest_all_products as r


def combine_audits(reports, experiment, period):
    """One source audit for the span: every leg's checks, each tagged with its leg."""
    checks = [dict(check, leg=leg) for leg, report in reports.items() for check in report['checks']]
    first = next(iter(reports.values()))
    counts = dict(Counter(check['status'] for check in checks))
    return dict(first, checks=checks, counts=counts, experiment=str(experiment), leg=period, legs=list(reports))


def start(experiment, leg, config_path):
    if not os.environ.get('SLURM_JOB_ID'):
        raise ValueError('Start the verified leg inside a Slurm allocation')
    experiment = experiment.resolve(strict=True)
    config = f.load_config(config_path)
    leg = f.span_period(leg)
    legs = f.select_leg(experiment, leg)['legs']
    launch = Path(config['results'])/'launch'/leg
    launch.mkdir(parents=True, exist_ok=True)
    with (launch/'.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        marker = launch/'started.json'
        if marker.exists():
            raise ValueError(f'Leg already started; inspect {marker} before resuming')
        audit = launch/'source_audit.json'
        config['source_audit_report'] = str(audit)
        used = launch/'config.json'
        f.write(used, config)
        environment = dict(os.environ, OMP_NUM_THREADS='1', OPENBLAS_NUM_THREADS='1',
                           MKL_NUM_THREADS='1', NUMBA_NUM_THREADS='1', NUMEXPR_NUM_THREADS='1')
        native = config.get('native_io', {})
        if native:
            environment['HDF5_PLUGIN_PATH'] = native['plugin_path']
        os.environ.update(environment)
        if legs == [leg]:
            subprocess.run([config['python'], str(Path(__file__).with_name('supervisor_audit.py')),
                            '--experiment', str(experiment), '--leg', leg, '--config', str(used),
                            '--output', str(audit), '--science'], env=environment, check=True)
        else:
            reports = {}
            for one in legs:
                path = launch/f'source_audit_{one}.json'
                subprocess.run([config['python'], str(Path(__file__).with_name('supervisor_audit.py')),
                                '--experiment', str(experiment), '--leg', one, '--config', str(used),
                                '--output', str(path), '--science'], env=environment, check=True)
                reports[one] = f.read(path)
            f.write(audit, combine_audits(reports, experiment, leg))
        campaign = f.plan(argparse.Namespace(experiment=experiment, leg=leg, config=used), config)
        if config.get('requested_products'):
            coverage = f.read(campaign/'coverage.json')
            blocked = [f"{row['year']} {row['compound']}: {row['reason']}"
                       for row in coverage if row['status'] != 'READY']
            if blocked:
                raise ValueError('Explicitly selected products failed preflight:\n' + '\n'.join(blocked))
        r.prepare(campaign)
        r.submit(campaign, full_after_pass=True)
        f.write(marker, dict(campaign=str(campaign), started=f.stamp(),
                            planner_job=os.environ['SLURM_JOB_ID'],
                            status='ALL_READY_REPRESENTATIVES_SUBMITTED',
                            publication_ready=False,
                            validation_submission=r.f.read(campaign/'representative_test/submission.json')))
        print(f'Full conversion queued behind all-product validation: {campaign}', flush=True)
        return campaign


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('experiment', type=Path)
    parser.add_argument('--years', '--leg', dest='leg', required=True,
                        help='Exact span of whole years, YYYY-YYYY or YYYY0101-YYYY1231; never latest')
    parser.add_argument('--config', type=Path, required=True)
    args = parser.parse_args()
    if args.leg == 'latest':
        parser.error('An exact leg must be frozen before submission')
    start(args.experiment, args.leg, args.config)


if __name__ == '__main__':
    main()
