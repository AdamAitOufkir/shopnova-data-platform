"""Run the end-to-end platform checks, preserving existing business records.

Requires Docker Compose and a quiet source (no concurrent simulator/manual writes).
Reports contain disposable fixture/source data and stay under ignored output/.
"""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import time
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[1]


class Verification:
    def __init__(self, output):
        self.output = Path(output).resolve()
        self.output.mkdir(parents=True, exist_ok=True)
        # A failed new run must not leave an older passing summary as its result.
        (self.output / "summary.json").unlink(missing_ok=True)
        self.checks = []

    def command(self, name, arguments, allowed=(0,), timeout=600):
        print(f'Running {name}...', flush=True)
        result = subprocess.run(['docker', 'compose', *arguments], cwd=ROOT, text=True, capture_output=True, timeout=timeout)
        (self.output / f'{name}.log').write_text(result.stdout + result.stderr)
        self.checks.append({'name': name, 'exit_code': result.returncode, 'passed': result.returncode in allowed})
        assert result.returncode in allowed, f"{name} failed ({result.returncode}); inspect {self.output / (name + '.log')}\n" + (result.stdout + result.stderr)[-2500:]
        print(f'PASS {name}' + (' (expected interruption)' if result.returncode else ''), flush=True)
        return result

    def service(self, name, service, module, args=(), allowed=(0,)):
        return self.command(name, ['run', '--rm', '-T', '--no-deps', '--user', f'{os.getuid()}:{os.getgid()}', '-e', 'HOME=/tmp', '-v', f'{self.output}:/reports', service, 'python', '-m', module, *args], allowed)

    def probe(self, name, action, args=()):
        return self.service(name, 'platform-check', 'pipelines.platform.probe', [action, '--fixture', '/reports/fixture.json', *args])

    def source(self, name):
        self.probe(name, 'snapshot', ['--output', f'/reports/{name}.json'])
        return json.loads((self.output / f'{name}.json').read_text())

    def silver(self, name, args=(), allowed=(0,)):
        return self.service(name, 'silver', 'pipelines.silver.silver_job', args, allowed)

    def compare(self, name, source, status, snapshot=None, namespace='silver', cleanup=False):
        args = ['--source', f'/reports/{source}.json', '--fixture', '/reports/fixture.json', '--status', status, '--output', f'/reports/{name}.json', '--namespace', namespace]
        if snapshot:
            args += ['--historical-snapshot', str(snapshot)]
        if cleanup:
            args += ['--cleanup']
        self.service(name, 'silver', 'pipelines.platform.check_silver', args)
        return json.loads((self.output / f'{name}.json').read_text())

    def wait_connector(self):
        result = subprocess.run(['docker','compose','port','connect','8083'], cwd=ROOT, capture_output=True, text=True, check=True)
        base = 'http://' + result.stdout.strip()
        deadline = time.monotonic() + 90
        last = None
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(base + '/connectors/shopnova-postgres/status', timeout=5) as response:
                    last = json.load(response)
                if last['connector']['state'] == 'RUNNING' and last.get('tasks') and all(task['state'] == 'RUNNING' for task in last['tasks']):
                    (self.output / 'connector-status.json').write_text(json.dumps(last, indent=2) + '\n')
                    return
            except (OSError, ValueError):
                pass
            time.sleep(1)
        raise AssertionError(('connector did not recover', last))

    def run(self, skip_build=False, skip_recreate=False):
        created = deleted = False
        try:
            self.command('compose-config', ['config', '--quiet'])
            if not skip_build:
                self.command('build', ['build', 'shopnova', 'silver'], timeout=1200)
            self.command('startup', ['up', '-d', '--wait'], timeout=300)
            self.command('register-connector', ['run','--rm','connector-init'])
            self.wait_connector()
            baseline = self.source('source-baseline')
            self.command('operational-and-contract-tests', ['exec', '-T', 'shopnova', 'python', '-m', 'unittest', 'discover', '-v'])
            self.service('bronze-restart', 'platform-check', 'pipelines.bronze.verify', ['--output','/reports/bronze-restart.json'])
            if not skip_recreate:
                self.command('source-recreation', ['up','-d','--force-recreate','--wait','postgres','shopnova'], timeout=180)
                self.wait_connector()
            after = self.source('source-after-recreation')
            assert baseline['hashes'] == after['hashes'], 'existing source records changed during tests/recreation'
            self.checks.append({'name':'source-record-persistence','passed':True})

            # Stop capture while the application commits an actual checkout.
            self.command('stop-connect', ['stop','connect'])
            self.probe('fixture-checkout', 'create')
            created = True
            self.probe('inactive-slot', 'wal-state', ['--output','/reports/inactive-slot.json'])
            slot = json.loads((self.output / 'inactive-slot.json').read_text())
            assert slot['active'] is False and slot['retained_bytes'] > 0
            self.command('restart-connect', ['start','connect'])
            self.wait_connector()
            self.command('restart-kafka', ['restart','kafka'])
            self.command('wait-kafka', ['up','-d','--wait','kafka'])
            self.wait_connector()
            self.probe('created-cdc-bronze', 'capture', ['--status','created','--output','/reports/created-capture.json'])
            self.source('source-created')
            self.silver('silver-created')
            first = self.compare('compare-created','source-created','created')['orders_snapshot']

            # Kafka retains the update while the raw writer is unavailable.
            self.command('stop-bronze', ['stop','bronze'])
            self.probe('fixture-paid','update',['--status','paid'])
            self.command('restart-bronze',['start','bronze'])
            self.probe('paid-cdc-bronze','capture',['--status','paid','--output','/reports/paid-capture.json'])
            self.source('source-paid')
            self.silver('silver-controlled-exit',['--fail-after-state-table','orders'],allowed=(75,))
            self.silver('silver-recovery')
            self.compare('compare-paid','source-paid','paid',first)
            self.silver('silver-paid-replay')
            self.compare('compare-paid-replay','source-paid','paid',first)

            self.probe('fixture-refunded','update',['--status','refunded'])
            self.probe('refunded-cdc-bronze','capture',['--status','refunded','--output','/reports/refunded-capture.json'])
            self.source('source-refunded')
            self.silver('silver-refunded')
            self.compare('compare-refunded','source-refunded','refunded',first)

            self.probe('fixture-cleanup','delete')
            deleted = True
            self.probe('deleted-cdc-bronze','capture',['--status','deleted','--output','/reports/deleted-capture.json'])
            final = self.source('source-final')
            assert baseline['hashes'] == final['hashes'], 'verification did not preserve preexisting source records'
            self.silver('silver-deleted')
            self.compare('compare-deleted','source-final','deleted',first)
            namespace = 'platform_replay_' + uuid.uuid4().hex[:10]
            self.silver('silver-fresh-rebuild',['--namespace',namespace])
            self.compare('compare-fresh-rebuild','source-final','deleted',namespace=namespace,cleanup=True)
            self.service('silver-isolated-correctness','silver','pipelines.silver.verify')
            self.command('final-services',['ps','-a'])
            self.wait_connector()
            result = {'verified_at':datetime.now(timezone.utc).isoformat(), 'passed':True, 'checks':self.checks, 'fixture':json.loads((self.output/'fixture.json').read_text()), 'final_source_counts':final['counts'], 'source_records_preserved':True, 'source_recreation_included':not skip_recreate}
            (self.output/'summary.json').write_text(json.dumps(result,indent=2)+'\n')
            print(f'Platform verification PASS: {self.output / "summary.json"}',flush=True)
        finally:
            # Never leave normal capture services intentionally stopped after a failed check.
            subprocess.run(['docker','compose','start','connect','bronze'],cwd=ROOT,capture_output=True,text=True)
            if created and not deleted:
                try:
                    self.probe('fixture-error-cleanup','delete')
                except Exception as exc:
                    print(f'Fixture cleanup needs attention: {exc}; see {self.output / "fixture.json"}',flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',default=str(ROOT/'output'/'verification'))
    parser.add_argument('--skip-build',action='store_true')
    parser.add_argument('--skip-recreate',action='store_true')
    args=parser.parse_args()
    Verification(args.output).run(args.skip_build,args.skip_recreate)


if __name__=='__main__':
    main()
