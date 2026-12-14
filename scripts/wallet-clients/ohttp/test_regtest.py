"""Exercise the Regtest command without starting containers or downloading tools."""

from contextlib import redirect_stderr
from io import StringIO
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import regtest


class Command(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.output = Path(temp.name) / 'result.json'
        self.args = ['--output', str(self.output)]

    def test_existing_result_is_preserved_before_build(self):
        self.output.write_text('earlier')
        with patch.object(regtest, 'run') as check, redirect_stderr(StringIO()), self.assertRaises(SystemExit):
            regtest.main(self.args)
        check.assert_not_called()
        self.assertEqual(self.output.read_text(), 'earlier')

    def test_build_failure_cannot_disclose_process_output_or_claim_a_cold_start(self):
        errors = StringIO()
        with patch.object(regtest.probe, 'build', side_effect=RuntimeError('sensitive')), redirect_stderr(errors):
            self.assertEqual(regtest.main(self.args), 1)
        result = json.loads(self.output.read_text())
        self.assertEqual((result['stage'], result['outcome']), ('build', 'failed'))
        self.assertNotIn('gateway', result)
        self.assertNotIn('sensitive', self.output.read_text() + errors.getvalue())

    def test_mining_failure_identifies_the_step_and_redacts_the_command(self):
        def fail_mining(result):
            result['stage'] = 'readers'
            raise regtest.fleet.MiningFailed(7, 'sensitive endpoint', output='sensitive payload')

        errors = StringIO()
        with patch.object(regtest, 'run', side_effect=fail_mining), redirect_stderr(errors):
            self.assertEqual(regtest.main(self.args), 1)
        self.assertIn('miner exit status 7', errors.getvalue())
        self.assertNotIn('sensitive', self.output.read_text() + errors.getvalue())

    def test_teardown_failure_keeps_observations_and_fails_the_run(self):
        def finish(result):
            result.update(stage='teardown', calls=[dict(method='GetBlock', status=0)])
            raise RuntimeError('sensitive')

        with patch.object(regtest, 'run', side_effect=finish), redirect_stderr(StringIO()):
            self.assertEqual(regtest.main(self.args), 1)
        result = json.loads(self.output.read_text())
        self.assertEqual(result['outcome'], 'failed')
        self.assertEqual(result['calls'][0]['method'], 'GetBlock')


if __name__ == '__main__':
    unittest.main()
