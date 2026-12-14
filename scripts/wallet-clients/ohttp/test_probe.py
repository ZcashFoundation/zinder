"""Checks for the external build and the private probe output protocol."""

from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from probe import CheckFailed, REVISION, build, receive, run


class Source(unittest.TestCase):
    def test_bad_cache_is_rejected_before_extraction_or_build(self):
        with tempfile.TemporaryDirectory() as name:
            folder = Path(name)
            (folder / f'zodl-ohttp-{REVISION}.tar.gz').write_bytes(b'wrong version')
            with patch('probe.tarfile.open') as archive, patch('probe.subprocess.run') as cmd:
                with self.assertRaisesRegex(CheckFailed, 'cached gateway archive'):
                    build(folder)
                archive.assert_not_called()
                cmd.assert_not_called()


class Measurements(unittest.TestCase):
    def test_batch_and_callback_limits_apply_before_contacting_docker(self):
        requests = [('GetLatestBlock', '-', b'')]
        with patch('probe.subprocess.Popen') as popen:
            for batch in ([], requests * 129):
                with self.assertRaises(CheckFailed):
                    run('client', batch)
            for batch, summary in ((requests * 2, False), (requests, True)):
                with self.assertRaises(CheckFailed):
                    run('client', batch, summary=summary, on_message=self.fail)
            popen.assert_not_called()

    def test_interleaved_replies_preserve_dispatch_order_and_partial_counts(self):
        messages = []
        rows, replies = receive([
            'M 1 4 aabb', 'M 0 3 -', 'E 1 too_large 5 2 4 4 0 8 269484033 11 1 -',
            'D 0 0 3 2 3 3 0 7 16400 5 1 -',
        ], ['Ping', 'GetBlockRange'], on_message=messages.append)
        self.assertEqual(messages, [bytes.fromhex('aabb'), b''])
        self.assertEqual(replies, [[b''], [bytes.fromhex('aabb')]])
        self.assertEqual([r['start_ns'] for r in rows], [3, 5])
        self.assertEqual(rows[1]['error'], 'too_large')
        self.assertNotIn('status', rows[1])
        self.assertEqual(rows[1]['sealed_bytes'], 269484033)
        self.assertEqual(rows[1]['grpc_bytes'], 11)
        self.assertEqual(rows[0]['total_ns'] - rows[0]['last_ns'], 4)

    def test_summary_has_no_payloads(self):
        rows, replies = receive(['D 0 0 3 2 3 4 1 7 16400 72 2 -'], ['GetBlockRange'], summary=True)
        self.assertEqual(rows[0]['messages'], 2)
        self.assertEqual(replies, [[]])
        with self.assertRaises(CheckFailed):
            receive(['M 0 3 aa'], ['GetBlockRange'], summary=True)

    def test_missing_duplicate_inconsistent_or_invalid_records_fail(self):
        done = 'D 0 0 3 2 3 3 0 7 16400 6 1 -'
        for records in ([], ['M 0 3 a1'], [done], ['M 0 3 a1', done, done], ['M 0 3 a1', done, 'M 0 3 aa'],
                        ['M 0 3 a1a2', done], ['M 0 3 a1', done.replace('16400', '0')],
                        ['M 0 3 aa', done.replace(' 7 ', ' 1 ')], ['M 1 3 aa', done],
                        ['M 0 5 aa', done], ['M 0 3 aa', 'M 0 2 aa', done],
                        ['E 0 confidential 0 0 0 0 0 0 0 0 0 -'],
                        ['E 0 203.0.113.1 0 0 0 0 0 0 0 0 0 -']):
            with self.subTest(records=records), self.assertRaises(CheckFailed):
                receive(records, ['Ping'])

    def test_failures_keep_observed_messages_and_may_hold_a_partial_frame(self):
        valid = (([], 'E 0 timeout 0 0 0 0 0 10 100 0 0 -', False),
                 ([], 'E 0 truncated 0 2 0 0 0 10 100 3 0 -', False),
                 (['M 0 3 aa'], 'E 0 timeout 1 2 3 3 0 10 100 7 1 -', False),
                 ([], 'E 0 message_too_large 1 2 3 3 0 10 100 9 1 -', True))
        for messages, end, summary in valid:
            with self.subTest(end=end):
                rows, _ = receive([*messages, end], ['Ping'], summary=summary)
                self.assertEqual(rows[0]['messages'], len(messages) or int(summary))
        invalid = ((['M 0 3 aa'], 'E 0 timeout 0 0 0 0 0 10 100 0 0 -', False),
                   (['M 0 3 aa'], 'E 0 timeout 1 2 3 3 0 10 100 12 2 -', False),
                   (['M 0 3 aa'], 'E 0 timeout 1 2 3 4 0 10 100 7 1 -', False),
                   (['M 0 3 aa'], 'E 0 timeout 1 2 3 3 0 10 100 5 1 -', False),
                   (['M 0 3 aa'], 'D 0 0 1 2 3 3 0 10 100 7 1 -', False),
                   (['M 0 3 aa'], 'E 0 panic 0 0 0 0 0 0 0 0 0 -', False),
                   (['M 0 3 aa'], 'E 0 output 1 2 3 4 1 10 100 12 2 -', False),
                   ([], 'E 0 timeout 1 2 3 3 0 10 100 4 1 -', True),
                   ([], 'E 0 timeout 1 2 0 3 0 10 100 0 0 -', True),
                   ([], 'D 0 0 1 2 3 3 0 10 100 0 0 -', True))
        for messages, end, summary in invalid:
            with self.subTest(end=end), self.assertRaises(CheckFailed):
                receive([*messages, end], ['Ping'], summary=summary)

    def test_do_not_retry_and_no_pushback_are_distinct(self):
        rows, _ = receive(['D 0 14 0 1 0 0 0 8 16400 0 0 -1',
                           'D 1 0 0 1 0 0 0 8 16400 0 0 -'], ['Ping', 'GetSubtreeRoots'])
        self.assertEqual(rows[0]['pushback_ms'], -1)
        self.assertIsNone(rows[1]['pushback_ms'])


if __name__ == '__main__':
    unittest.main()
