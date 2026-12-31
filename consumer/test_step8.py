import unittest
from unittest.mock import MagicMock, patch
from types import SimpleNamespace
from kafka import TopicPartition
import consumer as c

tp = TopicPartition(c.KAFKA_TOPIC, 0)
good = c.json.dumps(dict(zip(c.FIELDS,[1,'a',1,2,True,3,False,4,5]))).encode()

class Tests(unittest.TestCase):
    def setUp(self):
        self.db, self.p, self.k = MagicMock(), MagicMock(), MagicMock()
        self.batch = [(tp, SimpleNamespace(value=v,offset=i)) for i,v in enumerate([good,b'{'])]
        self.run_batch = lambda: c.flush(self.batch,self.db,self.p,self.k)
        for name in ('execute_values','time.sleep'):
            m = patch('consumer.'+name)
            m.start()
            self.addCleanup(m.stop)

    def test_mixed(self):
        self.run_batch()
        self.p.send.return_value.get.assert_called_once()
        self.assertEqual(self.k.commit.call_args.kwargs['offsets'][tp].offset,2)

    def test_db_down(self):
        self.db.getconn.side_effect = c.psycopg2.OperationalError()
        with self.assertRaises(c.psycopg2.OperationalError):
            self.run_batch()
        self.assertEqual(self.db.getconn.call_count,4)
        self.k.commit.assert_not_called()

    def test_recovery(self):
        self.db.getconn.side_effect = [c.psycopg2.OperationalError(),MagicMock()]
        self.run_batch()
        self.k.commit.assert_called_once()

    def test_dlq_down(self):
        self.p.send.return_value.get.side_effect = TimeoutError()
        with self.assertRaises(TimeoutError):
            self.run_batch()
        self.k.commit.assert_not_called()

    def test_commit_failure(self):
        self.k.commit.side_effect = TimeoutError()
        with self.assertRaises(TimeoutError):
            self.run_batch()
        self.assertTrue(self.batch)

    def test_invalid_only(self):
        self.batch.pop(0)
        self.run_batch()
        self.db.getconn.assert_not_called()
        self.k.commit.assert_called_once()

if __name__ == '__main__':
    unittest.main()
