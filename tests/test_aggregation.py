"""增量聚合语义测试：SUM 与引用计数 DISTINCT，含撤销。"""

import random
import unittest

from distagg.events import ADD, RETRACT, Event
from distagg.state import GroupState
from distagg.oracle import Oracle


def ev(seq, group, op, amount=1, member="u1", ts=0):
    return Event(seq=seq, group=group, op=op, amount=amount, member=member, ts=ts)


class TestSumAgg(unittest.TestCase):
    def test_add_and_retract(self):
        st = GroupState("g")
        st.apply(ev(0, "g", ADD, amount=10, member="a"))
        st.apply(ev(1, "g", ADD, amount=5, member="b"))
        self.assertEqual(st.total, 15)
        st.apply(ev(2, "g", RETRACT, amount=4, member="a"))
        self.assertEqual(st.total, 11)
        st.apply(ev(3, "g", RETRACT, amount=10, member="a"))
        self.assertEqual(st.total, 1)
        self.assertEqual(st.last_seq, 3)

    def test_group_mismatch_rejected(self):
        st = GroupState("g1")
        with self.assertRaises(ValueError):
            st.apply(ev(0, "g2", ADD))

    def test_bad_op_rejected_at_event(self):
        with self.assertRaises(ValueError):
            Event(seq=0, group="g", op="x", amount=1, member="u")


class TestDistinctRefcount(unittest.TestCase):
    def test_duplicate_members_and_retractions(self):
        st = GroupState("g")
        st.apply(ev(0, "g", ADD, member="u1"))   # u1 第 1 行
        st.apply(ev(1, "g", ADD, member="u1"))   # u1 第 2 行（同成员多行）
        st.apply(ev(2, "g", ADD, member="u2"))
        self.assertEqual(st.distinct, 2)
        self.assertEqual(st.refs["u1"], 2)

        st.apply(ev(3, "g", RETRACT, member="u1"))  # 撤一行 -> 仍活跃
        self.assertEqual(st.distinct, 2)
        self.assertEqual(st.refs["u1"], 1)

        st.apply(ev(4, "g", RETRACT, member="u1"))  # 再撤 -> 归零移除
        self.assertEqual(st.distinct, 1)
        self.assertNotIn("u1", st.refs)

        st.apply(ev(5, "g", RETRACT, member="u2"))
        self.assertEqual(st.distinct, 0)
        self.assertEqual(st.refs, {})

    def test_clone_independent(self):
        st = GroupState("g")
        st.apply(ev(0, "g", ADD, member="u1"))
        clone = st.clone()
        clone.apply(ev(1, "g", ADD, member="u2"))
        self.assertEqual(st.distinct, 1)
        self.assertEqual(clone.distinct, 2)


class TestRandomAgainstOracle(unittest.TestCase):
    def test_random_paired_streams_match_oracle(self):
        rng = random.Random(42)
        for trial in range(30):
            oracle = Oracle()
            states = {f"g{i}": GroupState(f"g{i}") for i in range(5)}
            # 每个组维护活跃行，撤销严格配对一条已存在的新增
            active = {g: [] for g in states}  # list of (member, amount)
            seq = 0
            for _ in range(rng.randint(200, 1000)):
                g = rng.choice(list(states))
                if active[g] and rng.random() < 0.35:
                    idx = rng.randrange(len(active[g]))
                    member, amount = active[g].pop(idx)
                    e = ev(seq, g, RETRACT, amount=amount, member=member)
                else:
                    member = f"u{rng.randrange(40)}"
                    amount = rng.randint(1, 20)
                    active[g].append((member, amount))
                    e = ev(seq, g, ADD, amount=amount, member=member)
                states[g].apply(e)
                oracle.apply(e)
                seq += 1
            for g, st in states.items():
                self.assertEqual(st.total, oracle.sums.get(g, 0),
                                 f"trial {trial} group {g} sum")
                self.assertEqual(st.refs, oracle.refs.get(g, {}),
                                 f"trial {trial} group {g} refs")
                self.assertEqual(st.distinct, len(oracle.refs.get(g, {})))


if __name__ == "__main__":
    unittest.main()
