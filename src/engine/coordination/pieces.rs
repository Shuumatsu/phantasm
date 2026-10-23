use smallvec::SmallVec;

use super::routing::shard_of;
use crate::engine::operation::{Operation, OwnedOutcomes};
use crate::engine::recorded::Recorded;
use crate::runtime::cores::CoreId;

/// 单元按操作的 shard 分成的片：提交时按它取出各片的操作，各片的结果到齐之后按它排回调用顺序。
pub(super) struct Pieces {
    /// 各片的 shard，按首次出现的次序；下标就是片号。
    shards: SmallVec<[CoreId; 2]>,
    /// 每个操作所在的片号，按调用顺序；只有一片时为空，那一片就是全部操作。
    order: Box<[u32]>,
}

impl Pieces {
    /// 按操作首次落到的 shard 分片。
    pub(super) fn route(operations: &Recorded<Operation<'_>>, cores: usize) -> Self {
        let mut shards = SmallVec::new();
        let mut order = Vec::new();
        for (position, operation) in operations.values().enumerate() {
            let shard = shard_of(operation.key(), cores);
            let piece = shards
                .iter()
                .position(|&known| known == shard)
                .unwrap_or_else(|| {
                    shards.push(shard);
                    shards.len() - 1
                });
            if shards.len() > 1 {
                if order.is_empty() {
                    // 第二片出现时才补记此前在第一片的操作：只有一片的单元不分配。
                    order.reserve_exact(operations.len());
                    order.resize(position, 0);
                }
                order.push(u32::try_from(piece).expect("片数不超过核数"));
            }
        }
        Self {
            shards,
            order: order.into_boxed_slice(),
        }
    }

    /// 各片的 shard，下标就是片号。
    pub(super) fn shards(&self) -> &[CoreId] {
        &self.shards
    }

    /// 第 `piece` 片的操作，按调用顺序。
    pub(super) fn operations<'p, 'k>(
        &'p self,
        operations: &'p Recorded<Operation<'k>>,
        piece: usize,
    ) -> impl Iterator<Item = Operation<'k>> + 'p {
        operations
            .values()
            .enumerate()
            .filter_map(move |(position, operation)| {
                (self.piece_of(position) == piece).then_some(operation)
            })
    }

    /// 按片号排列、每片按调用顺序的结果，排回整个单元的调用顺序。
    pub(super) fn assemble(
        &self,
        results: impl IntoIterator<Item = OwnedOutcomes>,
    ) -> OwnedOutcomes {
        let mut results = results.into_iter();
        if self.order.is_empty() {
            return results.next().expect("单元至少有一片");
        }
        let mut pieces: SmallVec<[_; 2]> = results.map(SmallVec::into_iter).collect();
        self.order
            .iter()
            .map(|&piece| {
                pieces[piece as usize]
                    .next()
                    .expect("每片的结果数等于它的操作数")
            })
            .collect()
    }

    fn piece_of(&self, position: usize) -> usize {
        self.order.get(position).map_or(0, |&piece| piece as usize)
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::Pieces;
    use crate::engine::operation::{Operation, Outcome};
    use crate::engine::recorded::Recorded;
    use crate::engine::testing::key_on;
    use crate::runtime::cores::CoreId;

    fn gets(keys: &[String]) -> Recorded<Operation<'_>> {
        let mut operations = Recorded::default();
        for key in keys {
            operations.push(Operation::Get {
                key: key.as_bytes(),
            });
        }
        operations
    }

    #[test]
    fn a_unit_on_a_single_shard_records_no_order() {
        let keys = [key_on(2, 1, "a"), key_on(2, 1, "b"), key_on(2, 1, "c")];
        let operations = gets(&keys);
        let pieces = Pieces::route(&operations, 2);
        assert_eq!(pieces.shards(), [CoreId::new(1)]);
        assert!(pieces.order.is_empty(), "只有一片的单元不为片号分配");
        assert_eq!(pieces.operations(&operations, 0).count(), keys.len());
    }

    #[test]
    fn pieces_follow_the_first_appearance_of_each_shard() {
        let keys = [
            key_on(3, 0, "a"),
            key_on(3, 0, "b"),
            key_on(3, 2, "c"),
            key_on(3, 0, "d"),
            key_on(3, 1, "e"),
            key_on(3, 2, "f"),
        ];
        let operations = gets(&keys);
        let pieces = Pieces::route(&operations, 3);
        assert_eq!(pieces.shards(), [0, 2, 1].map(CoreId::new));
        assert_eq!(pieces.order[..], [0, 0, 1, 0, 2, 1]);
        let keys_of = |piece| {
            pieces
                .operations(&operations, piece)
                .map(|operation| operation.key())
                .collect::<Vec<_>>()
        };
        let key = |index: usize| keys[index].as_bytes();
        assert_eq!(keys_of(0), [key(0), key(1), key(3)]);
        assert_eq!(keys_of(1), [key(2), key(5)]);
        assert_eq!(keys_of(2), [key(4)]);
    }

    #[rstest]
    #[case::one_piece(&[1, 1, 1])]
    #[case::two_pieces_from_start(&[1, 2, 1])]
    #[case::several_pieces(&[0, 0, 2, 0, 1, 2])]
    fn outcomes_gathered_by_piece_return_to_call_order(#[case] shards: &[usize]) {
        let keys: Vec<String> = shards
            .iter()
            .enumerate()
            .map(|(position, &shard)| key_on(3, shard, &format!("key{position}")))
            .collect();
        let operations = gets(&keys);
        let pieces = Pieces::route(&operations, 3);

        // 每个结果带着它的操作在单元里的位置。
        let position = |operation: Operation<'_>| {
            keys.iter()
                .position(|key| key.as_bytes() == operation.key())
                .expect("操作来自这个单元")
        };
        let results = (0..pieces.shards().len()).map(|piece| {
            pieces
                .operations(&operations, piece)
                .map(|operation| Outcome::PushBack(Ok(position(operation))))
                .collect()
        });
        let positions: Vec<usize> = pieces
            .assemble(results)
            .into_iter()
            .map(|outcome| match outcome {
                Outcome::PushBack(Ok(position)) => position,
                other => panic!("结果 {other:?} 不是这里给出的"),
            })
            .collect();
        assert_eq!(positions, (0..keys.len()).collect::<Vec<_>>());
    }
}
