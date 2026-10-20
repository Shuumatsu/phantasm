use super::error::ProtocolError;

/// 装配缓冲：未处理的字节占据 `buffer[start..]`，消费只推进 `start`。
///
/// 内容以 `limit` 为上限，容量至多是它的两倍。累计搬运量不超过消费量加两倍的追加量，
/// 与追加、消费的先后顺序无关。
#[derive(Debug)]
pub(super) struct UnprocessedInput {
    buffer: Vec<u8>,
    start: usize,
    limit: usize,
    #[cfg(test)]
    relocated: usize,
}

impl UnprocessedInput {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            buffer: Vec::new(),
            start: 0,
            limit,
            #[cfg(test)]
            relocated: 0,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.start == self.buffer.len()
    }

    pub(super) fn bytes(&self) -> &[u8] {
        &self.buffer[self.start..]
    }

    pub(super) fn consume(&mut self, consumed: usize) {
        self.start += consumed;
        if self.is_empty() {
            self.buffer.clear();
            self.start = 0;
        }
    }

    pub(super) fn append(&mut self, arrived: &[u8]) -> Result<(), ProtocolError> {
        let required = self.bytes().len() + arrived.len();
        if required > self.limit {
            return Err(ProtocolError::UnprocessedInputLimitExceeded);
        }
        if self.buffer.capacity() - self.buffer.len() < arrived.len() {
            self.make_room(required);
        }
        self.buffer.extend_from_slice(arrived);
        Ok(())
    }

    /// 原地整理只在已消费前缀不短于有效字节时进行，搬运量不超过此前消费的字节数。否则换一块
    /// 两倍于所需的分配：余量与有效字节成比例，下一次换分配之前的追加量才足以摊销这次搬运。
    fn make_room(&mut self, required: usize) {
        let pending = self.bytes().len();
        if self.start >= pending && self.buffer.capacity() >= required {
            self.buffer.copy_within(self.start.., 0);
            self.buffer.truncate(pending);
        } else {
            let mut grown = Vec::with_capacity(2 * required);
            grown.extend_from_slice(self.bytes());
            self.buffer = grown;
        }
        self.start = 0;
        #[cfg(test)]
        {
            self.relocated += pending;
        }
    }

    #[cfg(test)]
    pub(super) fn relocated(&self) -> usize {
        self.relocated
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::UnprocessedInput;
    use crate::redis::wire::error::ProtocolError;

    const LIMIT: usize = 256;

    #[derive(Debug, Clone)]
    enum Step {
        Append(usize),
        Consume(usize),
    }

    /// 小步居多：有效字节才会反复贴近上限、小幅滑动，这是搬运最容易失去摊销的情形。
    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            4 => (0..=16usize).prop_map(Step::Append),
            1 => (0..=LIMIT).prop_map(Step::Append),
            4 => (0..=16usize).prop_map(Step::Consume),
            1 => (0..=LIMIT).prop_map(Step::Consume),
        ]
    }

    proptest! {
        #[test]
        fn relocation_is_amortized_over_consumed_and_appended_bytes(
            steps in prop::collection::vec(step(), 1..1024),
        ) {
            let mut input = UnprocessedInput::new(LIMIT);
            let mut model = Vec::new();
            let mut next_byte = 0u8;
            let (mut appended, mut consumed) = (0, 0);

            for step in steps {
                match step {
                    Step::Append(len) => {
                        let arrived: Vec<u8> = (0..len)
                            .map(|_| {
                                next_byte = next_byte.wrapping_add(1);
                                next_byte
                            })
                            .collect();
                        if model.len() + len > LIMIT {
                            prop_assert_eq!(
                                input.append(&arrived),
                                Err(ProtocolError::UnprocessedInputLimitExceeded)
                            );
                        } else {
                            input.append(&arrived).unwrap();
                            model.extend(arrived);
                            appended += len;
                        }
                    }
                    Step::Consume(len) => {
                        let len = len.min(model.len());
                        input.consume(len);
                        model.drain(..len);
                        consumed += len;
                    }
                }
                prop_assert_eq!(input.bytes(), model.as_slice());
                prop_assert!(input.relocated <= consumed + 2 * appended);
                prop_assert!(input.buffer.capacity() <= 2 * LIMIT);
            }
        }
    }
}
