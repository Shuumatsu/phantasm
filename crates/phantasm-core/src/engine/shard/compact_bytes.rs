pub(super) const KEY_INLINE_CAPACITY: usize = 22;
pub(super) const VALUE_INLINE_CAPACITY: usize = 30;

pub(super) type CompactKey = CompactBytes<KEY_INLINE_CAPACITY>;
pub(super) type CompactValueBytes = CompactBytes<VALUE_INLINE_CAPACITY>;

const _: () = assert!(size_of::<CompactKey>() == 24);
const _: () = assert!(size_of::<CompactValueBytes>() == 32);

#[derive(Clone, Debug)]
pub(super) enum CompactBytes<const INLINE: usize> {
    Inline { len: u8, bytes: [u8; INLINE] },
    Heap(Box<[u8]>),
}

impl<const INLINE: usize> CompactBytes<INLINE> {
    #[inline]
    pub(super) fn from_slice(source: &[u8]) -> Self {
        const { assert!(INLINE <= u8::MAX as usize) };
        if source.len() <= INLINE {
            let mut bytes = [0; INLINE];
            bytes[..source.len()].copy_from_slice(source);
            Self::Inline {
                len: source.len() as u8,
                bytes,
            }
        } else {
            Self::Heap(Box::from(source))
        }
    }

    #[inline]
    pub(super) fn as_slice(&self) -> &[u8] {
        match self {
            Self::Inline { len, bytes } => &bytes[..usize::from(*len).min(INLINE)],
            Self::Heap(bytes) => bytes,
        }
    }

    #[inline]
    pub(super) fn replace_from_slice(&mut self, source: &[u8]) {
        const { assert!(INLINE <= u8::MAX as usize) };
        if source.len() <= INLINE {
            let mut bytes = [0; INLINE];
            bytes[..source.len()].copy_from_slice(source);
            *self = Self::Inline {
                len: source.len() as u8,
                bytes,
            };
            return;
        }
        if let Self::Heap(existing) = self
            && existing.len() == source.len()
        {
            existing.copy_from_slice(source);
            return;
        }
        *self = Self::Heap(Box::from(source));
    }
}

impl<const INLINE: usize> PartialEq<[u8]> for CompactBytes<INLINE> {
    #[inline]
    fn eq(&self, other: &[u8]) -> bool {
        self.as_slice() == other
    }
}

impl<const INLINE: usize> PartialEq for CompactBytes<INLINE> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl<const INLINE: usize> Eq for CompactBytes<INLINE> {}

#[cfg(test)]
mod tests {
    use super::{CompactKey, CompactValueBytes, KEY_INLINE_CAPACITY, VALUE_INLINE_CAPACITY};

    #[test]
    fn inline_and_heap_boundaries_preserve_exact_bytes() {
        for len in [
            0,
            1,
            KEY_INLINE_CAPACITY - 1,
            KEY_INLINE_CAPACITY,
            KEY_INLINE_CAPACITY + 1,
            VALUE_INLINE_CAPACITY,
            VALUE_INLINE_CAPACITY + 1,
            128,
        ] {
            let payload: Vec<u8> = (0..len).map(|index| (index * 7 + 3) as u8).collect();
            let key = CompactKey::from_slice(&payload);
            let value = CompactValueBytes::from_slice(&payload);
            assert_eq!(key.as_slice(), payload.as_slice());
            assert_eq!(value.as_slice(), payload.as_slice());
            assert_eq!(
                matches!(key, CompactKey::Inline { .. }),
                len <= KEY_INLINE_CAPACITY
            );
            assert_eq!(
                matches!(value, CompactValueBytes::Inline { .. }),
                len <= VALUE_INLINE_CAPACITY
            );
        }
    }

    #[test]
    fn equal_length_heap_replacement_reuses_existing_allocation() {
        let first = vec![b'a'; VALUE_INLINE_CAPACITY + 8];
        let second = vec![b'b'; VALUE_INLINE_CAPACITY + 8];
        let mut stored = CompactValueBytes::from_slice(&first);
        let original_ptr = stored.as_slice().as_ptr();

        stored.replace_from_slice(&second);
        assert_eq!(stored.as_slice(), second.as_slice());
        assert_eq!(stored.as_slice().as_ptr(), original_ptr);

        stored.replace_from_slice(b"short");
        assert_eq!(stored.as_slice(), b"short");
        assert!(matches!(stored, CompactValueBytes::Inline { .. }));
    }
}
