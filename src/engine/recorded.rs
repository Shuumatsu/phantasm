use std::mem;

/// 按记下的次序排列的项。前两项各占一个字段，更多的项放在堆上。
///
/// 多数单元只有一两项：这时它只由普通字段组成，按值读写，不向外交出指向自己内部的指针，编译器
/// 可以把它整个拆进寄存器，搬动时不经内存。访问集、作用域与取结果的方法为此都内联进调用方。
#[derive(Debug)]
pub(super) struct Recorded<T> {
    first: Option<T>,
    second: Option<T>,
    rest: Vec<T>,
}

impl<T> Default for Recorded<T> {
    fn default() -> Self {
        Self {
            first: None,
            second: None,
            rest: Vec::new(),
        }
    }
}

impl<T: Copy> Recorded<T> {
    #[inline(always)]
    pub(super) fn push(&mut self, item: T) {
        if self.first.is_none() {
            self.first = Some(item);
        } else if self.second.is_none() {
            self.second = Some(item);
        } else {
            self.rest = pushed(mem::take(&mut self.rest), item);
        }
    }

    /// 再记下 `additional` 项不必再分配。
    #[inline(always)]
    pub(super) fn reserve(&mut self, additional: usize) {
        let spilled = (self.len() + additional).saturating_sub(2);
        if spilled > self.rest.capacity() {
            self.rest = reserved(mem::take(&mut self.rest), spilled);
        }
    }

    #[inline(always)]
    pub(super) fn len(&self) -> usize {
        usize::from(self.first.is_some()) + usize::from(self.second.is_some()) + self.rest.len()
    }

    #[inline(always)]
    pub(super) fn get(&self, position: usize) -> Option<T> {
        match position {
            0 => self.first,
            1 => self.second,
            _ => self.rest.get(position - 2).copied(),
        }
    }

    /// 各项的副本，按记下的次序。
    #[inline(always)]
    pub(super) fn values(&self) -> impl Iterator<Item = T> + '_ {
        self.first
            .into_iter()
            .chain(self.second)
            .chain(self.rest.iter().copied())
    }
}

#[cold]
fn pushed<T>(mut rest: Vec<T>, item: T) -> Vec<T> {
    rest.push(item);
    rest
}

/// 堆上一次备足 `spilled` 项的空间。
#[cold]
fn reserved<T>(mut rest: Vec<T>, spilled: usize) -> Vec<T> {
    rest.reserve(spilled - rest.len());
    rest
}

impl<T> IntoIterator for Recorded<T> {
    type Item = T;
    type IntoIter = IntoIter<T>;

    #[inline(always)]
    fn into_iter(self) -> IntoIter<T> {
        IntoIter {
            first: self.first,
            second: self.second,
            rest: self.rest.into_iter(),
        }
    }
}

pub(super) struct IntoIter<T> {
    first: Option<T>,
    second: Option<T>,
    rest: std::vec::IntoIter<T>,
}

impl<T> IntoIter<T> {
    #[inline(always)]
    pub(super) fn is_empty(&self) -> bool {
        self.first.is_none() && self.second.is_none() && self.rest.len() == 0
    }
}

impl<T> Iterator for IntoIter<T> {
    type Item = T;

    #[inline(always)]
    fn next(&mut self) -> Option<T> {
        self.first
            .take()
            .or_else(|| self.second.take())
            .or_else(|| self.rest.next())
    }
}

#[cfg(test)]
mod tests {
    use super::Recorded;

    #[test]
    fn items_come_back_in_the_order_they_were_recorded() {
        let mut recorded = Recorded::default();
        for item in 0..5 {
            assert_eq!(recorded.len(), item);
            recorded.push(item);
        }
        assert_eq!(recorded.len(), 5);
        assert_eq!(
            (0..6)
                .map(|position| recorded.get(position))
                .collect::<Vec<_>>(),
            [Some(0), Some(1), Some(2), Some(3), Some(4), None]
        );
        assert_eq!(recorded.values().collect::<Vec<_>>(), [0, 1, 2, 3, 4]);

        let mut items = recorded.into_iter();
        assert_eq!(items.next(), Some(0));
        assert!(!items.is_empty());
        assert_eq!(
            items.by_ref().collect::<Vec<_>>(),
            [1, 2, 3, 4],
            "前两项之后接着堆上的项"
        );
        assert!(items.is_empty());
    }

    #[test]
    fn a_reservation_holds_every_item_beyond_the_inline_two() {
        let mut recorded = Recorded::default();
        recorded.reserve(2);
        assert_eq!(recorded.rest.capacity(), 0, "前两项不占堆");

        recorded.reserve(100);
        let spilled = recorded.rest.as_ptr();
        for item in 0..100 {
            recorded.push(item);
        }
        assert_eq!(
            recorded.rest.as_ptr(),
            spilled,
            "备好的空间够放全部的项，不再分配"
        );
        assert_eq!(
            recorded.values().collect::<Vec<_>>(),
            (0..100).collect::<Vec<_>>()
        );
    }
}
