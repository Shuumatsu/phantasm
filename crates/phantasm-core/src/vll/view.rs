use super::access::Buckets;
use super::{AccessIndices, Mode, Phase, RegistrationId, SortKey, Vll};

pub struct Entry<'a, P> {
    pub id: RegistrationId,
    pub key: SortKey,
    pub is_granted: bool,
    pub payload: &'a P,
    access: &'a AccessIndices,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Occupied {
    pub shared: usize,
    pub exclusive: usize,
}

pub fn bucket(bucket_bits: u32, hash: u64) -> u32 {
    Buckets::new(bucket_bits).bucket(hash)
}

impl<P> Vll<P> {
    pub fn entries(&self) -> impl Iterator<Item = Entry<'_, P>> {
        self.registrations
            .iter_from(self.order.head(&self.registrations))
            .map(|(ticket, registration)| Entry {
                id: RegistrationId(ticket),
                key: registration.key,
                is_granted: registration.phase == Phase::Granted,
                payload: &registration.payload,
                access: &registration.access,
            })
    }

    pub fn bucket(&self, hash: u64) -> u32 {
        self.buckets.bucket(hash)
    }

    pub fn occupied(&self, hash: u64) -> Occupied {
        let exclusive = self
            .occupancy
            .contention(self.buckets.index(hash, Mode::Shared));
        let total = self
            .occupancy
            .contention(self.buckets.index(hash, Mode::Exclusive));
        Occupied {
            shared: total - exclusive,
            exclusive,
        }
    }

    pub fn locks_exclusively(&self, entry: &Entry<'_, P>, hash: u64) -> bool {
        entry
            .access
            .conflicts_with_index(self.buckets.index(hash, Mode::Shared))
    }

    pub fn sweep_cursor(&self) -> Option<RegistrationId> {
        self.suspended_sweep
            .map(|suspended| RegistrationId(suspended.cursor))
    }
}
