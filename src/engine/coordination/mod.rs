mod in_flight;
mod message;
mod pieces;
mod routing;

use std::cell::RefMut;
use std::mem;
use std::rc::Rc;
use std::task::{Poll, Waker};

use bytes::Bytes;
use smallvec::{SmallVec, smallvec};

use super::operation::{Operation, Outcome, OwnedOutcomes};
use super::recorded::Recorded;
use super::shard::{Delivery, PopOrWait, Shard, WaitId, WaiterKey, WrongType};
use crate::runtime::cores::CoreId;
use crate::runtime::mailbox::Mailbox;
pub(in crate::engine) use in_flight::EntryAddress;
use in_flight::{Entry, EntryState, Gathering, InFlight};
pub use message::Message;
use message::{Grant, Kind, OwnedOperation, Piece};
#[cfg(test)]
pub(crate) use message::{MessageKind, Observed, UnitTag};
use pieces::Pieces;
pub(in crate::engine) use routing::FirstRemote;
pub use routing::shard_of;

/// 本核的 shard 与在途表，多核部署时还有通往别的核的邮箱。没有当场完成的单元在在途表里占一个
/// 条目，阻塞弹出以条目地址加入 shard 上的等待者。
pub(in crate::engine) struct State {
    shard: Shard<EntryAddress>,
    in_flight: InFlight,
    peers: Option<Peers>,
}

/// 别的核：键按核数路由到所属的 shard，发往远端 shard 的消息经邮箱。
struct Peers {
    cores: usize,
    mailbox: Rc<dyn Mailbox<Message>>,
}

impl Peers {
    fn send(&self, to: CoreId, kind: Kind) {
        self.mailbox.send(to, Message(kind));
    }
}

pub(in crate::engine) enum PopStart {
    Popped(Result<Bytes, WrongType>),
    Pending(EntryAddress),
}

/// 状态转移交回、留到借用放回之后施加的效果：先析构轮询换下的 waker 与句柄取走结局或析构时
/// 取下的 waker，再唤醒完成的句柄。waker 的析构与唤醒都可能运行任意代码，包括重新进入 engine。
#[must_use = "效果要在借用之外施加"]
#[derive(Default)]
pub(in crate::engine) struct Effects {
    released: SmallVec<[Waker; 1]>,
    woken: SmallVec<[Waker; 2]>,
}

impl Effects {
    /// 放回状态转移所在的借用，再施加效果。
    pub(in crate::engine) fn apply_after_releasing(self, state: RefMut<'_, State>) {
        drop(state);
        let Self { released, woken } = self;
        drop(released);
        for waker in woken {
            waker.wake();
        }
    }
}

const HELD_BY_ITS_HANDLE: &str = "句柄完成或析构之前，它的条目一直在在途表里";
const MULTI_CORE: &str = "远端的条目与消息只出现在多核部署里";

impl State {
    pub(in crate::engine) fn new() -> Self {
        Self {
            shard: Shard::new(),
            in_flight: InFlight::new(CoreId::new(0)),
            peers: None,
        }
    }

    /// 多核部署中的一个核：核号与核数取自邮箱。
    pub(in crate::engine) fn with_mailbox(mailbox: Rc<dyn Mailbox<Message>>) -> Self {
        Self {
            shard: Shard::new(),
            in_flight: InFlight::new(mailbox.core()),
            peers: Some(Peers {
                cores: mailbox.cores(),
                mailbox,
            }),
        }
    }

    /// 本核单元的一个操作；单元的操作都执行完毕之后必须调用 [`Self::depart`]。
    #[inline(always)]
    pub(in crate::engine) fn execute(&mut self, operation: Operation<'_>) -> Outcome<&[u8]> {
        self.shard.execute(operation)
    }

    pub(in crate::engine) fn has_created_lists(&self) -> bool {
        self.shard.has_created_lists()
    }

    /// 本核的单元离开：执行没取结果的操作，再把单元新建的列表交给等待者。
    pub(in crate::engine) fn depart<'k>(
        &mut self,
        unread: impl IntoIterator<Item = Operation<'k>>,
    ) -> Effects {
        for operation in unread {
            self.shard.execute(operation);
        }
        let mut effects = Effects::default();
        self.hand_off(&mut effects);
        effects
    }

    /// 单元第一个落在别的 shard 上的操作；单核部署或者键都在本核时为 `None`。
    #[inline(always)]
    pub(in crate::engine) fn first_remote(
        &self,
        operations: &Recorded<Operation<'_>>,
    ) -> Option<FirstRemote> {
        let peers = self.peers.as_ref()?;
        routing::first_remote(operations, self.in_flight.core(), peers.cores)
    }

    /// 单元有操作落在别的 shard 上：每个远端 shard 的操作合成一条 `Admit`，按 shard 首次出现的
    /// 次序连续发出；本核的片当场执行并交接。各片的结果随 `Granted` 回到返回的条目。
    pub(in crate::engine) fn depart_across(
        &mut self,
        operations: Recorded<Operation<'_>>,
        first: FirstRemote,
    ) -> (EntryAddress, Effects) {
        let peers = self.peers.as_ref().expect(MULTI_CORE);
        let core = self.in_flight.core();
        let pieces = Pieces::route(&operations, core, first, peers.cores);

        let unit = self.in_flight.vacant_address();
        let mut local = None;
        for (index, &shard) in pieces.shards().iter().enumerate() {
            if shard == core {
                local = Some(index);
                continue;
            }
            let piece = pieces
                .operations(&operations, index)
                .map(OwnedOperation::copied)
                .collect();
            peers.send(
                shard,
                Kind::Admit {
                    unit,
                    piece: Piece::Operations(piece),
                },
            );
        }
        let remote = pieces.shards().len() - usize::from(local.is_some());
        let awaiting = u32::try_from(remote).expect("片数不超过核数");
        let local_outcomes = local.map(|index| {
            pieces
                .operations(&operations, index)
                .map(|operation| self.shard.execute(operation).into_owned())
                .collect()
        });

        let mut gathering = Gathering::new(pieces);
        if let Some(outcomes) = local_outcomes {
            gathering.fill(core, outcomes);
        }
        let inserted = self
            .in_flight
            .insert(awaiting, EntryState::Gathering(gathering));
        debug_assert_eq!(inserted, unit, "单元以下一个空槽的地址发出 Admit");
        let mut effects = Effects::default();
        if local.is_some() {
            self.hand_off(&mut effects);
        }
        (unit, effects)
    }

    /// 键在本核时弹出，或者在同一步加入等待者；键在远端时由所属的 shard 这样做，结果随
    /// `Granted` 回来。
    pub(in crate::engine) fn pop_front_or_wait(&mut self, key: &[u8]) -> PopStart {
        if let Some(peers) = &self.peers {
            let shard = shard_of(key, peers.cores);
            if shard != self.in_flight.core() {
                let unit = self.in_flight.insert(
                    1,
                    EntryState::PopAdmitting {
                        shard,
                        revoke: false,
                    },
                );
                let key = Bytes::copy_from_slice(key);
                peers.send(
                    shard,
                    Kind::Admit {
                        unit,
                        piece: Piece::PopFrontOrWait { key },
                    },
                );
                return PopStart::Pending(unit);
            }
        }
        let address = self.in_flight.vacant_address();
        match self
            .shard
            .pop_front_or_wait(WaiterKey::Borrowed(key), address)
        {
            PopOrWait::Immediate(popped, _) => PopStart::Popped(popped),
            PopOrWait::Waiting(id) => {
                let inserted = self.in_flight.insert(0, EntryState::LocalWaiter(id));
                debug_assert_eq!(inserted, address, "加入等待者时用的是下一个空槽的地址");
                PopStart::Pending(address)
            }
        }
    }

    pub(in crate::engine) fn poll(
        &mut self,
        address: EntryAddress,
        waker: &Waker,
    ) -> (Poll<OwnedOutcomes>, Effects) {
        let mut effects = Effects::default();
        let entry = self.in_flight.get_mut(address).expect(HELD_BY_ITS_HANDLE);
        let polled = match &mut entry.state {
            EntryState::Complete(outcomes) => {
                let outcomes = mem::take(outcomes);
                self.let_go(address, &mut effects);
                Poll::Ready(outcomes)
            }
            _ => {
                if !entry
                    .waker
                    .as_ref()
                    .is_some_and(|registered| registered.will_wake(waker))
                {
                    effects.released.extend(entry.waker.replace(waker.clone()));
                }
                Poll::Pending
            }
        };
        (polled, effects)
    }

    /// 单元在等别的连接：阻塞弹出加入了等待者，结局取决于别的连接何时追加元素。其余单元的结局
    /// 总会到达。
    pub(in crate::engine) fn waits_for_other_connections(&self, address: EntryAddress) -> bool {
        self.in_flight.get(address).is_some_and(|entry| {
            matches!(
                entry.state,
                EntryState::LocalWaiter(_) | EntryState::RemoteWaiter { .. }
            )
        })
    }

    /// 撤销阻塞弹出的等待：本核的等待者当场撤销；远端的等待者发出 `Revoke`，编号未到时先记下
    /// 意图。其余单元没有等待可撤销。
    pub(in crate::engine) fn revoke(&mut self, address: EntryAddress) {
        let entry = self.in_flight.get_mut(address).expect(HELD_BY_ITS_HANDLE);
        match &mut entry.state {
            EntryState::LocalWaiter(id) => {
                let revoked = self.shard.revoke(*id);
                debug_assert_eq!(revoked, Some(address), "交接会在同一步结束条目的等待");
                entry.state = EntryState::Complete(smallvec![Outcome::PopFront(Ok(None))]);
            }
            EntryState::PopAdmitting { revoke, .. } => *revoke = true,
            EntryState::RemoteWaiter {
                shard,
                id,
                revoke_sent,
            } => {
                if !*revoke_sent {
                    *revoke_sent = true;
                    entry.awaiting += 1;
                    let peers = self.peers.as_ref().expect(MULTI_CORE);
                    peers.send(
                        *shard,
                        Kind::Revoke {
                            unit: address,
                            id: *id,
                        },
                    );
                }
            }
            EntryState::Gathering(_) | EntryState::Complete(_) | EntryState::Settled => {}
        }
    }

    /// 句柄在完成之前析构：阻塞弹出随之撤销，其余单元的结果丢弃。
    pub(in crate::engine) fn release(&mut self, address: EntryAddress) -> Effects {
        self.revoke(address);
        let mut effects = Effects::default();
        self.let_go(address, &mut effects);
        effects
    }

    /// 句柄不再等结局：取走了结局，或者在完成之前析构。它留下的 waker 取下，没取走的结果丢弃；
    /// 条目转为无主，预期的消息到齐后回收。
    fn let_go(&mut self, address: EntryAddress, effects: &mut Effects) {
        let entry = self.in_flight.get_mut(address).expect(HELD_BY_ITS_HANDLE);
        entry.held = false;
        effects.released.extend(entry.waker.take());
        if matches!(
            entry.state,
            EntryState::Gathering(_) | EntryState::Complete(_)
        ) {
            entry.state = EntryState::Settled;
        }
        if entry.is_finished() {
            self.recycle(address);
        }
    }

    /// 别的核发来的一条消息。
    pub(in crate::engine) fn receive(&mut self, from: CoreId, Message(kind): Message) -> Effects {
        let mut effects = Effects::default();
        match kind {
            Kind::Admit { unit, piece } => self.admit(from, unit, piece, &mut effects),
            Kind::Revoke { unit, id } => self.receive_revoke(from, unit, id),
            Kind::Granted { unit, grant } => {
                self.advance(unit, &mut effects, |entry, peers, effects| {
                    granted(entry, unit, from, grant, peers, effects);
                });
            }
            Kind::Revoked { unit } => {
                self.advance(unit, &mut effects, |entry, _, effects| {
                    revoked(entry, effects)
                });
            }
            Kind::RevokeFailed { unit } => {
                self.advance(unit, &mut effects, |entry, _, _| revoke_failed(entry));
            }
            Kind::Delivery { unit, element } => {
                self.advance(unit, &mut effects, |entry, _, effects| {
                    delivered(entry, element, effects);
                });
            }
        }
        effects
    }

    /// shard 一侧：收到一片即授予并执行，结果随 `Granted` 回到协调者。
    fn admit(&mut self, from: CoreId, unit: EntryAddress, piece: Piece, effects: &mut Effects) {
        debug_assert_eq!(unit.core(), from, "Admit 来自单元的协调者");
        let grant = match piece {
            Piece::Operations(operations) => {
                let outcomes = operations
                    .iter()
                    .map(|operation| self.shard.execute(operation.view()).into_owned())
                    .collect();
                self.hand_off(effects);
                Grant::Outcomes(outcomes)
            }
            Piece::PopFrontOrWait { key } => {
                match self.shard.pop_front_or_wait(WaiterKey::Owned(key), unit) {
                    PopOrWait::Immediate(popped, _) => Grant::Popped(popped),
                    PopOrWait::Waiting(id) => Grant::Waiter(id),
                }
            }
        };
        let peers = self.peers.as_ref().expect(MULTI_CORE);
        peers.send(from, Kind::Granted { unit, grant });
    }

    /// shard 一侧：撤销远端协调者的等待者。交接已经结束了它时，那次交接的 `Delivery` 已经在
    /// 同一条通道上先发出。
    fn receive_revoke(&mut self, from: CoreId, unit: EntryAddress, id: WaitId) {
        debug_assert_eq!(unit.core(), from, "Revoke 来自单元的协调者");
        let reply = match self.shard.revoke(id) {
            Some(revoked) => {
                debug_assert_eq!(revoked, unit, "等待者编号指向发出撤销的单元");
                Kind::Revoked { unit }
            }
            None => Kind::RevokeFailed { unit },
        };
        let peers = self.peers.as_ref().expect(MULTI_CORE);
        peers.send(from, reply);
    }

    /// 发给本核条目的消息：按条目的状态表走一步，走完之后句柄不再等结局、也没有预期的消息时
    /// 回收条目。地址不符的迟到消息丢弃。
    fn advance(
        &mut self,
        unit: EntryAddress,
        effects: &mut Effects,
        step: impl FnOnce(&mut Entry, &Peers, &mut Effects),
    ) {
        let Some(entry) = self.in_flight.addressed(unit) else {
            return;
        };
        step(entry, self.peers.as_ref().expect(MULTI_CORE), effects);
        if entry.is_finished() {
            self.recycle(unit);
        }
    }

    /// 单元在本核 shard 上的片执行完毕：新建的列表交给等待者。本核的等待者就地完成，waker 收进
    /// `effects`；别的核的等待者经 `Delivery` 收到元素。
    fn hand_off(&mut self, effects: &mut Effects) {
        let core = self.in_flight.core();
        for Delivery { receiver, element } in self.shard.depart() {
            if receiver.core() != core {
                let peers = self.peers.as_ref().expect(MULTI_CORE);
                peers.send(
                    receiver.core(),
                    Kind::Delivery {
                        unit: receiver,
                        element,
                    },
                );
                continue;
            }
            let entry = self
                .in_flight
                .get_mut(receiver)
                .expect("本核的等待者总有在世的条目");
            debug_assert!(
                matches!(entry.state, EntryState::LocalWaiter(_)),
                "交付只给还在等的等待者"
            );
            entry.state = EntryState::Complete(smallvec![Outcome::PopFront(Ok(Some(element)))]);
            effects.woken.extend(entry.waker.take());
        }
    }

    /// 移除句柄不再等结局、也没有预期的消息的条目。
    fn recycle(&mut self, address: EntryAddress) {
        let removed = self.in_flight.remove(address);
        debug_assert!(removed.waker.is_none(), "句柄放手时已取下 waker");
    }

    #[cfg(test)]
    pub(in crate::engine) fn is_quiescent(&self) -> bool {
        self.in_flight.is_empty() && !self.shard.has_waiters()
    }
}

/// 单元的结局已定：句柄还等着结局时交给它并唤醒，否则丢弃。
fn complete(entry: &mut Entry, outcomes: OwnedOutcomes, effects: &mut Effects) {
    if entry.held {
        entry.state = EntryState::Complete(outcomes);
        effects.woken.extend(entry.waker.take());
    } else {
        entry.state = EntryState::Settled;
    }
}

/// `Granted`：授予时弹出的结果、阻塞弹出加入的等待者，或者一片的结果。
fn granted(
    entry: &mut Entry,
    unit: EntryAddress,
    from: CoreId,
    grant: Grant,
    peers: &Peers,
    effects: &mut Effects,
) {
    match (mem::replace(&mut entry.state, EntryState::Settled), grant) {
        // 授予时的弹出先于任何撤销。
        (EntryState::PopAdmitting { .. }, Grant::Popped(popped)) => {
            entry.awaiting -= 1;
            complete(
                entry,
                smallvec![Outcome::PopFront(popped.map(Some))],
                effects,
            );
        }
        (EntryState::PopAdmitting { shard, revoke }, Grant::Waiter(id)) => {
            debug_assert_eq!(shard, from, "Granted 来自 Admit 发往的 shard");
            if revoke {
                // 撤销意图在编号到达时生效：等撤销的回复，替下这条 Granted。
                peers.send(shard, Kind::Revoke { unit, id });
            } else {
                entry.awaiting -= 1;
            }
            entry.state = EntryState::RemoteWaiter {
                shard,
                id,
                revoke_sent: revoke,
            };
            // 单元从此在等别的连接：唤醒句柄，持有者据此重新判断。
            effects.woken.extend(entry.waker.take());
        }
        (EntryState::Gathering(mut gathering), Grant::Outcomes(outcomes)) => {
            entry.awaiting -= 1;
            gathering.fill(from, outcomes);
            if entry.awaiting == 0 {
                complete(entry, gathering.assemble(), effects);
            } else {
                entry.state = EntryState::Gathering(gathering);
            }
        }
        (EntryState::Settled, Grant::Outcomes(_)) => entry.awaiting -= 1,
        (state, _) => {
            debug_assert!(false, "Granted 只发给等着它的条目");
            entry.state = state;
        }
    }
}

/// `Revoked`：撤销在远端 shard 上先于交接生效。
fn revoked(entry: &mut Entry, effects: &mut Effects) {
    if matches!(
        entry.state,
        EntryState::RemoteWaiter {
            revoke_sent: true,
            ..
        }
    ) {
        entry.awaiting -= 1;
        complete(entry, smallvec![Outcome::PopFront(Ok(None))], effects);
    } else {
        debug_assert!(false, "Revoked 只回复发出了 Revoke 的等待者");
    }
}

/// `RevokeFailed`：交接先结束了等待者，结局已随先到的 `Delivery` 定下。
fn revoke_failed(entry: &mut Entry) {
    debug_assert!(
        matches!(entry.state, EntryState::Complete(_) | EntryState::Settled),
        "交接的 Delivery 先于 RevokeFailed 到达"
    );
    entry.awaiting -= 1;
}

/// `Delivery`：交接把元素交给了远端 shard 上的等待者。
fn delivered(entry: &mut Entry, element: Bytes, effects: &mut Effects) {
    if matches!(entry.state, EntryState::RemoteWaiter { .. }) {
        complete(
            entry,
            smallvec![Outcome::PopFront(Ok(Some(element)))],
            effects,
        );
    } else {
        debug_assert!(false, "Delivery 只发给远端 shard 上还在等的等待者");
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;
    use std::task::{Poll, Waker};

    use crate::engine::testing::{
        Cores, MessageKind, Reentry, complete, flagged, get, pending, poll, pop, popped, push,
        reentering, wait,
    };
    use crate::engine::{Access, Elements, Operations};

    /// 两个核：单元由 0 号核协调，键落在 1 号 shard 上。
    fn remote_list(cores: &Cores) -> String {
        cores.key_on(1, "list")
    }

    #[track_caller]
    fn kinds(cores: &Cores, from: usize, to: usize) -> Vec<MessageKind> {
        std::iter::from_fn(|| cores.deliver(from, to))
            .map(|observed| observed.kind)
            .collect()
    }

    #[test]
    fn a_unit_with_every_key_local_sends_nothing() {
        let cores = Cores::new(2);
        let engine = cores.engine(0);
        let (key, list) = (cores.key_on(0, "key"), cores.key_on(0, "list"));
        let mut access = Access::default();
        access.write(key.as_bytes());
        access.write(list.as_bytes());
        let mut scope = engine.admit(access);
        scope.set(key.as_bytes(), b"value").unwrap();
        scope
            .push_back(list.as_bytes(), Elements::Borrowed(&[b"a"]))
            .unwrap();
        let mut outcomes = complete(scope.depart());
        outcomes.stored();
        assert_eq!(outcomes.pushed(), Ok(1));
        drop(outcomes);

        let mut waiter = wait(engine, cores.key_on(0, "empty").as_bytes());
        waiter.revoke();
        assert_eq!(popped(&mut waiter), None);
        assert!(cores.network().is_empty(), "键都在本核的单元不发消息");
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_remote_unit_completes_when_its_grant_arrives() {
        let cores = Cores::new(2);
        let key = cores.key_on(1, "key");
        let mut access = Access::default();
        access.write(key.as_bytes());
        let mut scope = cores.engine(0).admit(access);
        scope.set(key.as_bytes(), b"value").unwrap();
        let mut handle = pending(scope.depart());
        let flag = flagged(&mut handle);

        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Admit]);
        assert!(!flag.is_set(), "结果随 Granted 回到协调者");
        assert_eq!(
            get(cores.engine(1), key.as_bytes()).as_deref(),
            Some(&b"value"[..])
        );
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Granted]);
        assert!(flag.is_set());
        let Poll::Ready(mut outcomes) = poll(&mut handle, Waker::noop()) else {
            panic!("Granted 到达之后句柄完成")
        };
        outcomes.stored();
        drop(outcomes);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_unit_across_shards_sends_one_admit_per_remote_shard() {
        let cores = Cores::new(3);
        let keys = [
            cores.key_on(1, "a"),
            cores.key_on(2, "b"),
            cores.key_on(1, "c"),
            cores.key_on(0, "d"),
            cores.key_on(2, "e"),
        ];
        let mut access = Access::default();
        for key in &keys {
            access.write(key.as_bytes());
        }
        let mut scope = cores.engine(0).admit(access);
        for key in &keys {
            scope.set(key.as_bytes(), key.as_bytes()).unwrap();
        }
        let mut handle = pending(scope.depart());
        assert_eq!(
            get(cores.engine(0), keys[3].as_bytes()).as_deref(),
            Some(keys[3].as_bytes()),
            "本核的片在离开时当场执行"
        );

        let one = cores.deliver(0, 1).expect("发往 1 号 shard 的 Admit");
        let two = cores.deliver(0, 2).expect("发往 2 号 shard 的 Admit");
        assert_eq!(
            (one.kind, two.kind),
            (MessageKind::Admit, MessageKind::Admit)
        );
        assert_eq!(one.unit, two.unit, "各片属于同一个单元");
        assert!(
            cores.deliver(0, 1).is_none() && cores.deliver(0, 2).is_none(),
            "每个远端 shard 的操作合成一条 Admit"
        );
        cores.deliver_all();
        let Poll::Ready(mut outcomes) = poll(&mut handle, Waker::noop()) else {
            panic!("各片的 Granted 都已到达")
        };
        for _ in &keys {
            outcomes.stored();
        }
        drop(outcomes);
        for (key, shard) in keys.iter().zip([1, 2, 1, 0, 2]) {
            assert_eq!(
                get(cores.engine(shard), key.as_bytes()).as_deref(),
                Some(key.as_bytes())
            );
        }
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_unit_across_shards_reassembles_outcomes_in_call_order() {
        let cores = Cores::new(3);
        let keys: Vec<String> = (0..3).map(|shard| cores.key_on(shard, "key")).collect();
        for (shard, key) in keys.iter().enumerate() {
            let mut access = Access::default();
            access.write(key.as_bytes());
            let mut scope = cores.engine(shard).admit(access);
            scope.set(key.as_bytes(), key.as_bytes()).unwrap();
            complete(scope.depart()).stored();
        }

        let [zero, one, two] = [0, 1, 2].map(|shard| keys[shard].as_bytes());
        let mut access = Access::default();
        for key in [two, zero, one] {
            access.write(key);
        }
        let mut scope = cores.engine(0).admit(access);
        scope.get(two).unwrap();
        scope.get(zero).unwrap();
        scope.get(one).unwrap();
        scope.delete(one).unwrap();
        scope.get(two).unwrap();
        scope.get(one).unwrap();
        let mut handle = pending(scope.depart());
        let flag = flagged(&mut handle);

        assert_eq!(kinds(&cores, 0, 2), [MessageKind::Admit]);
        assert_eq!(kinds(&cores, 2, 0), [MessageKind::Granted]);
        assert!(!flag.is_set(), "还差 1 号 shard 的结果");
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Admit]);
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Granted]);
        assert!(flag.is_set());

        let Poll::Ready(mut outcomes) = poll(&mut handle, Waker::noop()) else {
            panic!("各片的 Granted 都已到达")
        };
        assert_eq!(outcomes.got(), Ok(Some(two)));
        assert_eq!(outcomes.got(), Ok(Some(zero)));
        assert_eq!(outcomes.got(), Ok(Some(one)));
        assert!(outcomes.deleted());
        assert_eq!(outcomes.got(), Ok(Some(two)));
        assert_eq!(outcomes.got(), Ok(None), "同一片里的操作按调用顺序执行");
        drop(outcomes);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_remote_blocking_pop_pops_at_grant_when_the_list_has_elements() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        push(cores.engine(1), list.as_bytes(), &[b"a"]);

        let mut waiter = wait(cores.engine(0), list.as_bytes());
        waiter.revoke();
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::AdmitBlockingPop]);
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Granted]);
        assert_eq!(
            popped(&mut waiter).as_deref(),
            Some(&b"a"[..]),
            "授予时的弹出先于撤销意图"
        );
        assert!(
            cores.are_quiescent(),
            "弹出之后没有等待者可撤销，不再发消息"
        );
    }

    #[test]
    fn a_remote_blocking_pop_waits_for_other_connections_once_it_joins_the_waiters() {
        let cores = Cores::new(2);
        let local = wait(cores.engine(0), cores.key_on(0, "local").as_bytes());
        assert!(
            local.waits_for_other_connections(),
            "本核的阻塞弹出当场加入等待者"
        );

        let list = remote_list(&cores);
        let mut remote = wait(cores.engine(0), list.as_bytes());
        let flag = flagged(&mut remote);
        assert!(
            !remote.waits_for_other_connections(),
            "Granted 到达之前只等一次往返"
        );
        cores.deliver_all();
        assert!(flag.is_set(), "加入等待者时唤醒句柄");
        assert!(remote.waits_for_other_connections());

        drop((local, remote));
        cores.deliver_all();
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_push_on_one_core_hands_off_to_a_waiter_on_another() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        let mut waiter = wait(cores.engine(0), list.as_bytes());
        let flag = flagged(&mut waiter);
        cores.deliver_all();
        assert!(flag.take(), "加入 1 号 shard 上的等待者时唤醒句柄");
        let flag = flagged(&mut waiter);

        push(cores.engine(1), list.as_bytes(), &[b"a", b"b"]);
        assert!(!flag.is_set(), "交付经消息送到等待者所在的核");
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Delivery]);
        assert!(flag.is_set());
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"a"[..]));
        assert_eq!(pop(cores.engine(1), list.as_bytes()), Ok(Some("b".into())));

        let mut waiter = wait(cores.engine(0), list.as_bytes());
        cores.deliver_all();
        let mut access = Access::default();
        access.write(list.as_bytes());
        let mut scope = cores.engine(0).admit(access);
        scope
            .push_back(list.as_bytes(), Elements::Borrowed(&[b"c"]))
            .unwrap();
        let mut pusher = pending(scope.depart());
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Admit]);
        assert_eq!(
            kinds(&cores, 1, 0),
            [MessageKind::Delivery, MessageKind::Granted],
            "shard 先交接，再回复追加的结果"
        );
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"c"[..]));
        let Poll::Ready(mut outcomes) = poll(&mut pusher, Waker::noop()) else {
            panic!("Granted 已经到达")
        };
        assert_eq!(outcomes.pushed(), Ok(1));
        drop(outcomes);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_revocation_before_the_waiter_id_arrives_is_sent_once_it_arrives() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        let mut waiter = wait(cores.engine(0), list.as_bytes());
        let flag = flagged(&mut waiter);

        waiter.revoke();
        assert_eq!(
            kinds(&cores, 0, 1),
            [MessageKind::AdmitBlockingPop],
            "编号未到，撤销只记下意图"
        );
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Granted]);
        assert!(flag.take(), "加入等待者时唤醒句柄");
        let flag = flagged(&mut waiter);
        assert_eq!(
            kinds(&cores, 0, 1),
            [MessageKind::Revoke],
            "编号一到就发出撤销"
        );
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Revoked]);
        assert!(flag.is_set());
        assert_eq!(popped(&mut waiter), None);
        assert!(cores.are_quiescent());

        push(cores.engine(1), list.as_bytes(), &[b"a"]);
        assert_eq!(
            pop(cores.engine(1), list.as_bytes()),
            Ok(Some("a".into())),
            "撤销之后的元素留在列表里"
        );
    }

    #[test]
    fn a_delivery_crossing_a_revocation_completes_with_the_element() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        let mut waiter = wait(cores.engine(0), list.as_bytes());
        cores.deliver_all();

        waiter.revoke();
        push(cores.engine(1), list.as_bytes(), &[b"a"]);
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Revoke]);
        assert_eq!(
            cores.deliver(1, 0).map(|observed| observed.kind),
            Some(MessageKind::Delivery),
            "交接的 Delivery 先于 RevokeFailed"
        );
        assert_eq!(
            popped(&mut waiter).as_deref(),
            Some(&b"a"[..]),
            "交接先到，结果就是元素"
        );
        assert!(
            !cores.engine(0).is_quiescent(),
            "条目留到 RevokeFailed 到达"
        );
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::RevokeFailed]);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_failed_revocation_arriving_before_the_poll_keeps_the_delivered_element() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        let mut waiter = wait(cores.engine(0), list.as_bytes());
        cores.deliver_all();
        let flag = flagged(&mut waiter);

        waiter.revoke();
        push(cores.engine(1), list.as_bytes(), &[b"a"]);
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Revoke]);
        assert_eq!(
            kinds(&cores, 1, 0),
            [MessageKind::Delivery, MessageKind::RevokeFailed],
            "两条消息都在句柄轮询之前到达"
        );
        assert!(flag.is_set());
        assert_eq!(
            popped(&mut waiter).as_deref(),
            Some(&b"a"[..]),
            "撤销失败不改写交接定下的结局"
        );
        assert!(cores.are_quiescent(), "预期的消息已经到齐，取走结局即回收");
    }

    #[test]
    fn a_handle_dropped_after_a_crossing_delivery_leaves_an_orphan_until_the_revocation_fails() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        let mut waiter = wait(cores.engine(0), list.as_bytes());
        cores.deliver_all();

        waiter.revoke();
        push(cores.engine(1), list.as_bytes(), &[b"a"]);
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Revoke]);
        assert_eq!(
            cores.deliver(1, 0).map(|observed| observed.kind),
            Some(MessageKind::Delivery)
        );
        drop(waiter);
        assert!(
            !cores.engine(0).is_quiescent(),
            "无主的条目留到 RevokeFailed 到达"
        );
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::RevokeFailed]);
        assert!(cores.are_quiescent());
        assert_eq!(
            pop(cores.engine(1), list.as_bytes()),
            Ok(None),
            "交给无主条目的元素随之丢弃"
        );
    }

    #[test]
    fn a_revocation_reaching_the_shard_first_completes_empty() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);
        let mut waiter = wait(cores.engine(0), list.as_bytes());
        cores.deliver_all();

        waiter.revoke();
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Revoke]);
        push(cores.engine(1), list.as_bytes(), &[b"a"]);
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Revoked]);
        assert_eq!(popped(&mut waiter), None);
        assert_eq!(
            pop(cores.engine(1), list.as_bytes()),
            Ok(Some("a".into())),
            "撤销先生效，元素留在列表里"
        );
        assert!(cores.are_quiescent());
    }

    #[test]
    fn an_orphaned_blocking_pop_is_recycled_after_its_expected_messages() {
        let cores = Cores::new(2);
        let list = remote_list(&cores);

        drop(wait(cores.engine(0), list.as_bytes()));
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::AdmitBlockingPop]);
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Granted]);
        assert!(!cores.engine(0).is_quiescent(), "无主的条目等撤销的回复");
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Revoke]);
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Revoked]);
        assert!(cores.are_quiescent());

        let waiter = wait(cores.engine(0), list.as_bytes());
        cores.deliver_all();
        drop(waiter);
        push(cores.engine(1), list.as_bytes(), &[b"a"]);
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Revoke]);
        assert_eq!(
            kinds(&cores, 1, 0),
            [MessageKind::Delivery, MessageKind::RevokeFailed]
        );
        assert!(cores.are_quiescent());
        assert_eq!(
            pop(cores.engine(1), list.as_bytes()),
            Ok(None),
            "交给无主条目的元素随之丢弃"
        );

        push(cores.engine(1), list.as_bytes(), &[b"b"]);
        drop(wait(cores.engine(0), list.as_bytes()));
        cores.deliver_all();
        assert!(cores.are_quiescent());
        assert_eq!(
            pop(cores.engine(1), list.as_bytes()),
            Ok(None),
            "授予时弹出的元素随无主的条目丢弃"
        );
    }

    #[test]
    fn an_orphaned_unit_is_recycled_after_its_last_grant() {
        let cores = Cores::new(3);
        let (one, two) = (cores.key_on(1, "one"), cores.key_on(2, "two"));
        let mut access = Access::default();
        access.write(one.as_bytes());
        access.write(two.as_bytes());
        let mut scope = cores.engine(0).admit(access);
        scope.set(one.as_bytes(), b"1").unwrap();
        scope.set(two.as_bytes(), b"2").unwrap();
        drop(pending(scope.depart()));

        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Admit]);
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Granted]);
        assert!(!cores.engine(0).is_quiescent(), "还差一片的 Granted");
        assert_eq!(kinds(&cores, 0, 2), [MessageKind::Admit]);
        assert_eq!(kinds(&cores, 2, 0), [MessageKind::Granted]);
        assert!(cores.are_quiescent());
        assert_eq!(
            [
                get(cores.engine(1), one.as_bytes()),
                get(cores.engine(2), two.as_bytes())
            ],
            [Some(b"1".to_vec()), Some(b"2".to_vec())],
            "离开之后单元执行到底，与句柄还在不在无关"
        );
    }

    #[test]
    fn a_grant_wakes_the_remote_unit_after_releasing_the_engine() {
        let cores = Rc::new(Cores::new(2));
        let reentry = Reentry::core(&cores, 0);
        let key = cores.key_on(1, "key");
        let mut access = Access::default();
        access.read(key.as_bytes());
        let mut scope = cores.engine(0).admit(access);
        scope.get(key.as_bytes()).unwrap();
        let mut handle = pending(scope.depart());
        assert!(poll(&mut handle, &reentering()).is_pending());

        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Admit]);
        assert_eq!(reentry.count(), 0);
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Granted]);
        assert_eq!(
            reentry.count(),
            2,
            "Granted 完成的 waker 在借用之外唤醒并析构"
        );
        let Poll::Ready(mut outcomes) = poll(&mut handle, Waker::noop()) else {
            panic!("Granted 到达之后句柄完成")
        };
        assert_eq!(outcomes.got(), Ok(None));
        drop(outcomes);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn a_delivery_crossing_a_revocation_wakes_the_waiter_after_releasing_the_engine() {
        let cores = Rc::new(Cores::new(2));
        let reentry = Reentry::core(&cores, 0);
        let list = remote_list(&cores);
        let mut waiter = wait(cores.engine(0), list.as_bytes());
        cores.deliver_all();
        assert!(poll(&mut waiter, &reentering()).is_pending());

        waiter.revoke();
        push(cores.engine(1), list.as_bytes(), &[b"a"]);
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Revoke]);
        assert_eq!(
            cores.deliver(1, 0).map(|observed| observed.kind),
            Some(MessageKind::Delivery)
        );
        assert_eq!(reentry.count(), 2, "交接完成的 waker 在借用之外唤醒并析构");
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"a"[..]));
        assert!(
            !cores.engine(0).is_quiescent(),
            "取走结局之后条目留到 RevokeFailed 到达"
        );
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::RevokeFailed]);
        assert!(cores.are_quiescent());
        assert_eq!(reentry.count(), 2);
    }

    #[test]
    fn a_unit_across_shards_wakes_a_local_waiter_after_releasing_the_engine() {
        let cores = Rc::new(Cores::new(2));
        let reentry = Reentry::core(&cores, 0);
        let (list, remote) = (cores.key_on(0, "list"), cores.key_on(1, "key"));
        let mut waiter = wait(cores.engine(0), list.as_bytes());
        assert!(poll(&mut waiter, &reentering()).is_pending());

        let mut access = Access::default();
        access.write(list.as_bytes());
        access.write(remote.as_bytes());
        let mut scope = cores.engine(0).admit(access);
        scope
            .push_back(list.as_bytes(), Elements::Borrowed(&[b"a"]))
            .unwrap();
        scope.set(remote.as_bytes(), b"value").unwrap();
        let mut pusher = pending(scope.depart());
        assert_eq!(
            reentry.count(),
            2,
            "本核的片交接完成的 waker 在借用之外唤醒并析构"
        );
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"a"[..]));

        cores.deliver_all();
        let Poll::Ready(mut outcomes) = poll(&mut pusher, Waker::noop()) else {
            panic!("远端片的 Granted 已经到达")
        };
        assert_eq!(outcomes.pushed(), Ok(1));
        outcomes.stored();
        drop(outcomes);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn an_admitted_piece_wakes_a_waiter_on_its_shard_after_releasing_the_engine() {
        let cores = Rc::new(Cores::new(2));
        let reentry = Reentry::core(&cores, 1);
        let list = remote_list(&cores);
        let mut waiter = wait(cores.engine(1), list.as_bytes());
        assert!(poll(&mut waiter, &reentering()).is_pending());

        let mut access = Access::default();
        access.write(list.as_bytes());
        let mut scope = cores.engine(0).admit(access);
        scope
            .push_back(list.as_bytes(), Elements::Borrowed(&[b"a"]))
            .unwrap();
        let mut pusher = pending(scope.depart());
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Admit]);
        assert_eq!(
            reentry.count(),
            2,
            "收到的片交接完成的 waker 在借用之外唤醒并析构"
        );
        assert_eq!(popped(&mut waiter).as_deref(), Some(&b"a"[..]));

        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Granted]);
        let Poll::Ready(mut outcomes) = poll(&mut pusher, Waker::noop()) else {
            panic!("Granted 已经到达")
        };
        assert_eq!(outcomes.pushed(), Ok(1));
        drop(outcomes);
        assert!(cores.are_quiescent());
    }

    #[test]
    fn an_orphan_releases_its_waker_after_releasing_the_engine() {
        let cores = Rc::new(Cores::new(2));
        let reentry = Reentry::core(&cores, 0);
        let list = remote_list(&cores);
        let mut waiter = wait(cores.engine(0), list.as_bytes());
        cores.deliver_all();
        assert!(poll(&mut waiter, &reentering()).is_pending());

        drop(waiter);
        assert_eq!(reentry.count(), 1, "句柄析构时登记的 waker 在借用之外析构");
        assert_eq!(kinds(&cores, 0, 1), [MessageKind::Revoke]);
        assert_eq!(kinds(&cores, 1, 0), [MessageKind::Revoked]);
        assert!(cores.are_quiescent(), "撤销的回复到达时回收无主的条目");
        assert_eq!(reentry.count(), 1);
    }
}
