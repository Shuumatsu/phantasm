use phantasm_core::engine::EngineSnapshot;
use phantasm_core::redis::ProtocolSnapshot;
use phantasm_metrics::CoreSample;
use phantasm_runtime::EventLoopSnapshot;
use phantasm_runtime::mailbox::MailboxSnapshot;
use phantasm_runtime::uring::UringSnapshot;

pub(super) struct CoreMetricsInput {
    pub(super) updated_elapsed_nanos: u64,
    pub(super) connected_clients: usize,
    pub(super) connections_accepted_total: u64,
    pub(super) output_buffer_bytes: usize,
    pub(super) engine: EngineSnapshot,
    pub(super) protocol: ProtocolSnapshot,
    pub(super) mailbox: MailboxSnapshot,
    pub(super) uring: UringSnapshot,
    pub(super) event_loop: EventLoopSnapshot,
}

impl CoreMetricsInput {
    pub(super) fn sample(&self) -> CoreSample {
        let Self {
            engine,
            protocol,
            mailbox,
            uring,
            event_loop,
            ..
        } = self;
        let vll = &engine.vll;
        CoreSample {
            updated_elapsed_nanos: self.updated_elapsed_nanos,
            connected_clients: self.connected_clients as u64,
            connections_accepted_total: self.connections_accepted_total,
            output_buffer_bytes: self.output_buffer_bytes as u64,
            shard_keys: engine.keys as u64,
            blocked_clients: engine.blocked_waiters as u64,
            units_local_fast_total: engine.units_local_fast,
            units_local_contended_total: engine.units_local_contended,
            units_remote_single_shard_total: engine.units_remote_single_shard,
            units_multi_shard_total: engine.units_multi_shard,
            pending_units: engine.pending_units as u64,
            vll_in_flight: vll.in_flight as u64,
            vll_queued: vll.queued as u64,
            vll_admitted_granted_total: vll.admitted_granted,
            vll_admitted_queued_total: vll.admitted_queued,
            vll_anchored_total: vll.anchored,
            vll_advanced_total: vll.advanced,
            vll_realignments_total: engine.vll_realignments,
            vll_sweeps_total: vll.sweeps,
            vll_sweep_scanned_total: vll.sweep_scanned,
            vll_sweep_granted_total: vll.sweep_granted,
            vll_sweep_budget_exhausted_total: vll.sweep_budget_exhausted,
            vll_sweep_max_scanned: vll.sweep_max_scanned,
            mailbox_inbound_depth: mailbox.inbound_depth as u64,
            mailbox_outbound_segments: mailbox.outbound_segments as u64,
            provided_buffers_leased: uring.provided_buffers_leased as u64,
            provided_buffers_enobufs_total: uring.provided_buffers_enobufs_total,
            event_loop_rounds_total: event_loop.rounds,
            event_loop_busy_nanos_total: event_loop.busy_nanos_total,
            event_loop_max_round_nanos: event_loop.max_round_nanos,
            commands_rejected_total: protocol.rejected_commands,
            wrongtype_errors_total: protocol.wrongtype_errors,
            commands_total: protocol.commands,
        }
    }
}

#[cfg(test)]
mod tests {
    use phantasm_core::engine::EngineSnapshot;
    use phantasm_core::redis::{CommandName, ProtocolSnapshot};
    use phantasm_core::vll::VllSnapshot;
    use phantasm_metrics::{COMMAND_COUNT, CoreSample};
    use phantasm_runtime::EventLoopSnapshot;
    use phantasm_runtime::mailbox::MailboxSnapshot;
    use phantasm_runtime::uring::UringSnapshot;

    use super::CoreMetricsInput;

    #[test]
    fn every_layer_snapshot_lands_in_its_sample_field() {
        let mut commands = [0; COMMAND_COUNT];
        commands[CommandName::Get.index()] = 32;
        commands[CommandName::Set.index()] = 33;
        let input = CoreMetricsInput {
            updated_elapsed_nanos: 1,
            connected_clients: 2,
            connections_accepted_total: 3,
            output_buffer_bytes: 4,
            engine: EngineSnapshot {
                keys: 5,
                blocked_waiters: 6,
                pending_units: 11,
                units_local_fast: 7,
                units_local_contended: 8,
                units_remote_single_shard: 9,
                units_multi_shard: 10,
                vll_realignments: 18,
                vll: VllSnapshot {
                    in_flight: 12,
                    queued: 13,
                    admitted_granted: 14,
                    admitted_queued: 15,
                    anchored: 16,
                    advanced: 17,
                    sweeps: 19,
                    sweep_scanned: 20,
                    sweep_granted: 21,
                    sweep_budget_exhausted: 22,
                    sweep_max_scanned: 23,
                },
            },
            protocol: ProtocolSnapshot {
                commands,
                rejected_commands: 31,
                wrongtype_errors: 34,
            },
            mailbox: MailboxSnapshot {
                inbound_depth: 24,
                outbound_segments: 25,
            },
            uring: UringSnapshot {
                provided_buffers_leased: 26,
                provided_buffers_enobufs_total: 27,
            },
            event_loop: EventLoopSnapshot {
                rounds: 28,
                busy_nanos_total: 29,
                max_round_nanos: 30,
            },
        };

        assert_eq!(
            input.sample(),
            CoreSample {
                updated_elapsed_nanos: 1,
                connected_clients: 2,
                connections_accepted_total: 3,
                output_buffer_bytes: 4,
                shard_keys: 5,
                blocked_clients: 6,
                units_local_fast_total: 7,
                units_local_contended_total: 8,
                units_remote_single_shard_total: 9,
                units_multi_shard_total: 10,
                pending_units: 11,
                vll_in_flight: 12,
                vll_queued: 13,
                vll_admitted_granted_total: 14,
                vll_admitted_queued_total: 15,
                vll_anchored_total: 16,
                vll_advanced_total: 17,
                vll_realignments_total: 18,
                vll_sweeps_total: 19,
                vll_sweep_scanned_total: 20,
                vll_sweep_granted_total: 21,
                vll_sweep_budget_exhausted_total: 22,
                vll_sweep_max_scanned: 23,
                mailbox_inbound_depth: 24,
                mailbox_outbound_segments: 25,
                provided_buffers_leased: 26,
                provided_buffers_enobufs_total: 27,
                event_loop_rounds_total: 28,
                event_loop_busy_nanos_total: 29,
                event_loop_max_round_nanos: 30,
                commands_rejected_total: 31,
                wrongtype_errors_total: 34,
                commands_total: commands,
            }
        );
    }
}
