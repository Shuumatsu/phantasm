//! 无状态的共享内存指标查看器：只读映射 `phantasm --metrics-path` 输出的指标文件，按人类可读表格或
//! JSON 输出集群汇总与逐核明细。

use std::fmt::Write as _;
use std::path::PathBuf;

use anyhow::Result;
use clap::Parser;
use phantasm_metrics::{COMMAND_NAMES, ClusterSnapshot, CoreSnapshot, read_metrics};

#[derive(Debug, Parser)]
#[command(version, about = "读取 phantasm 共享内存指标快照")]
struct CommandLine {
    #[arg(help = "共享内存指标文件路径。")]
    path: PathBuf,

    #[arg(long, help = "以 JSON 格式输出全部字段。")]
    json: bool,
}

fn main() -> Result<()> {
    let args = CommandLine::parse();
    let snapshot = read_metrics(&args.path)?;
    if args.json {
        println!("{}", render_json(&snapshot));
    } else {
        print!("{}", render_table(&snapshot));
    }
    Ok(())
}

fn render_table(snapshot: &ClusterSnapshot) -> String {
    let mut out = String::with_capacity(2048);
    let header = &snapshot.header;
    let totals = snapshot.totals();
    let status = if snapshot.process_alive {
        "live"
    } else {
        "exited (post-mortem)"
    };
    let uptime_secs = totals.uptime_nanos as f64 / 1e9;

    let _ = writeln!(
        out,
        "phantasm pid={} status={} port={} cores={} uptime={uptime_secs:.3}s",
        header.pid, status, header.deployment.listen_port, header.deployment.cores,
    );
    let _ = writeln!(
        out,
        "config: max_connections={} output_high_watermark={}B vll_bucket_bits={} provided_buffers={}x{}B",
        header.deployment.max_connections,
        header.deployment.output_high_watermark_bytes,
        header.deployment.vll_bucket_bits,
        header.deployment.provided_buffers_per_core,
        header.deployment.provided_buffer_size_bytes,
    );
    let _ = writeln!(
        out,
        "totals: clients={} accepted={} keys={} blocked={} out_buf={}B commands={} rejected={} wrongtype={}",
        totals.connected_clients,
        totals.connections_accepted_total,
        totals.shard_keys,
        totals.blocked_clients,
        totals.output_buffer_bytes,
        totals.commands_processed_total(),
        totals.commands_rejected_total,
        totals.wrongtype_errors_total,
    );
    let _ = writeln!(
        out,
        "units : local_fast={} local_contended={} remote_single={} multi_shard={} pending={}",
        totals.units_local_fast_total,
        totals.units_local_contended_total,
        totals.units_remote_single_shard_total,
        totals.units_multi_shard_total,
        totals.pending_units,
    );
    let _ = writeln!(
        out,
        "vll   : in_flight={} queued={} granted={} admitted_queued={} anchored={} advanced={} realignments={} sweeps={} scanned={} sweep_granted={} budget_exhausted={} max_scan={}",
        totals.vll_in_flight,
        totals.vll_queued,
        totals.vll_admitted_granted_total,
        totals.vll_admitted_queued_total,
        totals.vll_anchored_total,
        totals.vll_advanced_total,
        totals.vll_realignments_total,
        totals.vll_sweeps_total,
        totals.vll_sweep_scanned_total,
        totals.vll_sweep_granted_total,
        totals.vll_sweep_budget_exhausted_total,
        totals.vll_sweep_max_scanned,
    );
    let _ = writeln!(
        out,
        "io    : mailbox_inbound_depth={} mailbox_segments={} buf_leased={} enobufs={} rounds={} busy_ms={:.3} max_round_us={:.1}",
        totals.mailbox_inbound_depth,
        totals.mailbox_outbound_segments,
        totals.provided_buffers_leased,
        totals.provided_buffers_enobufs_total,
        totals.event_loop_rounds_total,
        totals.event_loop_busy_nanos_total as f64 / 1e6,
        totals.event_loop_max_round_nanos as f64 / 1e3,
    );

    let mut has_commands = false;
    for (name, &count) in COMMAND_NAMES.iter().zip(&totals.commands_total) {
        if count > 0 {
            if !has_commands {
                let _ = write!(out, "cmds  :");
                has_commands = true;
            }
            let _ = write!(out, " {name}={count}");
        }
    }
    if has_commands {
        out.push('\n');
    }

    let _ = writeln!(
        out,
        "\n{:>4} {:>7} {:>8} {:>7} {:>7} {:>10} {:>8} {:>8} {:>9} {:>8} {:>7} {:>9} {:>10}",
        "core",
        "clients",
        "keys",
        "pending",
        "vll_q",
        "vll_anc",
        "mbox_in",
        "mbox_seg",
        "buf_lease",
        "enobufs",
        "rounds",
        "busy_ms",
        "max_us",
    );
    for (index, core) in snapshot.cores.iter().enumerate() {
        let _ = writeln!(
            out,
            "{:>4} {:>7} {:>8} {:>7} {:>7} {:>10} {:>8} {:>8} {:>9} {:>8} {:>7} {:>9.2} {:>10.1}{}",
            index,
            core.sample.connected_clients,
            core.sample.shard_keys,
            core.sample.pending_units,
            core.sample.vll_queued,
            core.sample.vll_anchored_total,
            core.sample.mailbox_inbound_depth,
            core.sample.mailbox_outbound_segments,
            core.sample.provided_buffers_leased,
            core.sample.provided_buffers_enobufs_total,
            core.sample.event_loop_rounds_total,
            core.sample.event_loop_busy_nanos_total as f64 / 1e6,
            core.sample.event_loop_max_round_nanos as f64 / 1e3,
            if core.interrupted { " !" } else { "" },
        );
    }
    out
}

fn render_json(snapshot: &ClusterSnapshot) -> String {
    let mut out = String::with_capacity(4096);
    let h = &snapshot.header;
    let t = snapshot.totals();
    let _ = write!(
        out,
        "{{\"header\":{{\"pid\":{},\"process_alive\":{},\"cores\":{},\"listen_port\":{},\"vll_bucket_bits\":{},\"provided_buffers_per_core\":{},\"provided_buffer_size_bytes\":{},\"max_connections\":{},\"output_high_watermark_bytes\":{},\"started_unix_nanos\":{}}},",
        h.pid,
        snapshot.process_alive,
        h.deployment.cores,
        h.deployment.listen_port,
        h.deployment.vll_bucket_bits,
        h.deployment.provided_buffers_per_core,
        h.deployment.provided_buffer_size_bytes,
        h.deployment.max_connections,
        h.deployment.output_high_watermark_bytes,
        h.started_unix_nanos,
    );
    let _ = write!(
        out,
        "\"totals\":{{\"uptime_nanos\":{},\"connected_clients\":{},\"connections_accepted_total\":{},\"output_buffer_bytes\":{},\"shard_keys\":{},\"blocked_clients\":{},\"units_local_fast_total\":{},\"units_local_contended_total\":{},\"units_remote_single_shard_total\":{},\"units_multi_shard_total\":{},\"pending_units\":{},\"vll_in_flight\":{},\"vll_queued\":{},\"vll_admitted_granted_total\":{},\"vll_admitted_queued_total\":{},\"vll_anchored_total\":{},\"vll_advanced_total\":{},\"vll_realignments_total\":{},\"vll_sweeps_total\":{},\"vll_sweep_scanned_total\":{},\"vll_sweep_granted_total\":{},\"vll_sweep_budget_exhausted_total\":{},\"vll_sweep_max_scanned\":{},\"mailbox_inbound_depth\":{},\"mailbox_outbound_segments\":{},\"provided_buffers_leased\":{},\"provided_buffers_enobufs_total\":{},\"event_loop_rounds_total\":{},\"event_loop_busy_nanos_total\":{},\"event_loop_max_round_nanos\":{},\"commands_rejected_total\":{},\"wrongtype_errors_total\":{},\"commands\":",
        t.uptime_nanos,
        t.connected_clients,
        t.connections_accepted_total,
        t.output_buffer_bytes,
        t.shard_keys,
        t.blocked_clients,
        t.units_local_fast_total,
        t.units_local_contended_total,
        t.units_remote_single_shard_total,
        t.units_multi_shard_total,
        t.pending_units,
        t.vll_in_flight,
        t.vll_queued,
        t.vll_admitted_granted_total,
        t.vll_admitted_queued_total,
        t.vll_anchored_total,
        t.vll_advanced_total,
        t.vll_realignments_total,
        t.vll_sweeps_total,
        t.vll_sweep_scanned_total,
        t.vll_sweep_granted_total,
        t.vll_sweep_budget_exhausted_total,
        t.vll_sweep_max_scanned,
        t.mailbox_inbound_depth,
        t.mailbox_outbound_segments,
        t.provided_buffers_leased,
        t.provided_buffers_enobufs_total,
        t.event_loop_rounds_total,
        t.event_loop_busy_nanos_total,
        t.event_loop_max_round_nanos,
        t.commands_rejected_total,
        t.wrongtype_errors_total,
    );
    write_commands_json(&mut out, &t.commands_total);
    out.push_str("},\"cores\":[");
    for (index, core) in snapshot.cores.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        write_core_json(&mut out, index, core);
    }
    out.push_str("]}");
    out
}

fn write_core_json(out: &mut String, core_id: usize, c: &CoreSnapshot) {
    let _ = write!(
        out,
        "{{\"core\":{},\"sequence\":{},\"interrupted\":{},\"updated_elapsed_nanos\":{},\"connected_clients\":{},\"connections_accepted_total\":{},\"output_buffer_bytes\":{},\"shard_keys\":{},\"blocked_clients\":{},\"units_local_fast_total\":{},\"units_local_contended_total\":{},\"units_remote_single_shard_total\":{},\"units_multi_shard_total\":{},\"pending_units\":{},\"vll_in_flight\":{},\"vll_queued\":{},\"vll_admitted_granted_total\":{},\"vll_admitted_queued_total\":{},\"vll_anchored_total\":{},\"vll_advanced_total\":{},\"vll_realignments_total\":{},\"vll_sweeps_total\":{},\"vll_sweep_scanned_total\":{},\"vll_sweep_granted_total\":{},\"vll_sweep_budget_exhausted_total\":{},\"vll_sweep_max_scanned\":{},\"mailbox_inbound_depth\":{},\"mailbox_outbound_segments\":{},\"provided_buffers_leased\":{},\"provided_buffers_enobufs_total\":{},\"event_loop_rounds_total\":{},\"event_loop_busy_nanos_total\":{},\"event_loop_max_round_nanos\":{},\"commands_rejected_total\":{},\"wrongtype_errors_total\":{},\"commands\":",
        core_id,
        c.sequence,
        c.interrupted,
        c.sample.updated_elapsed_nanos,
        c.sample.connected_clients,
        c.sample.connections_accepted_total,
        c.sample.output_buffer_bytes,
        c.sample.shard_keys,
        c.sample.blocked_clients,
        c.sample.units_local_fast_total,
        c.sample.units_local_contended_total,
        c.sample.units_remote_single_shard_total,
        c.sample.units_multi_shard_total,
        c.sample.pending_units,
        c.sample.vll_in_flight,
        c.sample.vll_queued,
        c.sample.vll_admitted_granted_total,
        c.sample.vll_admitted_queued_total,
        c.sample.vll_anchored_total,
        c.sample.vll_advanced_total,
        c.sample.vll_realignments_total,
        c.sample.vll_sweeps_total,
        c.sample.vll_sweep_scanned_total,
        c.sample.vll_sweep_granted_total,
        c.sample.vll_sweep_budget_exhausted_total,
        c.sample.vll_sweep_max_scanned,
        c.sample.mailbox_inbound_depth,
        c.sample.mailbox_outbound_segments,
        c.sample.provided_buffers_leased,
        c.sample.provided_buffers_enobufs_total,
        c.sample.event_loop_rounds_total,
        c.sample.event_loop_busy_nanos_total,
        c.sample.event_loop_max_round_nanos,
        c.sample.commands_rejected_total,
        c.sample.wrongtype_errors_total,
    );
    write_commands_json(out, &c.sample.commands_total);
    out.push('}');
}

fn write_commands_json(out: &mut String, counts: &[u64; COMMAND_NAMES.len()]) {
    out.push('{');
    for (index, (name, &count)) in COMMAND_NAMES.iter().zip(counts).enumerate() {
        if index > 0 {
            out.push(',');
        }
        let _ = write!(out, "\"{name}\":{count}");
    }
    out.push('}');
}
