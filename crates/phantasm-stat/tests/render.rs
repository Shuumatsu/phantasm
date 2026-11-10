use std::process::Command;

use phantasm_cores::CoreId;
use phantasm_metrics::{COMMAND_COUNT, COMMAND_NAMES, CoreSample, Deployment, StagedMetrics};

#[test]
fn table_and_json_render_a_published_segment() {
    let path =
        std::env::temp_dir().join(format!("phantasm-stat-render-{}.shm", std::process::id()));
    let deployment = Deployment {
        cores: 1,
        listen_port: 6380,
        provided_buffers_per_core: 1024,
        provided_buffer_size_bytes: 4096,
        vll_bucket_bits: 0,
        max_connections: 65_536,
        output_high_watermark_bytes: 256 * 1024 * 1024,
    };
    let metrics = StagedMetrics::stage(&deployment, Some(&path))
        .expect("暂存指标段")
        .publish()
        .expect("发布指标段");
    let mut commands_total = [0; COMMAND_COUNT];
    let set = COMMAND_NAMES
        .iter()
        .position(|name| *name == "set")
        .expect("命令表里有 set");
    commands_total[set] = 1;
    metrics.publish_core(
        CoreId::new(0),
        &CoreSample {
            shard_keys: 1,
            wrongtype_errors_total: 1,
            commands_total,
            ..CoreSample::default()
        },
    );

    let bin = env!("CARGO_BIN_EXE_phantasm-stat");
    let table = Command::new(bin)
        .arg(&path)
        .output()
        .expect("执行 phantasm-stat");
    assert!(
        table.status.success(),
        "{}",
        String::from_utf8_lossy(&table.stderr)
    );
    let table_stdout = String::from_utf8_lossy(&table.stdout);
    assert!(table_stdout.contains("status=live"), "{table_stdout}");
    assert!(table_stdout.contains("port=6380"), "{table_stdout}");
    assert!(table_stdout.contains("set=1"), "{table_stdout}");

    let json = Command::new(bin)
        .arg("--json")
        .arg(&path)
        .output()
        .expect("执行 phantasm-stat --json");
    assert!(
        json.status.success(),
        "{}",
        String::from_utf8_lossy(&json.stderr)
    );
    let json_stdout = String::from_utf8_lossy(&json.stdout);
    assert!(json_stdout.contains("\"shard_keys\":1"), "{json_stdout}");
    assert!(
        json_stdout.contains("\"wrongtype_errors_total\":1"),
        "{json_stdout}"
    );
    assert!(
        json_stdout.contains("\"listen_port\":6380"),
        "{json_stdout}"
    );

    drop(metrics);
    let _ = std::fs::remove_file(&path);
}
