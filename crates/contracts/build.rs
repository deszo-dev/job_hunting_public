use std::{env, error::Error, path::PathBuf, process::Command};

fn main() -> Result<(), Box<dyn Error>> {
    println!("cargo:rerun-if-changed=../../contracts");
    println!("cargo:rerun-if-changed=../../buf.yaml");
    println!("cargo:rerun-if-changed=../../pnpm-lock.yaml");
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let descriptor = PathBuf::from(env::var("OUT_DIR")?).join("contracts.bin");
    let buf = root.join(if cfg!(windows) {
        "node_modules/.bin/buf.cmd"
    } else {
        "node_modules/.bin/buf"
    });
    let status = Command::new(buf)
        .current_dir(root)
        .args(["build", "--as-file-descriptor-set", "-o"])
        .arg(&descriptor)
        .status()?;
    if !status.success() {
        return Err("buf build failed".into());
    }
    prost_build::Config::new()
        .boxed(".operations.v1.InterruptOperationResponse.result.operation")
        .boxed(".telegram.v1.PreventExecutionResponse.result.finished")
        .file_descriptor_set_path(descriptor)
        .skip_protoc_run()
        .include_file("messages.rs")
        .compile_protos(&[] as &[&str], &[] as &[&str])?;
    Ok(())
}
