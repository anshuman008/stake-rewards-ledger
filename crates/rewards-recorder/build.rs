use std::{env, error::Error, path::PathBuf, process::Command};

fn main() -> Result<(), Box<dyn Error>> {
    let compiler = match env::var_os("PROTOC") {
        Some(path) => PathBuf::from(path),
        None => protoc_bin_vendored::protoc_bin_path()?,
    };
    let schema = PathBuf::from(env::var_os("OUT_DIR").ok_or("missing build output directory")?)
        .join("schema.bin");
    let status = Command::new(compiler)
        .args(["--include_imports", "--proto_path=proto", "-I"])
        .arg(protoc_bin_vendored::include_path()?)
        .arg(format!("--descriptor_set_out={}", schema.display()))
        .arg("proto/geyser.proto")
        .status()?;
    if !status.success() {
        return Err("could not compile the Yellowstone descriptor".into());
    }
    println!("cargo:rerun-if-changed=proto/geyser.proto");
    println!("cargo:rerun-if-changed=proto/solana-storage.proto");
    println!("cargo:rerun-if-env-changed=PROTOC");
    Ok(())
}
