use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/zerobus_service.proto");
    println!("cargo:rerun-if-changed=proto/otlp_trace.proto");

    let out_dir = PathBuf::from(std::env::var("OUT_DIR")?);
    let descriptor_path = out_dir.join("zerobus_descriptor.bin");

    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .file_descriptor_set_path(&descriptor_path)
        .compile_protos(
            &["proto/zerobus_service.proto", "proto/otlp_trace.proto"],
            &["proto"],
        )?;
    Ok(())
}
