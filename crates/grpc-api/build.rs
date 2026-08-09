use std::error::Error;

fn main() -> Result<(), Box<dyn Error>> {
    let proto_root = "../../proto";
    let catalog_proto = "../../proto/dataset_manager/v1/catalog.proto";

    let mut prost_config = tonic_prost_build::Config::new();
    prost_config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);

    tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
        .compile_with_config(prost_config, &[catalog_proto], &[proto_root])?;

    println!("cargo:rerun-if-changed={catalog_proto}");
    Ok(())
}
