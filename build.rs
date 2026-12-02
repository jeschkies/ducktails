//! Generates the gRPC client code for Loki's scheduler protocol.
//!
//! Client only: a querier dials out to the scheduler and to frontends, and
//! serves no gRPC of its own.
//!
//! `protox` compiles the `.proto` files in process, so building ducktails needs
//! a Rust toolchain and nothing else — no `protoc` on the machine, in CI, or in
//! the container image, and no vendored binary in the dependency tree either.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    const PROTOS: [&str; 4] = [
        "proto/scheduler.proto",
        "proto/frontend.proto",
        "proto/httpgrpc.proto",
        "proto/indexgateway.proto",
    ];

    let descriptors = protox::compile(PROTOS, ["proto"])?;
    tonic_prost_build::configure()
        .build_server(false)
        .compile_fds(descriptors)?;

    for proto in PROTOS {
        println!("cargo:rerun-if-changed={proto}");
    }
    Ok(())
}
