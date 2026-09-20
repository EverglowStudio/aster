fn main() {
    connectrpc_build::Config::new()
        .files(&["proto/control.proto", "proto/execution.proto"])
        .includes(&["proto"])
        .generate_json(true)
        .include_file("_connectrpc.rs")
        .compile()
        .expect("generate Aster Connect control service and client");
}
