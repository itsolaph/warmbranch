fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proto_root = "../../proto";
    println!("cargo::rerun-if-changed={proto_root}");

    let files = protox::compile(
        [
            "virtax/not_given.proto",
            "virtax/machine/machine.proto",
            "virtax/machine/model.proto",
            "virtax/cluster/access.proto",
            "virtax/cluster/changes.proto",
            "virtax/cluster/cluster.proto",
            "virtax/cluster/hosted.proto",
            "virtax/cluster/ingress.proto",
            "virtax/cluster/nodes.proto",
            "virtax/cluster/replica.proto",
            "virtax/cluster/services.proto",
            "virtax/cluster/storage.proto",
            "virtax/control/cluster.proto",
            "virtax/control/disk.proto",
            "virtax/control/fs.proto",
            "virtax/control/guest_service.proto",
            "virtax/control/host_service.proto",
            "virtax/control/inside.proto",
            "virtax/control/machine.proto",
            "virtax/control/network.proto",
            "virtax/control/point.proto",
            "virtax/control/secret.proto",
            "virtax/files/files.proto",
            "virtax/init/guest.proto",
            "virtax/init/init.proto",
            "virtax/init/root.proto",
            "warmbranch/v1/agent.proto",
        ],
        [proto_root],
    )?;

    tonic_prost_build::configure()
        .generate_default_stubs(true)
        .boxed(".virtax.machine.Start.from.oci")
        .type_attribute(
            ".virtax.control.cluster.NodeAnswer.node",
            "#[allow(clippy::large_enum_variant)]",
        )
        .compile_fds(files)?;

    Ok(())
}
