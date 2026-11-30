use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=bridge/stream_box.cpp");
    println!("cargo:rerun-if-changed=bridge/stream_box.h");
    println!("cargo:rerun-if-env-changed=SHAREDBOX_INCLUDE");
    println!("cargo:rerun-if-env-changed=PYO3_PYTHON");
    if std::env::var_os("CARGO_FEATURE_STREAMBOX").is_none() {
        return;
    }
    let include = std::env::var("SHAREDBOX_INCLUDE").unwrap_or_else(|_| {
        let python = std::env::var("PYO3_PYTHON").unwrap_or_else(|_| "python".into());
        let out = Command::new(python)
            .args(["-c", "import sharedbox; print(sharedbox.get_include())"])
            .output()
            .expect("Cannot query SharedBox include path");
        assert!(
            out.status.success(),
            "streambox requires SharedBox 0.12 headers or SHAREDBOX_INCLUDE"
        );
        String::from_utf8(out.stdout).unwrap().trim().to_owned()
    });
    cc::Build::new()
        .cpp(true)
        .std("c++20")
        .include(include)
        .file("bridge/stream_box.cpp")
        .compile("stream_box");
}
