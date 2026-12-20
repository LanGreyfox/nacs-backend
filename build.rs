use std::path::Path;

fn main() {
    println!("cargo:rerun-if-changed=web");
    assert!(
        Path::new("web/index.html").is_file(),
        "web/index.html is required to build the embedded web UI"
    );
}
