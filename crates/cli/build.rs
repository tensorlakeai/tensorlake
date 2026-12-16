fn main() {
    // Watch the directory so source builds also detect the first staged file.
    println!("cargo:rerun-if-changed=notices");
    println!("cargo:rustc-check-cfg=cfg(bundled_notices)");
    if std::path::Path::new("notices/THIRD_PARTY_NOTICES.txt").is_file() {
        println!("cargo:rustc-cfg=bundled_notices");
    }
}
