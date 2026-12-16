//! Run when release notices are staged, including in a local packaging test.
#![cfg(bundled_notices)]

#[test]
fn installed_cli_prints_notices_with_credentials_configured() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_tensorlake"))
        .arg("--third-party-notices")
        .env("TENSORLAKE_API_KEY", "test")
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output.stderr);
    assert_eq!(
        output.stdout,
        include_bytes!("../notices/THIRD_PARTY_NOTICES.txt")
    );
}
