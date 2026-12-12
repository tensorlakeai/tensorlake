use std::ffi::OsString;
use std::path::Path;

use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    process::Command,
    time::{Duration, timeout},
};

const OLDER_IMAGE: &str =
    "this sandbox was created before SSH certificate support; create a new sandbox to use SSH";

struct Recorded {
    head: String,
    body: String,
}

/// The API key introspection response that precedes project-scoped requests.
fn introspection() -> (u16, Value) {
    (
        200,
        json!({"organizationId": "org-test", "projectId": "project-test"}),
    )
}

/// The sandbox read API response, with the host key the control plane verified.
fn sandbox_record() -> (u16, Value) {
    (
        200,
        json!({
            "sandbox_id": "sbx-1", "status": "running",
            "ssh_host_public_key": "ssh-ed25519 AAAAAPIHOSTKEY root@sandbox",
        }),
    )
}

/// A freshly booted sandbox: no host key until a setup reports one.
fn sandbox_record_without_key() -> (u16, Value) {
    (200, json!({"sandbox_id": "sbx-1", "status": "running"}))
}

/// The executor's answer to a finished on-demand setup.
fn setup_done() -> (u16, Value) {
    (200, json!({"auth": "certificate"}))
}

fn certificate() -> (u16, Value) {
    (
        200,
        json!({
            "certificate": "ssh-ed25519-cert-v01@openssh.com AAAACERT",
            "valid_before": 1_900_000_000u64,
            "key_id": "user=u prj=p",
        }),
    )
}

/// `tl sbx ssh-cert --identity <identity> sbx-1`.
fn ssh_cert_args(identity: &Path) -> Vec<OsString> {
    let mut args: Vec<OsString> = vec!["ssh-cert".into(), "--identity".into()];
    args.push(identity.into());
    args.push("sbx-1".into());
    args
}

/// Runs `tl sbx <args>` against a fixture that answers the API and the sandbox proxy with
/// `responses` in order, and returns the output and the requests it received.
async fn run_helper(
    home: &Path,
    args: Vec<OsString>,
    responses: Vec<(u16, Value)>,
) -> (std::process::Output, Vec<Recorded>) {
    timeout(Duration::from_secs(20), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut recorded = Vec::new();
            for (status, body) in responses {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut byte = [0];
                while !request.ends_with(b"\r\n\r\n") {
                    assert!(request.len() < 65536, "bounded request headers");
                    stream.read_exact(&mut byte).await.unwrap();
                    request.push(byte[0]);
                }
                let head = String::from_utf8(request).unwrap();
                let length = head
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().unwrap())
                    })
                    .unwrap_or(0);
                assert!(length < 65536, "bounded request body");
                let mut request_body = vec![0; length];
                stream.read_exact(&mut request_body).await.unwrap();
                recorded.push(Recorded {
                    head,
                    body: String::from_utf8(request_body).unwrap(),
                });
                let body = body.to_string();
                let response = format!(
                    "HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len(),
                );
                stream.write_all(response.as_bytes()).await.unwrap();
            }
            recorded
        });
        let url = format!("http://{address}");
        let output = Command::new(env!("CARGO_BIN_EXE_tl"))
            .args(["--api-url", &url, "--api-key", "test-key", "sbx"])
            .args(args)
            .current_dir(home)
            .env("HOME", home)
            .env("TENSORLAKE_SANDBOX_PROXY_URL", &url)
            .env_remove("TENSORLAKE_GIT_TOKEN")
            .env_remove("TENSORLAKE_CONTEXT")
            .env("NO_COLOR", "1")
            .stdin(std::process::Stdio::null())
            .kill_on_drop(true)
            .output()
            .await
            .unwrap();
        (output, server.await.unwrap())
    })
    .await
    .expect("CLI and fixture must finish within 20 seconds")
}

/// A fake key pair: the CLI reads only the public key.
fn write_identity(dir: &Path) -> std::path::PathBuf {
    let identity = dir.join("key");
    std::fs::write(&identity, "not a real private key").unwrap();
    std::fs::write(
        dir.join("key.pub"),
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAICD29lt5OZYTVXrSmdXtTtdLlP8lMza+VZmqZwGOeTRI user@laptop\n",
    )
    .unwrap();
    identity
}

fn known_hosts(home: &Path) -> std::path::PathBuf {
    home.join(".config/tensorlake/ssh/known_hosts")
}

#[tokio::test]
async fn ssh_cert_writes_the_certificate_and_replaces_the_host_key() {
    let home = tempfile::tempdir().unwrap();
    let identity = write_identity(home.path());
    std::fs::create_dir_all(known_hosts(home.path()).parent().unwrap()).unwrap();
    std::fs::write(
        known_hosts(home.path()),
        "sbx-1 ssh-ed25519 OLDKEY\nsbx-2 ssh-ed25519 KEEPKEY\n",
    )
    .unwrap();

    // A fresh sandbox: setup on demand, then poll the read API until the
    // reported host key arrives (here on the second read).
    let (output, requests) = run_helper(
        home.path(),
        ssh_cert_args(&identity),
        vec![
            introspection(),
            sandbox_record_without_key(),
            setup_done(),
            sandbox_record_without_key(),
            sandbox_record(),
            certificate(),
        ],
    )
    .await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert!(output.stdout.is_empty());

    assert_eq!(requests.len(), 6, "{stderr}");
    for read in [1, 3, 4] {
        assert!(
            requests[read].head.starts_with("GET /v1/namespaces/"),
            "{}",
            requests[read].head
        );
    }
    let setup = &requests[2];
    assert!(
        setup.head.starts_with("POST /api/v1/ssh/setup "),
        "{}",
        setup.head
    );
    assert!(
        setup
            .head
            .to_ascii_lowercase()
            .contains("host: sbx-1.local"),
        "{}",
        setup.head
    );
    assert_eq!(setup.body, "{}");
    let issue = &requests[5];
    assert!(
        issue.head.starts_with("POST /_tensorlake/ssh/certificate "),
        "{}",
        issue.head
    );
    assert!(
        issue
            .head
            .to_ascii_lowercase()
            .contains("authorization: bearer test-key"),
        "{}",
        issue.head
    );
    let body: Value = serde_json::from_str(&issue.body).unwrap();
    assert_eq!(
        body,
        json!({"public_key": "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAICD29lt5OZYTVXrSmdXtTtdLlP8lMza+VZmqZwGOeTRI"})
    );

    assert_eq!(
        std::fs::read_to_string(home.path().join("key-sbx-1-cert.pub")).unwrap(),
        "ssh-ed25519-cert-v01@openssh.com AAAACERT\n"
    );
    // The pin comes from the read API, never from sandbox-proxy.
    assert_eq!(
        std::fs::read_to_string(known_hosts(home.path())).unwrap(),
        "sbx-2 ssh-ed25519 KEEPKEY\nsbx-1 ssh-ed25519 AAAAAPIHOSTKEY\n"
    );
}

#[tokio::test]
async fn ssh_cert_stops_on_any_other_404_from_setup() {
    for answer in [
        json!({
            "error": "Sandbox 'sbx-1' not found or not running.",
            "code": "SANDBOX_NOT_FOUND",
        }),
        json!({"error": "not found", "code": "PATH_NOT_FOUND"}),
    ] {
        let home = tempfile::tempdir().unwrap();
        let identity = write_identity(home.path());
        let (output, requests) = run_helper(
            home.path(),
            ssh_cert_args(&identity),
            vec![introspection(), sandbox_record(), (404, answer.clone())],
        )
        .await;
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{stderr}");
        assert!(stderr.contains("HTTP 404"), "{stderr}");
        assert!(
            stderr.contains(answer["error"].as_str().unwrap()),
            "{stderr}"
        );
        // No other request, no certificate, no file.
        assert_eq!(requests.len(), 3, "{stderr}");
        assert!(!home.path().join("key-sbx-1-cert.pub").exists());
        assert!(!known_hosts(home.path()).exists());
    }
}

#[tokio::test]
async fn ssh_cert_stops_on_a_host_that_does_not_offer_ssh() {
    let home = tempfile::tempdir().unwrap();
    let identity = write_identity(home.path());
    let (output, requests) = run_helper(
        home.path(),
        ssh_cert_args(&identity),
        vec![
            introspection(),
            sandbox_record(),
            (
                404,
                json!({
                    "error": "This sandbox's host does not offer SSH.",
                    "code": "SSH_NOT_OFFERED",
                }),
            ),
        ],
    )
    .await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(stderr.contains("does not offer SSH"), "{stderr}");
    // No certificate, no file.
    assert_eq!(requests.len(), 3, "{stderr}");
    assert!(!home.path().join("key-sbx-1-cert.pub").exists());
    assert!(!known_hosts(home.path()).exists());
}

#[tokio::test]
async fn ssh_cert_names_the_older_image_for_a_daemon_without_certificates() {
    // A current executor whose sandbox runs a daemon without `ConfigureSsh`.
    let home = tempfile::tempdir().unwrap();
    let identity = write_identity(home.path());
    let (output, requests) = run_helper(
        home.path(),
        ssh_cert_args(&identity),
        vec![
            introspection(),
            sandbox_record(),
            (
                422,
                json!({"error": "old daemon", "code": "SSH_SETUP_UNSUPPORTED"}),
            ),
        ],
    )
    .await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(stderr.contains(OLDER_IMAGE), "{stderr}");
    assert_eq!(requests.len(), 3, "{stderr}");
}

#[tokio::test]
async fn ssh_cert_uses_a_lone_public_key_and_creates_no_key() {
    // The private key lives in an agent; only `work.pub` is on disk.
    let home = tempfile::tempdir().unwrap();
    let identity = home.path().join("work");
    std::fs::write(
        home.path().join("work.pub"),
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAICD29lt5OZYTVXrSmdXtTtdLlP8lMza+VZmqZwGOeTRI agent\n",
    )
    .unwrap();
    let (output, requests) = run_helper(
        home.path(),
        ssh_cert_args(&identity),
        vec![
            introspection(),
            sandbox_record(),
            setup_done(),
            sandbox_record(),
            (
                200,
                json!({"certificate": "ssh-ed25519-cert-v01@openssh.com AAAACERT"}),
            ),
        ],
    )
    .await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert_eq!(requests.len(), 5);
    assert!(!identity.exists());
    assert!(home.path().join("work-sbx-1-cert.pub").exists());
}

#[tokio::test]
async fn ssh_config_uses_the_canonical_id_and_starts_with_a_newline() {
    let home = tempfile::tempdir().unwrap();
    let args: Vec<OsString> = vec!["ssh-config".into(), "web".into()];
    let (output, _) = run_helper(
        home.path(),
        args.clone(),
        vec![
            introspection(),
            (200, json!({"sandbox_id": "sbx-1", "name": "web"})),
        ],
    )
    .await;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert!(stdout.starts_with("\nHost tl-web\n"), "{stdout}");
    assert!(stdout.contains("    HostKeyAlias sbx-1\n"), "{stdout}");

    let (output, _) = run_helper(
        home.path(),
        args,
        vec![introspection(), (200, json!({"name": "web"}))],
    )
    .await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(stderr.contains("has no sandbox id"), "{stderr}");
}

#[tokio::test]
async fn ssh_cert_and_ssh_config_refuse_a_public_key_identity() {
    let home = tempfile::tempdir().unwrap();
    let identity = write_identity(home.path());
    let public = home.path().join("key.pub");
    let (output, requests) = run_helper(
        home.path(),
        ssh_cert_args(&public),
        vec![introspection(), sandbox_record()],
    )
    .await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(stderr.contains("pass the private key path"), "{stderr}");
    assert_eq!(requests.len(), 2);
    assert!(identity.exists());

    let mut args: Vec<OsString> = vec!["ssh-config".into(), "sbx-1".into(), "--identity".into()];
    args.push(public.into());
    let (output, requests) = run_helper(home.path(), args, vec![introspection()]).await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(stderr.contains("pass the private key path"), "{stderr}");
    assert_eq!(requests.len(), 1);
}
