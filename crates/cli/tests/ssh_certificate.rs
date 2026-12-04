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
    "this sandbox runs an older image; use ssh.tensorlake.ai or restart the sandbox";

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

    let (output, requests) = run_helper(
        home.path(),
        ssh_cert_args(&identity),
        vec![
            introspection(),
            (
                200,
                json!({
                    "auth": "certificate",
                    "host_public_key": "ssh-ed25519 AAAAHOSTKEY root@sandbox",
                }),
            ),
            (
                200,
                json!({
                    "certificate": "ssh-ed25519-cert-v01@openssh.com AAAACERT",
                    "valid_before": 1_900_000_000u64,
                    "key_id": "user=u prj=p",
                }),
            ),
        ],
    )
    .await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert!(output.stdout.is_empty());

    assert_eq!(requests.len(), 3, "{stderr}");
    let enable = &requests[1];
    assert!(
        enable.head.starts_with("POST /api/v1/ssh/enable "),
        "{}",
        enable.head
    );
    assert!(
        enable
            .head
            .to_ascii_lowercase()
            .contains("host: sbx-1.local"),
        "{}",
        enable.head
    );
    assert_eq!(enable.body, "{}");
    let issue = &requests[2];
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
    assert_eq!(
        std::fs::read_to_string(known_hosts(home.path())).unwrap(),
        "sbx-2 ssh-ed25519 KEEPKEY\nsbx-1 ssh-ed25519 AAAAHOSTKEY\n"
    );
}

#[tokio::test]
async fn ssh_cert_names_the_older_image_for_a_daemon_without_certificates() {
    for enable in [
        (422, json!({"error": "missing field `proxy_pubkey`"})),
        (
            200,
            json!({"auth": "authorized_key", "host_public_key": "ssh-ed25519 AAAAHOSTKEY"}),
        ),
    ] {
        let home = tempfile::tempdir().unwrap();
        let identity = write_identity(home.path());
        let (output, requests) = run_helper(
            home.path(),
            ssh_cert_args(&identity),
            vec![introspection(), enable],
        )
        .await;
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{stderr}");
        assert!(stderr.contains(OLDER_IMAGE), "{stderr}");
        // No certificate is requested and no file is written.
        assert_eq!(requests.len(), 2, "{stderr}");
        assert!(!home.path().join("key-sbx-1-cert.pub").exists());
        assert!(!known_hosts(home.path()).exists());
    }
}

const FINGERPRINT: &str = "SHA256:IC9vT/YiPWEydKGQcuQoeCzaCXQWFAJBh307CT28RS4";

fn setup_args(identity: &Path) -> Vec<OsString> {
    let mut args: Vec<OsString> = vec!["ssh".into(), "keys".into(), "setup".into()];
    args.extend(["--name".into(), "laptop".into(), "--identity".into()]);
    args.push(identity.into());
    args
}

fn stored_key(fingerprint: &str) -> Value {
    json!({
        "id": "ssh_key_1", "name": "laptop", "keyType": "ssh-ed25519",
        "fingerprint": fingerprint, "createdAt": "2026-12-04T00:00:00Z", "lastUsedAt": null,
    })
}

#[tokio::test]
async fn ssh_keys_setup_registers_only_the_public_key() {
    let home = tempfile::tempdir().unwrap();
    let identity = write_identity(home.path());
    let (output, requests) = run_helper(
        home.path(),
        setup_args(&identity),
        vec![(200, json!({"items": []})), (201, stored_key(FINGERPRINT))],
    )
    .await;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}\n{stderr}");
    assert!(stdout.contains(FINGERPRINT), "{stdout}");
    assert_eq!(requests.len(), 2);
    assert!(
        requests[0]
            .head
            .starts_with("GET /platform/v1/users/me/ssh-keys ")
    );
    assert!(
        requests[1]
            .head
            .starts_with("POST /platform/v1/users/me/ssh-keys ")
    );
    let body: Value = serde_json::from_str(&requests[1].body).unwrap();
    assert_eq!(
        body,
        json!({
            "name": "laptop",
            "publicKey": "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAICD29lt5OZYTVXrSmdXtTtdLlP8lMza+VZmqZwGOeTRI",
        })
    );
}

#[tokio::test]
async fn ssh_keys_setup_skips_a_registered_fingerprint() {
    let home = tempfile::tempdir().unwrap();
    let identity = write_identity(home.path());
    let (output, requests) = run_helper(
        home.path(),
        setup_args(&identity),
        vec![(200, json!({"items": [stored_key(FINGERPRINT)]}))],
    )
    .await;
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{stdout}");
    assert!(
        stdout.contains("already registered as ssh_key_1"),
        "{stdout}"
    );
    assert_eq!(requests.len(), 1);
}

#[tokio::test]
async fn ssh_keys_setup_fails_when_the_stored_fingerprint_differs() {
    let home = tempfile::tempdir().unwrap();
    let identity = write_identity(home.path());
    let (output, _) = run_helper(
        home.path(),
        setup_args(&identity),
        vec![
            (200, json!({"items": []})),
            (201, stored_key("SHA256:somethingelse")),
        ],
    )
    .await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(stderr.contains("SHA256:somethingelse"), "{stderr}");
    assert!(stderr.contains(FINGERPRINT), "{stderr}");
}

#[tokio::test]
async fn ssh_keys_setup_refuses_a_private_key_before_any_request() {
    let home = tempfile::tempdir().unwrap();
    let identity = home.path().join("key");
    std::fs::write(
        home.path().join("key.pub"),
        format!(
            "-----BEGIN OPENSSH {k}-----\nAAAA\n-----END OPENSSH {k}-----\n",
            k = "PRIVATE KEY"
        ),
    )
    .unwrap();
    let (output, requests) = run_helper(home.path(), setup_args(&identity), vec![]).await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(stderr.contains("private key"), "{stderr}");
    assert!(requests.is_empty());
}

#[tokio::test]
async fn ssh_keys_setup_without_a_terminal_requires_a_key_choice() {
    let home = tempfile::tempdir().unwrap();
    let args: Vec<OsString> = vec!["ssh".into(), "keys".into(), "setup".into()];
    let (output, requests) = run_helper(home.path(), args, vec![]).await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(stderr.contains("--identity <path.pub>"), "{stderr}");
    assert!(stderr.contains("--generate [--path <file>]"), "{stderr}");
    assert!(requests.is_empty());
    assert!(
        !home
            .path()
            .join(".config/tensorlake/ssh/id_ed25519")
            .exists()
    );
}

#[tokio::test]
async fn ssh_keys_setup_generate_keeps_an_existing_file_without_force() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("mykey");
    std::fs::write(&path, "keep").unwrap();
    let mut args: Vec<OsString> = vec!["ssh".into(), "keys".into(), "setup".into()];
    args.extend(["--generate".into(), "--path".into()]);
    args.push(path.clone().into());
    let (output, requests) = run_helper(home.path(), args, vec![]).await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(stderr.contains("pass --force"), "{stderr}");
    assert!(requests.is_empty());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "keep");
}

#[tokio::test]
async fn ssh_keys_setup_force_requires_generate() {
    let home = tempfile::tempdir().unwrap();
    let identity = write_identity(home.path());
    let mut args = setup_args(&identity);
    args.push("--force".into());
    let (output, requests) = run_helper(home.path(), args, vec![]).await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(stderr.contains("--force"), "{stderr}");
    assert!(requests.is_empty());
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
            (
                200,
                json!({"auth": "certificate", "host_public_key": "ssh-ed25519 AAAAHOSTKEY"}),
            ),
            (
                200,
                json!({"certificate": "ssh-ed25519-cert-v01@openssh.com AAAACERT"}),
            ),
        ],
    )
    .await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert_eq!(requests.len(), 3);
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
    let (output, requests) =
        run_helper(home.path(), ssh_cert_args(&public), vec![introspection()]).await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(stderr.contains("pass the private key path"), "{stderr}");
    assert_eq!(requests.len(), 1);
    assert!(identity.exists());

    let mut args: Vec<OsString> = vec!["ssh-config".into(), "sbx-1".into(), "--identity".into()];
    args.push(public.into());
    let (output, requests) = run_helper(home.path(), args, vec![introspection()]).await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(stderr.contains("pass the private key path"), "{stderr}");
    assert_eq!(requests.len(), 1);
}
