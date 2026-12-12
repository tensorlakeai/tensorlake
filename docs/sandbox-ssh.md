# SSH into a sandbox with OpenSSH

`tl sbx ssh <id>` opens a terminal over the sandbox API. To use your own `ssh`,
`scp`, `rsync` or an editor's remote mode, print an OpenSSH config block:

```bash
tl sbx ssh-config <sandbox-id-or-name> >> ~/.ssh/config
ssh tl-<name-or-id>
```

`tl sbx describe <id>` prints the same block. `tl` certifies whichever key you
use, with your Tensorlake login.

Options:

- `--alias <name>` sets the `Host` name (default `tl-<name>`, or `tl-<id>` when
  the sandbox has no name).
- `--identity <path>` certifies another key. Pass the private key path,
  without `.pub`; when only `<path>.pub` is on disk (the private key is in an
  agent), `tl` uses it as it is. `tl` reads only the `.pub` file and accepts
  ssh-ed25519, ecdsa-sha2-nistp256/384/521 and ssh-rsa with at least 3072
  bits. The default key is
  `~/.config/tensorlake/ssh/id_ed25519`; `tl` creates it with `ssh-keygen` on
  first use, with mode 0600, and says so on stderr.

The block looks like this:

```
Host tl-web
    User tl-user
    ProxyCommand '/usr/local/bin/tl' sbx ssh-proxy <id>
    CertificateFile "/home/me/.config/tensorlake/ssh/id_ed25519-<id>-cert.pub"
    IdentityFile "/home/me/.config/tensorlake/ssh/id_ed25519"
    IdentitiesOnly yes
    UserKnownHostsFile "/home/me/.config/tensorlake/ssh/known_hosts"
    HostKeyAlias <id>
    StrictHostKeyChecking yes
    ServerAliveInterval 30
    ServerAliveCountMax 3
Match host tl-web exec "'/usr/local/bin/tl' sbx ssh-cert <id>"
```

`tl` writes absolute paths and its own program path, written as the PATH entry
when the `tl` on PATH is the same file (so a package upgrade keeps it working),
plus `--api-url`, `--context`, `--organization`, `--project` and
`--namespace` when the command ran with them. The block starts with an empty
line, so `>>` works on a config file without a final newline.

## How a connection works

1. ssh reads `CertificateFile` before it starts `ProxyCommand`, so the
   `Match ... exec` line runs `tl sbx ssh-cert <id>` first. It:
   - calls `POST /api/v1/ssh/setup` through the sandbox proxy. The sandbox's
     host starts sshd in the sandbox with the sandbox's own identity and
     reports the sandbox's SSH host key to the Tensorlake API. A refused
     setup stops here with the host's reason;
   - reads that host key (`ssh_host_public_key`) from the Tensorlake API,
     waiting up to 10 seconds for it. Host keys reported through the sandbox
     proxy are ignored. Without one it stops with "this sandbox has no
     verified SSH host key yet; it runs on a host without its own identity or
     an older image";
   - asks the sandbox proxy for a user certificate for the public key
     (`POST /_tensorlake/ssh/certificate`). The certificate names the sandbox
     and is valid for 120 seconds;
   - writes the certificate to `<key>-<id>-cert.pub`, and writes the host key
     to the managed known_hosts file under the sandbox id, replacing an older
     entry for the same id.
2. ssh runs `tl sbx ssh-proxy <id>`, which relays stdin and stdout over one
   tunnel to the sandbox's port 22.
3. ssh logs in as `tl-user` with the certificate and checks the host key
   against the entry `ssh-cert` wrote.

Each sandbox has its own certificate file, so parallel connections to
different sandboxes work with one key.

Both hidden commands use your saved `tl` login and stop with an error when it
is missing. Run `tl login` first if `ssh` reports that you are not logged in.

## Sandboxes created before certificate support

Certificate login needs a sandbox daemon that supports it. Suspending and
resuming a sandbox keeps its daemon, so on a sandbox created before that
support `tl sbx ssh-cert` stops with:

```
this sandbox was created before SSH certificate support; create a new sandbox to use SSH
```
