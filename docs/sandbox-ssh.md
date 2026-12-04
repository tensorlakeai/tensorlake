# SSH into a sandbox with OpenSSH

`tl sbx ssh <id>` opens a terminal over the sandbox API. To use your own `ssh`,
`scp`, `rsync` or an editor's remote mode, print an OpenSSH config block:

```bash
tl sbx ssh-config <sandbox-id-or-name> >> ~/.ssh/config
ssh tl-<name-or-id>
```

Options:

- `--alias <name>` sets the `Host` name (default `tl-<name>`, or `tl-<id>` when
  the sandbox has no name).
- `--identity <path>` certifies another key. Pass the private key path,
  without `.pub`; when only `<path>.pub` is on disk (the private key is in an
  agent), `tl` uses it as it is. The default key is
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
   - calls `POST /api/v1/ssh/enable` in the sandbox, which starts sshd and
     returns the sandbox's host key;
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

## Older sandbox images

Certificate login needs a sandbox image whose daemon supports it. On an older
image, `tl sbx ssh-cert` stops with:

```
this sandbox runs an older image; use ssh.tensorlake.ai or restart the sandbox
```

## Register a key for ssh.tensorlake.ai

The `ssh.tensorlake.ai` gateway accepts the public keys registered to your
account. One command picks or creates a key and registers it:

```bash
tl sbx ssh keys setup
```

On a terminal, `tl` lists the public keys it finds (`~/.ssh/*.pub` and
`~/.config/tensorlake/ssh/id_ed25519.pub`) with their type, SHA256
fingerprint, comment and whether each is already registered, plus
"Generate a new ed25519 key". It registers only the key you choose. When the
new key's path already exists, `tl` asks for another path or for a yes to
replace the file.

Without a terminal (scripts, CI), choose with a flag:

- `--identity <path.pub>` registers an existing key. `tl` reads only the
  `.pub` file and accepts ssh-ed25519, ecdsa-sha2-nistp256/384/521 and
  ssh-rsa with at least 3072 bits. Private keys and certificates are refused.
- `--generate [--path <file>]` creates an ed25519 key, by default at
  `~/.config/tensorlake/ssh/id_ed25519`. The private key gets mode 0600 in a
  0700 directory. An existing file at the path stops the command; add
  `--force` to replace it.

`--name <label>` names the key (default `<host name>-<date>`).

Only `<type> <base64>` and the name are sent, over the API with your login.
`tl` prints the SHA256 fingerprint the server stored and fails if it differs
from the local key. A key whose fingerprint is already registered is reported
and left as it is.

`tl sbx ssh keys ls` lists your keys, and
`tl sbx ssh keys rm <id|name|SHA256:fingerprint>` removes one.
