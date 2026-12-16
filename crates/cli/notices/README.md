The release job generates THIRD_PARTY_NOTICES.txt here before compiling
the CLI. The executable embeds it so that a binary-only installation still
supports 'tl --third-party-notices'. The same text ships in the archive.
Regenerate the file before switching targets or features.
