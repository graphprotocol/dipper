# Dipper Admin CLI

## Authentication

### Introduction

The Dipper Admin CLI supports multiple authentication mechanisms to securely manage your configuration and secrets. 

> [!IMPORTANT]
> Before using any authentication mechanism, ensure you understand and follow these security best practices.
>
> #### Security Best Practices
>
> 1. **Access Control**
>    - Store signing keys in dedicated 1Password vaults
>    - Use environment-specific vaults (development, staging, production)
>    - Regularly audit vault access permissions
>    - Implement the principle of least privilege for key access
>    - Use a different signing key for each dipper. A request is signed for the chain a dipper serves, so 2 dippers on the same chain that allow the same key would each accept a request sent to the other
>
> 2. **Secret Management**
>    - Never commit actual signing keys to version control
>    - Use descriptive item names in 1Password
>    - Regularly rotate signing keys
>    - Keep the 1Password CLI authenticated
>    - Avoid storing secrets in plain text files
>    - Use secure secret rotation procedures
>
> 3. **Configuration**
>    - Use template `.env` files with 1Password references
>    - Document the required 1Password items and fields
>    - Maintain separate configurations for different environments
>    - Keep configuration templates in version control
>    - Document security requirements and procedures

### Authentication Mechanisms

The CLI provides multiple ways to handle authentication and configuration, each with its own use cases and security considerations.

#### Environment Variables

All environment variables used by the CLI are prefixed with `DIPS_`. The main configuration-related environment variables are:

- `DIPS_SERVER_URL`: The URL of the DIPs gateway server
- `DIPS_SIGNING_KEY`: The secret key used to sign requests (in hex format)
- `DIPS_IPFS_URL`: The IPFS API that subgraph manifests are read from (defaults to `https://ipfs.thegraph.com`)
- `DIPS_PROTOCOL_CHAIN_ID`: The chain the DIPs contracts are on (42161 for Arbitrum One, 421614 for Arbitrum Sepolia). `indexings set-target-candidates` needs it, or `--protocol-chain-id`, because each request is signed for the dipper on that chain

A dipper answers 403 to a request signed for another chain, and 401 to one signed more than 5 minutes before its own clock or more than 30 seconds ahead of it, so keep the clock of the machine running the CLI in sync. It answers 409 to a request signed no later than one it already accepted for the same deployment and chain, which is what a second request in the same second gets: send it again.

A command-line flag takes precedence over the matching environment variable. Environment variables can be used to avoid repeating common configuration:

```bash
# Set the server URL in the environment
export DIPS_SERVER_URL=https://admin.dips.example.com

# Run a command without specifying the server URL
dipper-cli init keygen --output .env.unencrypted
```

On Kubernetes, dipper's network policy (`k8s/network-policy.yaml`) refuses connections from other pods, so an ingress or load balancer in front of the admin port cannot reach it. Forward the port to your machine instead and point the CLI at it:

```bash
kubectl -n <namespace> port-forward deploy/dipper 8545:8545
export DIPS_SERVER_URL=http://localhost:8545
```

#### .env File

You can use a `.env` file to store the configuration of the `indexings` and `agreements` commands. They look for a `.env` file in the current directory only, never in the directories above it, and also take a custom path with the `--env-file` flag. A file named that way is read instead of the one in the current directory, so a setting it leaves out, such as a private `DIPS_IPFS_URL` kept only in the other file, falls back to your shell or to the default, not to that file:

```bash
dipper-cli indexings --env-file /path/to/.env <subcommand>
```

Each line of the file is `KEY=value`, optionally with `export` in front, and the value can be bare or in single or double quotes. Blank lines and lines starting with `#` are skipped. Values are used as written, and nothing in them is filled in from your shell or from earlier lines. A `$` or a backslash outside single quotes is refused, as is a quote mark inside a bare value, so put such a value in single quotes.

Don't keep your only copy of a signing key in a `.env` at the root of this repository. Older branches and tags track a file of that name, so switching to one replaces yours without asking, and switching back deletes it.

Each setting comes from the first of these that sets it: a command-line flag, a variable already set in your shell, then the file. The CLI prints a warning, naming the setting but never its value, whenever a flag or a shell variable overrides a setting in the file, whether you named it with `--env-file` or the CLI found it in the current directory. It also warns when the server URL and the signing key come from different places, naming both, so a variable left exported in your shell cannot quietly send a command to a different server. A flag or variable that repeats the file's value, even written differently, such as a URL without its trailing slash, raises no warning.

Only `DIPS_` settings are read from a file. Other variables in it are not passed on, so a proxy setting such as `HTTPS_PROXY`, which the manifest and networks registry downloads in `set-target-candidates` follow, has to be exported in your shell. The `init keygen` and `init placeholder` commands read no file at all: they take the server URL from `--server-url` or from `DIPS_SERVER_URL` in your shell.

#### CLI Flags

The `indexings` and `agreements` commands take these flags, before or after their subcommand; `init keygen` and `init placeholder` take only `--server-url`:

- `--server-url <URL>`: Specify the DIPs gateway server URL
- `--env-file <FILE>`: Specify a custom `.env` file path
- `--key-file <FILE>`: Read the signing key, in hex, from a file that holds nothing else (`indexings` only)

No flag takes the key itself, because every user on the machine can list a running command's arguments. Only `indexings set-target-candidates` signs its request, so the other commands need no key.

### 1Password Integration

The CLI supports integration with 1Password for secure secret management. There are two main approaches to provide credentials using 1Password:

#### Using `op read` with Environment Variables or Files

You can use the 1Password CLI (`op`) to read the key into an environment variable, or hand it to the CLI as a file that is never written to disk:

```bash
# Using environment variables
export DIPS_SIGNING_KEY=$(op read "op://mainnet/dips/signing-key-1")
dipper-cli <command>

# Using a file
dipper-cli indexings --key-file <(op read "op://mainnet/dips/signing-key-1") <subcommand>
```

This approach is useful for:
- One-off commands
- CI/CD pipelines
- Scripts where you need direct access to the secret value

#### Using `op inject` with Template Files

For more complex configurations, you can use 1Password's environment variable injection feature:

1. Create a template `.env.template` file with 1Password references:
```bash
# .env.template
DIPS_SERVER_URL=https://admin.dips.example.com
DIPS_SIGNING_KEY={{ op://mainnet/dips/signing-key-1 }}
```

2. Use `op inject` to write a copy of the template with the secrets filled in, then point the CLI at that copy:
```bash
op inject --in-file .env.template --out-file .env.injected
dipper-cli indexings --env-file .env.injected <subcommand>
```

3. The injected file holds the signing key in plain text, so delete it once you are done:
```bash
rm .env.injected
```

As with any `--env-file` file, a variable already set in your shell beats the one in `.env.injected`, and the CLI warns when it does; a `.env` file in the current directory is not read at all.

This approach is beneficial when:
- Managing multiple secrets
- Working with configuration files
- Sharing configuration templates without exposing secrets

## Initialization

The `init` command helps you bootstrap your DIPs Admin CLI configuration. It provides two subcommands for different use cases:

### Generating Keys

The `init keygen` command generates a new key pair for signing requests:

```bash
# Generate a new key pair and display it
dipper-cli init keygen 

# Generate a new key pair and save it to a .env file
dipper-cli init keygen --server-url https://admin.dips.example.com --output .env.unencrypted
```

This command will:
1. Generate a new random key pair
2. Display the public and private keys
3. Optionally save the configuration to a file if `--output` is specified

> [!IMPORTANT]
> When saving to a file, the command will display a security warning about storing private keys in environment files. 
> Consider using a secure credential manager instead.
> On Linux and macOS the file is left readable and writable by your user only. If it replaces a file that others could read, a process that already had that file open can still read the new key, so write to a new file where that matters.

### Creating 1Password Templates

The `init placeholder` command helps you set up configuration with 1Password integration:

```bash
# Create a template .env.template file with 1Password references
dipper-cli init placeholder op://mainnet/dips/signing-key-1 --server-url https://admin.dips.example.com --output .env.template
```

This command will:
1. Create a template configuration file with 1Password references
2. Show instructions for using `op inject` to fill in the secret
3. Save the template to the specified output file (defaults to `.env.template`)

The generated template will contain the 1Password reference wrapped in double curly braces, which is the format required by `op inject`:

```bash
# .env.template
DIPS_SERVER_URL=https://admin.dips.example.com
DIPS_SIGNING_KEY={{ op://mainnet/dips/signing-key-1 }}
```

To use the generated template, inject the secrets into a copy, run the command with it, then delete the copy, which holds the signing key in plain text:
```bash
op inject --in-file .env.template --out-file .env.injected
dipper-cli indexings --env-file .env.injected <subcommand>
rm .env.injected
```

## Listing indexing requests

`indexings list` prints the indexing requests dipper holds as 1 JSON array, oldest first. Dipper hands them over a page at a time and the CLI follows the pages for you, printing each as it arrives, so the list can be piped to `jq` however long it is.

```bash
# Every request
dipper-cli indexings list

# Only the requests that are still open, or only the cancelled ones
dipper-cli indexings list --status open
dipper-cli indexings list --status canceled

# The 50 oldest requests
dipper-cli indexings list --limit 50
```

The CLI and dipper must be from the same release for this command: a CLI from before paging fails to read the reply of a dipper that pages, and says so, instead of showing a partial list.

## Development

This section provides information for developers who want to contribute to the Dipper CLI module.

### Building the CLI

To build the Dipper CLI, use the following Cargo commands:

```bash
# Build the CLI in debug mode
cargo build --bin dipper-cli

# Build the CLI in release mode (optimized)
cargo build --bin dipper-cli --release
```

The compiled binary will be available in:
- Debug build: `target/debug/dipper-cli`
- Release build: `target/release/dipper-cli`

### Running the CLI

You can build and run the CLI directly using Cargo:

```bash
# Run a specific command
cargo run --bin dipper-cli <command> [options]

# Examples:
cargo run --bin dipper-cli init keygen --server-url https://admin.dips.example.com
cargo run --bin dipper-cli indexings --env-file .env list
```

### Debugging the CLI

To enable debug logging, set the `RUST_LOG` environment variable. 

```bash
# Enable debug logging 
export RUST_LOG=debug

# Enable trace logging for maximum verbosity
export RUST_LOG=trace
```

The Dipper CLI uses the following module names for more specific logging:

```bash
# Enable debug logging for all Dipper CLI modules
export RUST_LOG=dipper_cli=debug

# Enable debug logging for specific modules
export RUST_LOG=dipper_cli::cmd=debug,dipper_cli::config=debug
```

You can combine this with running the CLI:

```bash
RUST_LOG=debug cargo run --bin dipper-cli <command>
```

For more detailed debugging with backtraces:

```bash
RUST_LOG=debug RUST_BACKTRACE=1 cargo run --bin dipper-cli <command>
```
