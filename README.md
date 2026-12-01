# Wherobots Adapter for Harlequin

This repository provides the Harlequin adapter for WherobotsDB, using
the Wherobots Spatial SQL API and its
[wherobots-python-dbapi](https://github.com/wherobots/wherobots-python-dbapi) driver.

## Installation

```
$ pip install harlequin-wherobots
```

## Usage

Procure an API key from Wherobots, export it as `WHEROBOTS_API_KEY`,
and start Harlequin:

```
$ export WHEROBOTS_API_KEY=<key>
$ harlequin -a wherobots
```

Alternatively, you can use your session token by exporting
`WHEROBOTS_TOKEN` instead. If both are set, the token is used.

You can also keep the key in a
[Harlequin config file](https://harlequin.sh/docs/config-file) profile,
under the `api_key` (or `token`) key. Make sure that file is only
readable by you (`chmod 600`):

```toml
default_profile = "wherobots"

[profiles.wherobots]
adapter = "wherobots"
api_key = "<key>"
```

> [!WARNING]
> Avoid passing your key with `--api-key` (or your token with `--token`):
> other users of the same machine can read a running program's
> command-line arguments. The adapter prints a warning when you do. If
> a key has been passed on the command line of a shared machine, revoke
> it and create a new one. Prefer keys with a short expiration.

The Harlequin adapter for Wherobots will automatically start a Wherobots
SQL session with your organization's default runtime and region. This
needs `wherobots-python-dbapi` 0.28.0 or later, which requires Python
3.10 or later. Older driver versions fall back to Tiny in `aws-us-west-2`.
You can override the defaults with the `--runtime` and `--region` options,
respectively:

```
$ harlequin -a wherobots --runtime MEDIUM --region AWS_US_WEST_2
```

> [!NOTE]
> Community Edition users of Wherobots Cloud are restricted to the
> "Tiny" runtime size. See our [Pricing](https://www.wherobots.com/pricing)
> for more information.

## Advanced options

If your SQL session is already provisioned and running, you can force
the driver to directly connect to it via its WebSocket URL (without
protocol version):

```
$ harlequin -a wherobots --ws-url <session-url>
```

You can also specify the base hostname of the Wherobots stack to
interact with as the first positional parameter. By default, the driver
connects to `cloud.wherobots.com`, the official public Wherobots
service.

```
$ harlequin -a wherobots [host]
```
