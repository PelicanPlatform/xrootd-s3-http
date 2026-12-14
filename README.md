# Pelican filesystem plugins for XRootD
This repository contains various plugins for [XRootD](https://github.com/xrootd/xrootd)'s "Open Storage System" (OSS) layer,
which affects how XRootD serves objects from storage.

The plugins in the repository include:
- `XrdOssHttp`: Exposes a backend HTTP(S) server as a backend storage.
- `XrdOssS3`: Exposes a backend S3-compatible interface as a backend storage.
- `XrdOssFilter`: A "stacking" plugin (meant to be loaded on top of another OSS plugin)
  that exports only files/directories matching a given list of Unix globs.
- `XrdOssPosc`: A "stacking" plugin that causes in-progress files being written from being
  visible to the filesystem and to be deleted if not successfully closed.  Here, "POSC"
  stands for "Persist on Successful Close" and is similar in spirit to the POSC functionality
  in the core XRootD (with the addition of making in-progress files not-visible in the namespace).
- `XrdN2NPrefix`: A Name2Name (N2N) plugin that performs path prefix substitution,
  allowing logical paths to be mapped to different physical paths on disk.
- `XrdOssDeadlock`: A "stacking" plugin that monitors all OSS operations for deadlocks,
  killing the process if any operation exceeds a configurable timeout threshold.
- `XrdAccDeadlock`: An authorization plugin wrapper that monitors all authorization
  operations for deadlocks.
- `XrdAccHttpCallout`: An authorization plugin that delegates access decisions to an
  external HTTP service, with response caching.


## Building and Installing
Assuming XRootD, CMake>=3.13 and gcc>=8 are already installed, run:

```
mkdir build
cd build
cmake ..
make

# For system installation, uncomment:
# make install
```

If building XRootD from source instead, add `-DXROOTD_DIR` to the CMake command line
to point it at the installed directory.

Dependency packages (tinyxml and gtest) are automatically downloaded
if they are not present in the build environment.

### Building with Tests

Unit tests for this repository require `gtest`, which is included as a submodule of this repo. The tests can be compiled with a slight modification to your build command:

```
mkdir build
cd build
cmake -DENABLE_TESTS=ON ..
make
```

To run the test framework, execute `ctest` from the build directory:

```
ctest
```

Most S3 tests run against a local S3 server, the [Versity S3 Gateway](https://github.com/versity/versitygw) (`versitygw`).
CMake looks for `versitygw` on `PATH` and skips those tests if it is missing.
To install the release CI uses, run `.github/scripts/install_versitygw.sh <dir>` and put `<dir>` on `PATH`.
Configure with `-DREQUIRE_S3_SERVER=ON` to make a missing server an error instead of a skip, as CI does.

## Configuration

### Configure an HTTP Server Backend

To configure the HTTP server plugin, add the following line to the Xrootd configuration file:

```
ofs.osslib libXrdOssHttp.so
```

Here's a minimal config file

```
# Enable the HTTP protocol on port 1094 (same as the default XRootD port)
# NOTE: This is NOT the HTTP plugin -- it is the library XRootD uses to
# speak the HTTP protocol, as opposed to the root protocol, for incoming requests
xrd.protocol http:1094 libXrdHttp.so

# Allow access to path with given prefix.
#
all.export  </exported/server/prefix>

# Setting up HTTP plugin
ofs.osslib libXrdOssHttp.so
# Use this if libXrdOssHttp.so is in a development directory
# ofs.osslib /path/to/libXrdOssHttp.so

# Upon last testing, the plugin did not yet work in async mode
xrootd.async off

# Configure the upstream HTTP server that XRootD is to treat as a filesystem
httpserver.host_name <hostname of HTTP server>
httpserver.host_url <host url>
```

Instead of `host_name` and `host_url`, an export can name the remote location with `httpserver.url_base`, the URL that object names are appended to.
`httpserver.storage_prefix` sets the path prefix the export serves; the rest of a path is the object's name on the remote server.
Without a storage prefix, an export configured by `host_name` serves the paths under `/<host_name>`, and one configured by `url_base` serves every path.
`httpserver.token_file` names a file holding a bearer token to send with each request, and `httpserver.remote_flavor` (`http`, `webdav` or the default `auto`) chooses how directories are listed.

#### Multiple exports

To serve several remote locations, each under its own prefix, put each export's directives between `httpserver.begin` and `httpserver.end`:

```
httpserver.token_file /etc/xrootd/http-token
httpserver.remote_flavor webdav

httpserver.begin
httpserver.storage_prefix /data
httpserver.url_base https://one.example.org/data
httpserver.end

httpserver.begin
httpserver.storage_prefix /archive
httpserver.url_base https://two.example.org/archive
httpserver.remote_flavor http
httpserver.end
```

A path goes to the export with the longest storage prefix it falls under, matching whole path components, so `/data2/file` is not under `/data`.
A path that no export serves does not exist.
Directives outside any block apply to every block that does not set them, wherever they appear in the file; `httpserver.trace` always applies to the whole plugin.
No two exports may serve the same prefix.

### Configure a Globus Backend

The Globus plugin wraps the HTTP plugin: it reads, writes and deletes objects through the HTTP plugin, and stats, lists and creates directories through the Globus Transfer API.

```
ofs.osslib libXrdOssHttp.so
ofs.osslib ++ libXrdOssGlobus.so

httpserver.url_base https://<collection HTTPS server>/<collection path>
httpserver.storage_prefix /data
httpserver.token_file /etc/xrootd/https-token

globus.storage_prefix /data
globus.endpoint_path /<collection path>
globus.transfer_url_base https://transfer.api.globusonline.org/v0.10/operation/endpoint/<collection ID>
globus.transfer_token_file /etc/xrootd/transfer-token
```

`globus.endpoint_path` is the directory on the collection that the storage prefix maps to.
Both `globus.endpoint_path` and `globus.transfer_url_base` are required.
To serve several directories, put each export's `globus.*` directives between `globus.begin` and `globus.end`, and its `httpserver.*` directives between `httpserver.begin` and `httpserver.end`; the rules are those of the HTTP plugin's multiple exports.

### Configure an S3 Backend

To configure the S3 plugin, add the following line to the Xrootd configuration file:

```
ofs.osslib libXrdOssS3.so
```

Here's a minimal config file

```
# Enable the HTTP protocol on port 1094 (same as the default XRootD port)
# The S3 plugin use
xrd.protocol http:1094 libXrdHttp.so

# Allow access to path with given prefix.
#
all.export  </exported/server/prefix>

# Setting up S3 plugin
ofs.osslib libXrdOssS3.so
# Use this if libXrdOssS3.so is in a development directory
# ofs.osslib /path/to/libXrdOssS3.so

# The plugin does not support plugin mode
xrootd.async off

#example url
#https://<origin url>/my-magic-path/bar/foo
# these must be in this order to allow parsing of multiple entries
# To export a bucket requiring an access/private key:
s3.begin
s3.path_name        my-magic-path
s3.bucket_name      hubzero-private-rich
s3.service_name     s3.amazonaws.com
s3.region           us-east-1
s3.access_key_file  /xrootd-dev/access-key
s3.secret_key_file  /xrootd-dev/secret-key
s3.service_url      https://s3.us-east-1.amazonaws.com
s3.url_style        path
s3.end

# To export an unauthenticated (public) bucket, remove
# the key-related directives
s3.begin
s3.path_name        my-other-magic-path
s3.bucket_name      hubzero-private-rich-2
s3.service_name     s3.amazonaws.com
s3.region           us-east-1
s3.service_url      https://s3.us-east-1.amazonaws.com
s3.url_style        virtual
s3.end

# Specify the path style for URL queries at the endpoint. Valid
# options are `path` and `virtual`, where path corresponds to URLs
# like `https://my-service-url.com/bucket/object` and virtual
# corresponds to URLs like `https://bucket.my-service-url.com/object`
s3.url_style        virtual

# trace levels are
# error
# warning
# info
# debug
# dump
# debug produces a fair amount of log,
# but dump produces the actual wire traffic to the client and
# should only be used if you have a reason to do so
s3.trace debug

```

### Configure the filter plugin

The filter plugin allows you to provide multiple globs to export specific
files and directories inside a filesystem (allowing some to be made inaccessible).

Note this only affects the namespace seen by XRootD.  A user that can create symlinks
on the filesystem outside XRootD can expose hidden parts of the namespace via a specially
crafted symlink.

To load, invoke `ofs.osslib` in "stacking" mode:

```
ofs.osslib ++ libXrdOssFilter.so
```

(an absolute path may be given if `libXrdOssFilter-5.so` does not reside in a system directory)

There are three configuration commands for the filter module:

```
filter.trace [all|error|warning|info|debug|none]
filter.glob [-a] glob1 [glob2] [...]
filter.prefix prefix1 [prefix2] [...]
```

 - `filter.trace`: Controls the logging verbosity of the module.  Can be specified multiple times
   (values are additive) and multiple values can be given per line.  Example:

   ```
   filter.trace info
   ```

   The default level is `warning`.
 - `filter.glob`: Controls the visibility of files in the storage; only files matching one of the
   configured globs or prefixes can be accessed.  Can be specified multiple times (values are additive)
   and multiple globs can be given per line.

   The `-a` flag indicates that a wildcard should match all filenames, including those prefixed with a
   `.` character.  Otherwise, such "dotfiles" are not visible.

   The glob language supported by the platform's `fnmatch` C runtime function is used; additionally, the
   globstar operator (`**`) matches any names in zero-or-more directory hierarchies

   Example:

   ```
   filter.glob /foo/*/*.txt /bar/**/*.csv
   ```

   With the above configuration, the files `/foo/1/test.txt` and `/bar/2/3/data.csv` would be visible
   but the files `/foo/4/5/test.txt` and `/bar/test.txt` would not.
 - `filter.prefix`: Controls the prefixes exported.  Every file or directory under the provided prefix
   will be visible.  Can be specified multiple times (values are additive) and multiple globs can be
   given per line.

   Example:

   ```
   filter.prefix /foo /bar
   ```

   The above example would be equivalent to setting:

   ```
   filter.glob -a /foo/** /bar/**
   ```

### Configure the POSC (Persist on Successful Close) plugin

The POSC plugin allows you to make files being uploaded into the storage invisible
from readers until they have been successfully closed.  If the writer never calls
`close()` or the server crashes mid-transfer, the files will be deleted.

Note the visibility only affects the namespace seen by XRootD.  A user that can create symlinks
on the filesystem outside XRootD can expose the in-progress files if desired (but may not be
able to read them, depending on the filesystem permissions set).

To load, invoke `ofs.osslib` in "stacking" mode:

```
ofs.osslib ++ libXrdOssPosc.so
```

(an absolute path may be given if `libXrdOssPosc-5.so` does not reside in a system directory)

There are four configuration commands for the POSC module:

```
posc.trace [all|error|warning|info|debug|none]
posc.prefix posc_directory
posc.export namespace_prefix staging_directory
posc.bypass path1 [path2] [...]
```

 - `posc.trace`: Controls the logging verbosity of the module.  Can be specified multiple times
   (values are additive) and multiple values can be given per line.  Example:

   ```
   posc.trace info
   ```

   The default level is `warning`.

 - `posc.prefix`: Controls the directory where in-progress files will be written.  Once completed,
   they will be renamed into the final location.  If this is not specified, the module will fail
   to start; if specified multiple times, the last value wins.  Example:

   ```
   posc.prefix /in-progress
   ```

   The `posc.prefix` directory is not exported into the namespace; users will not be able to list
   its contents.

   `posc.prefix` is the default staging directory: it is used for any upload not covered by a
   `posc.export` line.  It may be omitted if at least one `posc.export` is given; uploads that
   no `posc.export` covers are then refused with an I/O error.

 - `posc.export`: Stages uploads under `namespace_prefix` in `staging_directory` instead of the
   `posc.prefix` directory.  Both are absolute paths in the XRootD namespace.  Can be specified
   multiple times; if several namespace prefixes contain the destination, the longest one wins.
   Matching is done at path boundaries, as for `posc.bypass`.

   Because a completed upload is moved into place with `rename()`, the staging directory must be on
   the same filesystem as the destination.  When a server exports several mounts, give each one a
   `posc.export` line with a staging directory on that mount; a convenient choice is a hidden
   directory inside the export itself.  Example:

   ```
   posc.export /data /data/.posc
   posc.export /scratch /scratch/.posc
   ```

   Every staging directory is hidden exactly like the `posc.prefix` directory: it cannot be
   listed, stat'd, opened, or created, and it is omitted from listings of its parent.  A directory
   that contains a staging directory cannot be renamed (`EBUSY`).  Staging directories are created
   at startup if they do not exist.

   The module refuses to start if a path is relative, if a namespace prefix is given twice, if a
   staging directory equals or contains any `posc.export` namespace prefix (including its own), or
   if one staging directory is nested inside another.

 - `posc.bypass`: Specifies path prefixes that should bypass the POSC mechanism entirely.  Files
   created under these paths will be written directly to their final location without staging
   through a staging directory.  Can be specified multiple times (values are additive)
   and multiple space-delimited paths can be given per line.

   Path matching is done at path boundaries, not as string prefixes.  This means `/monitoring`
   will match both `/monitoring` and `/monitoring/selfTest/probe.txt` but will NOT match
   `/monitoringextra/probe.txt`.

   Example:

   ```
   posc.bypass /pelican/monitoring /other/ephemeral
   ```

   This is useful for paths where the atomic-upload semantics are unnecessary (e.g., ephemeral
   self-test or monitoring files) and where the temp-file-and-rename flow would interfere with
   readers that need immediate visibility.

Files in a staging directory (`posc.prefix` or a `posc.export` staging directory) will have the
following structure:

```
/$(staging_directory)/$(username)/in_progress.$(timestamp).$(random)
```

where `$(username)` is the username as determined by the security framework (`anonymous` if unset).
The user directory and files will be created with the user's credential as possible.  If using
the multi-user plugin, each staging directory should be world writable with the "sticky bit"
set to allow any user to create a subdirectory (but not allow users to delete other directories).

XRootD will never perform filesystem operations as root; it will not create as root and "chown" to the
user.

World-writable directories are difficult to manage.  Another option would be for the filesystem owner
to pre-create all the potential user temporary directories.

### Configure the N2N Prefix plugin

The N2N (Name2Name) prefix plugin provides path prefix substitution, allowing logical paths
to be mapped to different physical paths. This is useful when you want to expose files under
a different namespace than where they physically reside.

For example, if files are stored under `/data/physics/` but should be accessed via `/store/`,
the N2N plugin can translate `/store/file.txt` to `/data/physics/file.txt`.

To load the plugin, use the `oss.namelib` directive:

```
oss.namelib libXrdN2NPrefix.so
```

(an absolute path may be given if `libXrdN2NPrefix-5.so` does not reside in a system directory)

There is one configuration directive for the N2N prefix module:

```
prefixn2n.rule [-strict] <match_prefix> <substitute_prefix>
```

 - `prefixn2n.rule`: Defines a prefix substitution rule. The `<match_prefix>` is the logical
   path prefix that will be matched, and `<substitute_prefix>` is what it will be replaced with.
   Rules are evaluated in order; the first matching rule is applied.

   Path matching is done at path boundaries, not as string prefixes. This means `/foo` will
   match `/foo` and `/foo/bar` but NOT `/foobar`.

   The optional `-strict` flag preserves consecutive slashes (`//`) exactly as they appear.
   Without this flag (the default), consecutive slashes are normalized to single slashes.

   Examples:

   ```
   # Map /store/* to /data/cms/*
   prefixn2n.rule /store /data/cms

   # Map /cache/* to /tmp/cache/* with strict slash handling
   prefixn2n.rule -strict /cache /tmp/cache
   ```

   For paths containing spaces, use JSON-style quoted strings:

   ```
   prefixn2n.rule "/path with spaces" "/destination with spaces"
   ```

   Multiple rules can be specified:

   ```
   prefixn2n.rule /store/mc /data/monte-carlo
   prefixn2n.rule /store/data /data/physics
   prefixn2n.rule /store /data/cms
   ```

   In the above example, `/store/mc/file.txt` maps to `/data/monte-carlo/file.txt`,
   `/store/data/file.txt` maps to `/data/physics/file.txt`, and `/store/other/file.txt`
   maps to `/data/cms/other/file.txt`.

The plugin supports bidirectional mapping: `lfn2pfn` (logical to physical) applies rules
forward, while `pfn2lfn` (physical to logical) applies them in reverse.

**Note**: When used with `oss.localroot`, the N2N plugin automatically prepends the localroot
to physical paths returned by `lfn2pfn()`.

### Configure the Deadlock Detection plugin

The deadlock detection plugin monitors all filesystem or authorization operations and kills the
XRootD process with `SIGKILL` if any operation blocks for longer than a configurable timeout.
This is useful for detecting and preventing server hangs caused by deadlocks in storage backends
or authorization systems.

#### OSS Wrapper

To load the OSS wrapper, invoke `ofs.osslib` in "stacking" mode:

```
ofs.osslib ++ libXrdOssDeadlock.so
```

(an absolute path may be given if `libXrdOssDeadlock-5.so` does not reside in a system directory)

#### Authorization Wrapper

To load the authorization wrapper, invoke `ofs.authlib` in "stacking" mode (`++`).
The deadlock wrapper is added on top of the already-configured authorization
object (the built-in `acc.authdb`-based authorization, or any other authorization
plugin loaded earlier), which it wraps:

```
ofs.authorize 1
acc.authdb /etc/xrootd/authdb
ofs.authlib ++ libXrdAccDeadlock.so
```

The wrapper must not be the first (base) authorization plugin: it needs an
existing authorization object to wrap. Any other authorization plugins should be
loaded before it on their own `ofs.authlib` lines.

#### Configuration Directives

There are two configuration commands for the deadlock detection module:

```
deadlock.timeout <seconds>
deadlock.logfile <path>
```

 - `deadlock.timeout`: Sets the timeout threshold in seconds. If any operation takes longer
   than this threshold, it is considered a deadlock and the process is killed. Default is
   300 seconds (5 minutes). Example:

   ```
   deadlock.timeout 180
   ```

 - `deadlock.logfile`: Optional path to a log file where deadlock events are recorded before
   the process is killed. The log file is written atomically using `open()` with `O_APPEND`
   and contains timestamps and operation names. Example:

   ```
   deadlock.logfile /var/log/xrootd/deadlocks.log
   ```

#### Example Configuration

Here's a complete example that combines deadlock detection with S3 storage:

```
# Enable HTTP protocol
xrd.protocol http:1094 libXrdHttp.so

# Export path
all.export /data

# Stack deadlock detection on top of S3 storage
ofs.osslib ++ libXrdOssDeadlock.so
ofs.osslib libXrdOssS3.so

# Configure deadlock detection
deadlock.timeout 120
deadlock.logfile /var/log/xrootd/deadlocks.log

# S3 configuration
s3.begin
s3.path_name data
s3.bucket_name my-bucket
s3.service_url https://s3.amazonaws.com
s3.region us-east-1
s3.end
```

In this configuration, any S3 operation that takes longer than 2 minutes will be logged and
the process will be killed, preventing indefinite hangs.

### Configure the HTTP authorization callout plugin

The `XrdAccHttpCallout` plugin delegates every authorization decision to an external HTTP
service.  For each access check it issues an HTTP `GET` to the configured endpoint with the
requested path and verb as query parameters (`?path=<url-encoded-path>&verb=<verb>`) and the
client's bearer token in the `Authorization` header.  The response status determines the
decision: `200` grants, `401`/`403` deny, and `5xx` is treated as a plugin error.  Decisions
are cached, with independently configurable lifetimes for positive and negative responses.

The plugin locates the client's bearer token the same way the SciTokens plugin does: from the
`authz` request value (which XrdHttp populates from the incoming `Authorization` header via
`http.header2cgi Authorization authz`), falling back to the security entity's credentials.

Load the plugin with the `ofs.authlib` directive in "stacking" mode (`++`), not `acc.authlib`
(which configures the built-in authorization database).  Stacking passes the previously
configured authorization object to the plugin as the delegation target for passthrough:

```
http.header2cgi Authorization authz
ofs.authorize 1
acc.authdb /etc/xrootd/authdb          # the built-in authorization (the passthrough target)
ofs.authlib ++ libXrdAccHttpCallout.so
```

Configuration directives:

```
httpcallout.endpoint <url>                 # (required) authorization service URL
httpcallout.cache_ttl_positive <seconds>   # cache lifetime for grants (default 60)
httpcallout.cache_ttl_negative <seconds>   # cache lifetime for denials (default 30)
httpcallout.passthrough [true|false]       # on a non-grant, delegate to the chained
                                           #   authorization object instead of denying
                                           #   (default false)
httpcallout.trace [all|error|warning|info|debug|none]
```

When `httpcallout.passthrough true` is set and the plugin cannot grant access itself (no
token, an explicit denial, or a service error), it delegates the decision to the next
authorization object in the chain rather than denying outright.

XRootD operations are mapped to HTTP/WebDAV verbs: Read→GET, Readdir→PROPFIND, Stat→HEAD,
Update/Create→PUT, Delete→DELETE, Mkdir→MKCOL, Rename→MOVE.

The authorization service may optionally return a JSON body describing additional
authorizations and identity metadata.  Each `prefixes` entry authorizes the token for the
given verb on any path at or below that prefix; these are cached so related sub-paths are
served without another callout:

```json
{
  "authorizations": [
    {"verb": "GET", "prefixes": ["/store/data", "/store/mc"]}
  ],
  "user": "jdoe",
  "group": "physicists"
}
```

A complete example configuration is provided in
[`configs/xrootd-acchttpcallout-example.cfg`](configs/xrootd-acchttpcallout-example.cfg).

## Startup and Testing

Assuming you named the config file `xrootd-http.cfg`, as a non-rootly user run:

```
xrootd -d -c xrootd-http.cfg
```

In a separate terminal, run

```
curl -v http://localhost:1094/<host name>/<URL path to object>
```
