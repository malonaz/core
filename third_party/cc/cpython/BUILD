# Hermetic CPython from python-build-standalone, so builds never depend on the host's python3.
_release = "20251031"

_version = "3.12.12"

_hashes = {
    "aarch64-apple-darwin": "2539a9105e47237aa8caabeed20587778f4acf9c6c4b3fe77f9bc2fd320720d2",
    "aarch64-unknown-linux-gnu": "05fb2e3fb98efca19e7bc5740646e0639afc3b573f580384592c212b0a4cd8c3",
    "x86_64-apple-darwin": "10538a63ce7aa4d0891a3181150159fb5d3b750470a638ef8255a25dc50b9961",
    "x86_64_v2-unknown-linux-gnu": "009534a3a6a0b78054fd9c93943d894a89a8ee3318501c92a0b9684e903bdda9",
}

if CONFIG.OS not in [
    "linux",
    "darwin",
]:
    fail(f"no hermetic cpython for {CONFIG.OS}")

_arch = "aarch64" if CONFIG.ARCH == "arm64" else "x86_64" if CONFIG.OS == "darwin" else "x86_64_v2"

_target = _arch + ("-apple-darwin" if CONFIG.OS == "darwin" else "-unknown-linux-gnu")

_download = remote_file(
    name = "_cpython#download",
    hashes = [_hashes[_target]],
    url = f"https://github.com/astral-sh/python-build-standalone/releases/download/{_release}/cpython-{_version}+{_release}-{_target}-install_only_stripped.tar.gz",
)

genrule(
    name = "cpython",
    srcs = [_download],
    outs = ["python"],
    binary = True,
    cmd = "tar -xf $SRCS",
    entry_points = {"python": "python/bin/python3"},
    visibility = ["PUBLIC"],
)
