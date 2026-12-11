# conda-forge's sysroot is glibc 2.28, where libdl/libpthread are separate
# libraries. Some CMake deps built by osr-ffi (e.g. sqlite3-cli) don't link
# them explicitly, so add them to the default linker flags.
export LDFLAGS="${LDFLAGS:-} -Wl,--no-as-needed -ldl -lpthread -Wl,--as-needed"
